// Package raftstore persists Raft's durable state. MemoryStorage is a
// disposable read cache. bbolt is the source of truth after a restart.
package raftstore

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	bolt "go.etcd.io/bbolt"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

var (
	meta      = []byte("meta")
	logBucket = []byte("log")
	identity  = []byte("identity")
	hard      = []byte("hard")
	snap      = []byte("snapshot")
)

type Disk struct {
	db     *bolt.DB
	Memory *raft.MemoryStorage
}

func (d *Disk) Close() error { return d.db.Close() }

func key(i uint64) []byte { return binary.BigEndian.AppendUint64(nil, i) }

func put(b *bolt.Bucket, k []byte, msg interface{ Marshal() ([]byte, error) }) error {
	data, err := msg.Marshal()
	if err != nil {
		return err
	}
	return b.Put(k, data)
}

// Open binds a directory to one member of a fixed cluster. All members
// start from the same snapshot at index 1, with the full voter set.
func Open(dir, member string, genesis pb.Snapshot) (*Disk, error) {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	db, err := bolt.Open(filepath.Join(dir, "raft.db"), 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		return nil, err
	}
	d := &Disk{db: db, Memory: raft.NewMemoryStorage()}
	err = db.Update(func(tx *bolt.Tx) error {
		if b := tx.Bucket(meta); b != nil {
			if string(b.Get(identity)) != member {
				return errors.New("data directory belongs to a different member, cluster or Raft engine (use -raft etcd for original AntKV data)")
			}
			if tx.Bucket(logBucket) == nil {
				return errors.New("missing Raft log bucket")
			}
			return nil
		}
		b, err := tx.CreateBucket(meta)
		if err != nil {
			return err
		}
		if _, err = tx.CreateBucket(logBucket); err != nil {
			return err
		}
		if err = b.Put(identity, []byte(member)); err != nil {
			return err
		}
		hs := pb.HardState{Term: genesis.Metadata.Term, Commit: genesis.Metadata.Index}
		if err = put(b, hard, &hs); err != nil {
			return err
		}
		return put(b, snap, &genesis)
	})
	if err == nil {
		err = db.View(d.load)
	}
	if err != nil {
		db.Close()
		return nil, fmt.Errorf("open raft.db: %w", err)
	}
	return d, nil
}

func (d *Disk) load(tx *bolt.Tx) error {
	b := tx.Bucket(meta)
	var ss pb.Snapshot
	var hs pb.HardState
	if err := ss.Unmarshal(b.Get(snap)); err != nil {
		return err
	}
	if err := hs.Unmarshal(b.Get(hard)); err != nil {
		return err
	}
	if raft.IsEmptySnap(ss) || ss.Metadata.Term > hs.Term || ss.Metadata.Index > hs.Commit {
		return errors.New("invalid snapshot or hard state")
	}
	last := ss.Metadata.Index
	var entries []pb.Entry
	err := tx.Bucket(logBucket).ForEach(func(k, v []byte) error {
		var e pb.Entry
		if err := e.Unmarshal(v); err != nil {
			return err
		}
		if len(k) != 8 || binary.BigEndian.Uint64(k) != last+1 || e.Index != last+1 {
			return fmt.Errorf("log gap after %d", last)
		}
		entries = append(entries, e)
		last = e.Index
		return nil
	})
	if err != nil {
		return err
	}
	if hs.Commit > last {
		return fmt.Errorf("commit %d exceeds last index %d", hs.Commit, last)
	}
	if err = d.Memory.ApplySnapshot(ss); err != nil {
		return err
	}
	if err = d.Memory.SetHardState(hs); err != nil {
		return err
	}
	return d.Memory.Append(entries)
}

// Save atomically installs an incoming snapshot, replaces any conflicting
// suffix, and saves term/vote/commit BEFORE the caller sends Ready.Messages.
func (d *Disk) Save(rd raft.Ready) error {
	incoming := !raft.IsEmptySnap(rd.Snapshot)
	if !incoming && len(rd.Entries) == 0 && raft.IsEmptyHardState(rd.HardState) {
		return nil
	}
	// MemoryStorage.Append assumes a contiguous log and panics on gaps.
	// Detect a bad Ready before mutating either representation.
	last, err := d.Memory.LastIndex()
	if err != nil {
		return err
	}
	hs, _, err := d.Memory.InitialState()
	if err != nil {
		return err
	}
	if incoming {
		if rd.Snapshot.Metadata.Index <= hs.Commit {
			return errors.New("incoming snapshot does not advance commit")
		}
		last = rd.Snapshot.Metadata.Index
	}
	for i, entry := range rd.Entries {
		replacingTail := i == 0 && !incoming && entry.Index <= last
		if entry.Index <= hs.Commit || (!replacingTail && entry.Index != last+1) {
			return fmt.Errorf("invalid log replacement at %d after %d (commit %d)", entry.Index, last, hs.Commit)
		}
		last = entry.Index
	}
	if !raft.IsEmptyHardState(rd.HardState) {
		if rd.HardState.Term < hs.Term || rd.HardState.Commit < hs.Commit {
			return errors.New("term or commit moved backwards")
		}
		hs = rd.HardState
	}
	if hs.Commit > last || hs.Commit < rd.Snapshot.Metadata.Index {
		return errors.New("commit outside persisted log")
	}
	err = d.db.Update(func(tx *bolt.Tx) error {
		b, entries := tx.Bucket(meta), tx.Bucket(logBucket)
		if incoming {
			if err := put(b, snap, &rd.Snapshot); err != nil {
				return err
			}
			if err := tx.DeleteBucket(logBucket); err != nil {
				return err
			}
			var err error
			entries, err = tx.CreateBucket(logBucket)
			if err != nil {
				return err
			}
		}
		if len(rd.Entries) > 0 {
			// Truncate backwards, including entries beyond the end of
			// the replacement. An old uncommitted tail must never reappear.
			cur := entries.Cursor()
			for k, _ := cur.Last(); k != nil && binary.BigEndian.Uint64(k) >= rd.Entries[0].Index; k, _ = cur.Last() {
				if err := cur.Delete(); err != nil {
					return err
				}
			}
			for i := range rd.Entries {
				e := &rd.Entries[i]
				if err := put(entries, key(e.Index), e); err != nil {
					return err
				}
			}
		}
		if !raft.IsEmptyHardState(rd.HardState) {
			return put(b, hard, &rd.HardState)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if incoming {
		if err = d.Memory.ApplySnapshot(rd.Snapshot); err != nil {
			return err
		}
	}
	if !raft.IsEmptyHardState(rd.HardState) {
		if err = d.Memory.SetHardState(rd.HardState); err != nil {
			return err
		}
	}
	return d.Memory.Append(rd.Entries)
}

// Checkpoint only drops the applied prefix. A newer, possibly uncommitted
// suffix belongs to Raft and must survive local snapshot creation.
func (d *Disk) Checkpoint(applied uint64, data []byte) error {
	ss, err := d.Memory.CreateSnapshot(applied, nil, data) // membership never changes
	if err != nil {
		return err
	}
	err = d.db.Update(func(tx *bolt.Tx) error {
		if err := put(tx.Bucket(meta), snap, &ss); err != nil {
			return err
		}
		cur := tx.Bucket(logBucket).Cursor()
		for k, _ := cur.First(); k != nil && binary.BigEndian.Uint64(k) <= applied; k, _ = cur.First() {
			if err := cur.Delete(); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	return d.Memory.Compact(applied)
}
