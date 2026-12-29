package raftstore

import (
	"testing"

	bolt "go.etcd.io/bbolt"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

func snapshot(at uint64) pb.Snapshot {
	return pb.Snapshot{Data: []byte("state"), Metadata: pb.SnapshotMetadata{Index: at, Term: 1, ConfState: pb.ConfState{Voters: []uint64{1}}}}
}

func TestTruncateCheckpointAndInstall(t *testing.T) {
	dir := t.TempDir()
	open := func() *Disk {
		d, err := Open(dir, "test/1", snapshot(1))
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	d := open()
	defer func() { d.Close() }()
	save := func(rd raft.Ready) {
		if err := d.Save(rd); err != nil {
			t.Fatal(err)
		}
	}
	reopen := func() {
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}
		d = open()
	}
	save(raft.Ready{HardState: pb.HardState{Term: 1, Commit: 2}, Entries: []pb.Entry{{Term: 1, Index: 2}, {Term: 1, Index: 3}, {Term: 1, Index: 4}}})
	if err := d.Checkpoint(2, []byte("new")); err != nil {
		t.Fatal(err)
	}
	reopen()
	if i, _ := d.Memory.FirstIndex(); i != 3 {
		t.Fatal(i)
	}
	if i, _ := d.Memory.LastIndex(); i != 4 {
		t.Fatal("checkpoint lost suffix", i)
	}
	save(raft.Ready{HardState: pb.HardState{Term: 2, Vote: 1, Commit: 3}, Entries: []pb.Entry{{Term: 2, Index: 3, Data: []byte("replaced")}}})
	reopen()
	if i, _ := d.Memory.LastIndex(); i != 3 {
		t.Fatal("stale tail", i)
	}
	if term, _ := d.Memory.Term(3); term != 2 {
		t.Fatal(term)
	}
	hs, cs, _ := d.Memory.InitialState()
	if hs.Vote != 1 || hs.Commit != 3 || len(cs.Voters) != 1 {
		t.Fatal(hs, cs)
	}
	incoming := snapshot(9)
	incoming.Metadata.Term = 3
	save(raft.Ready{Snapshot: incoming, HardState: pb.HardState{Term: 3, Commit: 9}, Entries: []pb.Entry{{Term: 3, Index: 10}}})
	reopen()
	if i, _ := d.Memory.FirstIndex(); i != 10 {
		t.Fatal(i)
	}
	if i, _ := d.Memory.LastIndex(); i != 10 {
		t.Fatal(i)
	}
}

func TestRejectWrongIdentityAndLogGap(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(dir, "A", snapshot(1))
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if err = d.Save(raft.Ready{Entries: []pb.Entry{{Index: 3, Term: 1}}}); err == nil {
		t.Fatal("accepted non-contiguous Ready")
	}
	// Simulate a corrupt file independently of the normal save path.
	if err = d.db.Update(func(tx *bolt.Tx) error {
		return put(tx.Bucket(logBucket), key(3), &pb.Entry{Index: 3, Term: 1})
	}); err != nil {
		t.Fatal(err)
	}
	d.Close()
	for _, id := range []string{"B", "A"} {
		if other, err := Open(dir, id, snapshot(1)); err == nil {
			other.Close()
			t.Fatalf("opened invalid directory with %q", id)
		}
	}
}
