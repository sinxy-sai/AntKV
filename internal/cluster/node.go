// Package cluster wires etcd's RawNode to disk, the state machine and peers.
// The event loop owns all mutable Raft and MVCC state.
package cluster

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/sinxy-sai/AntKV/internal/mvcc"
	"github.com/sinxy-sai/AntKV/internal/raftstore"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

var (
	ErrStopped  = errors.New("member stopped")
	ErrNoLeader = errors.New("no elected leader")
)

type Config struct {
	ID            uint64
	Peers         map[uint64]string // immutable, including self
	Cluster       string
	Dir           string
	SnapshotEvery uint64
}

type Status struct {
	ID        uint64 `json:"id"`
	Address   string `json:"address"`
	Role      string `json:"role"`
	Leader    uint64 `json:"leader"`
	Term      uint64 `json:"term"`
	Commit    uint64 `json:"commit"`
	Applied   uint64 `json:"applied"`
	Snapshot  uint64 `json:"snapshot"`
	Revision  int64  `json:"revision"`
	Compacted int64  `json:"compacted"`
	Leases    int    `json:"leases"`
}

type Node struct {
	cfg               Config
	raft              *raft.RawNode
	disk              *raftstore.Disk
	kv                *mvcc.Store
	applied, snapshot uint64
	session           string
	seq               uint64
	transport         *transport

	requests chan *request
	pending  map[string]*request
	cancel   context.CancelFunc
	done     chan struct{}
	err      error // only read after done
}

func (c Config) validate() ([]uint64, error) {
	if c.Peers[c.ID] == "" || c.Cluster == "" || c.Dir == "" || c.SnapshotEvery == 0 {
		return nil, errors.New("require local member, cluster name, data directory and positive snapshot interval")
	}
	var ids []uint64
	seen := map[string]bool{}
	for id, addr := range c.Peers {
		host, port, err := net.SplitHostPort(addr)
		num, e := strconv.ParseUint(port, 10, 16)
		if err != nil || e != nil || num == 0 || host == "" || strings.ContainsAny(host, "/?#@") || seen[addr] || id == 0 || raft.IsLocalMsgTarget(id) {
			return nil, fmt.Errorf("invalid or duplicate peer %d=%q", id, addr)
		}
		seen[addr] = true
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids, nil
}

func Start(cfg Config) (*Node, error) {
	voters, err := cfg.validate()
	if err != nil {
		return nil, err
	}
	var nonce [12]byte
	if _, err = rand.Read(nonce[:]); err != nil {
		return nil, err
	}
	peers, _ := json.Marshal(cfg.Peers)
	group := fmt.Sprintf("%x", sha256.Sum256([]byte("antkv/1\x00"+cfg.Cluster+"\x00"+string(peers))))
	kv := mvcc.New()
	data, err := kv.Snapshot()
	if err != nil {
		return nil, err
	}
	genesis := pb.Snapshot{Data: data, Metadata: pb.SnapshotMetadata{
		Index: 1, Term: 1, ConfState: pb.ConfState{Voters: voters},
	}}
	disk, err := raftstore.Open(cfg.Dir, fmt.Sprintf("%s/%d", group, cfg.ID), genesis)
	if err != nil {
		return nil, err
	}
	ss, err := disk.Memory.Snapshot()
	if err == nil {
		err = kv.Restore(ss.Data)
	}
	if err != nil {
		disk.Close()
		return nil, err
	}
	rn, err := raft.NewRawNode(&raft.Config{
		ID: cfg.ID, Storage: disk.Memory, Applied: ss.Metadata.Index,
		ElectionTick: 10, HeartbeatTick: 1, PreVote: true, CheckQuorum: true,
		ReadOnlyOption: raft.ReadOnlySafe,
		MaxSizePerMsg:  1 << 20, MaxInflightMsgs: 64, MaxUncommittedEntriesSize: 16 << 20,
		Logger: &raft.DefaultLogger{Logger: log.New(os.Stderr, fmt.Sprintf("[raft %d] ", cfg.ID), log.Ltime)},
	})
	if err != nil {
		disk.Close()
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	n := &Node{cfg: cfg, raft: rn, disk: disk, kv: kv, applied: ss.Metadata.Index, snapshot: ss.Metadata.Index,
		session: fmt.Sprintf("%x", nonce), requests: make(chan *request), pending: make(map[string]*request),
		cancel: cancel, done: make(chan struct{})}
	n.transport = newTransport(ctx, cfg, group)
	go n.run(ctx)
	return n, nil
}

func (n *Node) Done() <-chan struct{} { return n.done }

func (n *Node) Close() error {
	n.cancel()
	<-n.done
	return n.err
}

func (n *Node) run(ctx context.Context) {
	defer close(n.done)
	defer func() {
		n.cancel()
		n.transport.wait()
		n.err = errors.Join(n.err, n.disk.Close())
	}()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	ticks := 0
	for {
		// Drain all Ready batches, including committed log replay on startup,
		// before admitting a new client operation.
		for n.raft.HasReady() {
			rd := n.raft.Ready()
			if err := n.process(rd); err != nil {
				n.err = err
				return
			}
			n.raft.Advance(rd)
			if n.applied-n.snapshot >= n.cfg.SnapshotEvery {
				data, err := n.kv.Snapshot()
				if err == nil {
					err = n.disk.Checkpoint(n.applied, data)
				}
				if err != nil {
					n.err = err
					return
				}
				n.snapshot = n.applied
			}
		}
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			n.raft.Tick()
			for id, r := range n.pending {
				if r.ctx.Err() != nil {
					delete(n.pending, id)
				}
			}
			ticks++
			if ticks%5 == 0 && n.raft.BasicStatus().RaftState == raft.StateLeader {
				for _, c := range n.kv.Expired(now.UnixMilli()) {
					data, _ := json.Marshal(c)
					if n.raft.Propose(data) != nil {
						break
					}
				}
			}
		case r := <-n.requests:
			n.accept(r)
		case msg := <-n.transport.in:
			// A stale forwarded proposal can be dropped during an election.
			// The client deadline bounds the wait for its result.
			_ = n.raft.Step(msg)
		case report := <-n.transport.reports:
			n.report(report)
		}
	}
}

func (n *Node) process(rd raft.Ready) error {
	if err := n.disk.Save(rd); err != nil {
		return fmt.Errorf("persist Ready: %w", err)
	}
	if !raft.IsEmptySnap(rd.Snapshot) {
		if err := n.kv.Restore(rd.Snapshot.Data); err != nil {
			return err
		}
		n.snapshot = rd.Snapshot.Metadata.Index
		n.applied = n.snapshot
	}
	for _, m := range rd.Messages {
		if err := n.send(m); err != nil {
			return err
		}
	}
	for _, e := range rd.CommittedEntries {
		if e.Index != n.applied+1 || e.Type != pb.EntryNormal {
			return fmt.Errorf("unexpected log entry %d (%s) after %d", e.Index, e.Type, n.applied)
		}
		n.applied = e.Index
		if len(e.Data) == 0 {
			continue
		} // election no-op, no KV revision
		var c mvcc.Command
		if err := json.Unmarshal(e.Data, &c); err != nil {
			return err
		}
		result := n.kv.Apply(c)
		if r := n.pending[c.ID]; r != nil && r.cmd != nil {
			r.reply <- response{write: result}
			delete(n.pending, c.ID)
		}
	}
	for _, rs := range rd.ReadStates {
		if r := n.pending[string(rs.RequestCtx)]; r != nil && r.cmd == nil {
			r.index = rs.Index
		}
	}
	// A ReadState gives a lower bound. A lagging follower may need several
	// Ready batches or an incoming snapshot before its local KV is safe.
	for id, r := range n.pending {
		if r.index != 0 && r.index <= n.applied {
			r.reply <- r.read()
			delete(n.pending, id)
		}
	}
	return nil
}
