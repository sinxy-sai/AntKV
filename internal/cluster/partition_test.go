package cluster

import (
	"fmt"
	"slices"
	"testing"

	"github.com/sinxy-sai/AntKV/internal/raftstore"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

// Drive the two engines through the identical transport fault. No sleeping:
// the isolated leader's clock can be frozen while the majority elects a
// successor. A read relying solely on a local leadership flag would fail.
type partitionLab struct {
	t        *testing.T
	nodes    map[uint64]engine
	disks    map[uint64]*raftstore.Disk
	applied  map[uint64][]string
	reads    map[string]uint64
	isolated uint64
}

func newPartitionLab(t *testing.T, name string) *partitionLab {
	lab := &partitionLab{t: t, nodes: map[uint64]engine{}, disks: map[uint64]*raftstore.Disk{},
		applied: map[uint64][]string{}, reads: map[string]uint64{}}
	voters := []uint64{1, 2, 3}
	genesis := pb.Snapshot{Metadata: pb.SnapshotMetadata{Term: 1, Index: 1, ConfState: pb.ConfState{Voters: voters}}}
	for _, id := range voters {
		disk, err := raftstore.Open(t.TempDir(), fmt.Sprint(id), genesis)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { disk.Close() })
		lab.disks[id] = disk
		lab.nodes[id], err = newEngine(Config{ID: id, Raft: name}, disk.Memory, genesis)
		if err != nil {
			t.Fatal(err)
		}
	}
	return lab
}

func (lab *partitionLab) flush() {
	lab.t.Helper()
	for round := 0; round < 200; round++ {
		var queue []pb.Message
		for id := uint64(1); id <= 3; id++ {
			n := lab.nodes[id]
			for n.HasReady() {
				rd := n.Ready()
				if err := lab.disks[id].Save(rd); err != nil {
					lab.t.Fatal(err)
				}
				for _, m := range rd.Messages {
					if m.To != lab.isolated && m.From != lab.isolated {
						// Detach network buffers before Advance, like the HTTP sender.
						raw, err := m.Marshal()
						if err != nil {
							lab.t.Fatal(err)
						}
						var copy pb.Message
						if err = copy.Unmarshal(raw); err != nil {
							lab.t.Fatal(err)
						}
						queue = append(queue, copy)
					}
				}
				for _, e := range rd.CommittedEntries {
					if len(e.Data) > 0 {
						lab.applied[id] = append(lab.applied[id], string(e.Data))
					}
				}
				for _, r := range rd.ReadStates {
					lab.reads[string(r.RequestCtx)] = r.Index
				}
				n.Advance(rd)
			}
		}
		if len(queue) == 0 {
			return
		}
		for _, m := range queue {
			if err := lab.nodes[m.To].Step(m); err != nil {
				lab.t.Fatal(err)
			}
		}
	}
	lab.t.Fatal("message exchange failed to quiesce")
}

func (lab *partitionLab) elect(ids ...uint64) uint64 {
	lab.t.Helper()
	for range 200 {
		for _, id := range ids {
			lab.nodes[id].Tick()
			lab.flush()
			if lab.nodes[id].BasicStatus().RaftState == raft.StateLeader {
				return id
			}
		}
	}
	lab.t.Fatal("no majority leader")
	return 0
}

func (lab *partitionLab) propose(id uint64, value string) {
	lab.t.Helper()
	if err := lab.nodes[id].Propose([]byte(value)); err != nil {
		lab.t.Fatal(err)
	}
	lab.flush()
}

func TestLivePartitionAndRepair(t *testing.T) {
	for _, name := range []string{AntKV, Etcd} {
		t.Run(name, func(t *testing.T) {
			lab := newPartitionLab(t, name)
			old := lab.elect(1)
			lab.propose(old, "before")
			lab.isolated = old
			lab.propose(old, "minority")
			last, _ := lab.disks[old].Memory.LastIndex()
			if last <= lab.nodes[old].BasicStatus().Commit {
				t.Fatal("no uncommitted tail on isolated node")
			}
			leader := lab.elect(2, 3)
			lab.propose(leader, "majority")
			if lab.nodes[old].BasicStatus().RaftState != raft.StateLeader {
				t.Fatal("old leader's clock was not frozen")
			}
			lab.nodes[old].ReadIndex([]byte("stale"))
			lab.flush()
			if lab.reads["stale"] != 0 || !slices.Equal(lab.applied[old], []string{"before"}) {
				t.Fatal("isolated leader exposed a result", lab.applied, lab.reads)
			}
			lab.isolated = 0
			for range 5 {
				lab.nodes[leader].Tick()
				lab.flush()
			}
			lab.nodes[old].ReadIndex([]byte("fresh"))
			lab.flush()
			if lab.reads["fresh"] == 0 || lab.reads["stale"] != 0 {
				t.Fatal(lab.reads)
			}
			for id, n := range lab.nodes {
				if n.BasicStatus().Lead != leader || !slices.Equal(lab.applied[id], []string{"before", "majority"}) {
					t.Fatalf("node %d diverged: %+v %v", id, n.BasicStatus(), lab.applied[id])
				}
				last, _ := lab.disks[id].Memory.LastIndex()
				if last != n.BasicStatus().Commit {
					t.Fatal("unrepaired suffix", id, last)
				}
			}
		})
	}
}

func TestRaftDirectoryIsolation(t *testing.T) {
	cfg := Config{ID: 1, Peers: map[uint64]string{1: "127.0.0.1:7411"}, Cluster: "test", Dir: t.TempDir(), SnapshotEvery: 4, Raft: Etcd}
	n, err := Start(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err = n.Close(); err != nil {
		t.Fatal(err)
	}
	for _, invalid := range []string{AntKV, "unknown"} {
		cfg.Raft = invalid
		if other, err := Start(cfg); err == nil {
			other.Close()
			t.Fatal("opened incompatible directory", invalid)
		}
	}
	cfg.Raft = Etcd
	n, err = Start(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err = n.Close(); err != nil {
		t.Fatal(err)
	}
}
