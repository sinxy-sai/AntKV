package cluster

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/sinxy-sai/AntKV/internal/mvcc"
	"github.com/sinxy-sai/AntKV/internal/raftstore"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

// Force ReadState and apply into separate Ready batches. This can be hard
// to observe over TCP because the follower often catches up immediately.
func TestReadIndexWaitsForLocalApply(t *testing.T) {
	initial := pb.Snapshot{Metadata: pb.SnapshotMetadata{Index: 1, Term: 1}}
	d, err := raftstore.Open(t.TempDir(), "1", initial)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	n := &Node{kv: mvcc.New(), disk: d, applied: 1, pending: map[string]*request{}}
	r := &request{ctx: context.Background(), reply: make(chan response, 1), read: func() response {
		v, e := n.kv.Range("k", false, 0)
		return response{kv: v, err: e}
	}}
	n.pending["read"] = r
	if err := n.process(raft.Ready{ReadStates: []raft.ReadState{{Index: 2, RequestCtx: []byte("read")}}}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-r.reply:
		t.Fatal("served stale data before local apply")
	default:
	}
	data, _ := json.Marshal(mvcc.Command{Type: "txn", Txn: mvcc.Txn{Success: []mvcc.Op{{Type: "put", Key: "k", Value: "new"}}}})
	entries := []pb.Entry{{Index: 2, Term: 1, Data: data}}
	if err := n.process(raft.Ready{Entries: entries}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-r.reply:
		t.Fatal("served uncommitted data")
	default:
	}
	if err := n.process(raft.Ready{HardState: pb.HardState{Commit: 2, Term: 1}, CommittedEntries: entries}); err != nil {
		t.Fatal(err)
	}
	select {
	case out := <-r.reply:
		if len(out.kv.KVs) != 1 || out.kv.KVs[0].Value != "new" || len(n.pending) != 0 {
			t.Fatal(out)
		}
	default:
		t.Fatal("read not released")
	}
}

func TestDoNotApplyOnDiskFailure(t *testing.T) {
	initial := pb.Snapshot{Metadata: pb.SnapshotMetadata{Index: 1, Term: 1}}
	d, err := raftstore.Open(t.TempDir(), "1", initial)
	if err != nil {
		t.Fatal(err)
	}
	d.Close()
	n := &Node{kv: mvcc.New(), disk: d, applied: 1}
	entries := []pb.Entry{{Index: 2, Term: 1}}
	err = n.process(raft.Ready{Entries: entries, HardState: pb.HardState{Commit: 2, Term: 1}, CommittedEntries: entries})
	if err == nil || n.applied != 1 {
		t.Fatalf("applied after failed persistence: %v", err)
	}
}

func TestWireMessageRejectsLocalEvents(t *testing.T) {
	for _, typ := range []pb.MessageType{pb.MsgHup, pb.MsgBeat, pb.MsgUnreachable, pb.MsgSnapStatus, pb.MsgStorageAppend, pb.MsgStorageApply, pb.MsgProp, pb.MsgSnap, pb.MsgReadIndex} {
		if wireMessage(pb.Message{Type: typ}) {
			t.Fatalf("accepted %v without payload", typ)
		}
	}
}
