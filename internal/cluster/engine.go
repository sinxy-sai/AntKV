package cluster

import (
	"errors"
	"fmt"
	"log"
	"math"
	"os"
	"slices"

	"github.com/sinxy-sai/AntKV/internal/antraft"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

const (
	AntKV = "antkv"
	Etcd  = "etcd"
)

// Both implementations run behind the same synchronous host boundary.
// raft.Ready and raftpb are the existing disk/transport formats. None of
// those types cross into the algorithm in internal/antraft.
type engine interface {
	Tick()
	Step(pb.Message) error
	Propose([]byte) error
	ReadIndex([]byte)
	BasicStatus() raft.BasicStatus
	HasReady() bool
	Ready() raft.Ready
	Advance(raft.Ready)
	checkpoint(uint64, []byte) error
	report(delivery)
}

type official struct{ *raft.RawNode }

func newEngine(cfg Config, storage *raft.MemoryStorage, ss pb.Snapshot) (engine, error) {
	if cfg.Raft == Etcd {
		rn, err := raft.NewRawNode(&raft.Config{
			ID: cfg.ID, Storage: storage, Applied: ss.Metadata.Index,
			ElectionTick: 10, HeartbeatTick: 1, PreVote: true, CheckQuorum: true,
			ReadOnlyOption: raft.ReadOnlySafe,
			MaxSizePerMsg:  1 << 20, MaxInflightMsgs: 64, MaxUncommittedEntriesSize: 16 << 20,
			Logger: &raft.DefaultLogger{Logger: log.New(os.Stderr, fmt.Sprintf("[raft %d] ", cfg.ID), log.Ltime)},
		})
		if err != nil {
			return nil, err
		}
		return &official{rn}, nil
	}
	hs, cs, err := storage.InitialState()
	if err != nil {
		return nil, err
	}
	last, err := storage.LastIndex()
	if err != nil {
		return nil, err
	}
	var tail []pb.Entry
	if last > ss.Metadata.Index {
		tail, err = storage.Entries(ss.Metadata.Index+1, last+1, math.MaxUint64)
		if err != nil {
			return nil, err
		}
	}
	entries, err := unpackEntries(tail)
	if err != nil {
		return nil, err
	}
	state := antraft.HardState{Term: hs.Term, Vote: hs.Vote, Commit: hs.Commit}
	core, err := antraft.New(cfg.ID, cs.Voters, state, unpackSnapshot(ss), entries)
	if err != nil {
		return nil, err
	}
	return &native{Node: core, id: cfg.ID, conf: cs}, nil
}

// RawNode reads the new checkpoint directly through MemoryStorage.
func (*official) checkpoint(uint64, []byte) error { return nil }

func (o *official) report(r delivery) {
	if r.failed {
		o.ReportUnreachable(r.to)
	}
	if r.snapshot {
		status := raft.SnapshotFinish
		if r.failed {
			status = raft.SnapshotFailure
		}
		o.ReportSnapshot(r.to, status)
	}
}

type native struct {
	*antraft.Node
	id   uint64
	conf pb.ConfState
}

func (n *native) BasicStatus() raft.BasicStatus {
	role, leader, hs := n.Status()
	roles := [...]raft.StateType{
		antraft.Follower: raft.StateFollower, antraft.PreCandidate: raft.StatePreCandidate,
		antraft.Candidate: raft.StateCandidate, antraft.Leader: raft.StateLeader,
	}
	return raft.BasicStatus{ID: n.id, HardState: packState(hs), SoftState: raft.SoftState{Lead: leader, RaftState: roles[role]}}
}

func (n *native) checkpoint(i uint64, data []byte) error { return n.Compact(i, data) }
func (n *native) Advance(raft.Ready)                     { n.Node.Advance() }

// Native replication retries on ticks and advances only on actual RPC replies.
func (*native) report(delivery) {}

func (n *native) Ready() raft.Ready {
	work := n.Node.Ready()
	rd := raft.Ready{HardState: packState(work.HardState), Entries: packEntries(work.Entries), CommittedEntries: packEntries(work.Committed)}
	if work.Snapshot.Index != 0 {
		rd.Snapshot = n.packSnapshot(work.Snapshot)
	}
	for _, m := range work.Messages {
		rd.Messages = append(rd.Messages, n.packMessage(m))
	}
	for _, r := range work.Reads {
		rd.ReadStates = append(rd.ReadStates, raft.ReadState{RequestCtx: r.Context, Index: r.Index})
	}
	return rd
}

func packState(h antraft.HardState) pb.HardState {
	return pb.HardState{Term: h.Term, Vote: h.Vote, Commit: h.Commit}
}
func (n *native) packSnapshot(s antraft.Snapshot) pb.Snapshot {
	return pb.Snapshot{Data: s.Data, Metadata: pb.SnapshotMetadata{Term: s.Term, Index: s.Index, ConfState: n.conf}}
}
func unpackSnapshot(s pb.Snapshot) antraft.Snapshot {
	return antraft.Snapshot{Data: s.Data, Term: s.Metadata.Term, Index: s.Metadata.Index}
}
func packEntries(src []antraft.Entry) []pb.Entry {
	out := make([]pb.Entry, len(src))
	for i, e := range src {
		out[i] = pb.Entry{Term: e.Term, Index: e.Index, Data: e.Data}
	}
	return out
}
func unpackEntries(src []pb.Entry) ([]antraft.Entry, error) {
	out := make([]antraft.Entry, len(src))
	for i, e := range src {
		if e.Type != pb.EntryNormal {
			return nil, errors.New("dynamic membership unsupported")
		}
		out[i] = antraft.Entry{Term: e.Term, Index: e.Index, Data: e.Data}
	}
	return out, nil
}

var wireTypes = map[antraft.Kind]pb.MessageType{
	antraft.PreVote: pb.MsgPreVote, antraft.PreVoteReply: pb.MsgPreVoteResp,
	antraft.Vote: pb.MsgVote, antraft.VoteReply: pb.MsgVoteResp,
	antraft.Append: pb.MsgApp, antraft.AppendReply: pb.MsgAppResp,
	antraft.InstallSnapshot: pb.MsgSnap, antraft.ForwardWrite: pb.MsgProp,
	antraft.ForwardRead: pb.MsgReadIndex, antraft.ReadResult: pb.MsgReadIndexResp,
	antraft.ReadProbe: pb.MsgHeartbeat, antraft.ReadAck: pb.MsgHeartbeatResp,
}

func (n *native) packMessage(m antraft.Message) pb.Message {
	p := pb.Message{From: m.From, To: m.To, Type: wireTypes[m.Kind], Term: m.Term, Index: m.Index, LogTerm: m.LogTerm,
		Commit: m.Commit, Reject: m.Reject, RejectHint: m.Hint, Entries: packEntries(m.Entries), Context: m.Context}
	switch m.Kind {
	case antraft.InstallSnapshot:
		ss := n.packSnapshot(m.Snapshot)
		p.Snapshot = &ss
	case antraft.ForwardRead, antraft.ReadResult:
		p.Entries = []pb.Entry{{Data: m.Context}}
		p.Context = nil
	}
	return p
}

func (n *native) Step(p pb.Message) error {
	m := antraft.Message{From: p.From, To: p.To, Term: p.Term, Index: p.Index, LogTerm: p.LogTerm,
		Commit: p.Commit, Reject: p.Reject, Hint: p.RejectHint, Context: p.Context}
	for k, t := range wireTypes {
		if t == p.Type {
			m.Kind = k
			break
		}
	}
	if m.Kind == 0 || !wireMessage(p) {
		return errors.New("unsupported native Raft message")
	}
	switch m.Kind {
	case antraft.InstallSnapshot:
		if !slices.Equal(p.Snapshot.Metadata.ConfState.Voters, n.conf.Voters) {
			return errors.New("unexpected snapshot voters")
		}
		m.Snapshot = unpackSnapshot(*p.Snapshot)
	case antraft.ForwardRead, antraft.ReadResult:
		m.Context = p.Entries[0].Data
	default:
		entries, err := unpackEntries(p.Entries)
		if err != nil {
			return err
		}
		m.Entries = entries
	}
	n.Node.Step(m)
	return nil
}
