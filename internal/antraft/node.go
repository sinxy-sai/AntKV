// Package antraft implements fixed-membership Raft using only Go's standard
// library. A single caller drives time, RPCs and the durable Ready boundary.
package antraft

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
)

type Role uint8

const (
	Follower Role = iota
	PreCandidate
	Candidate
	Leader
)

type Kind uint8

const (
	PreVote Kind = iota + 1
	PreVoteReply
	Vote
	VoteReply
	Append
	AppendReply
	InstallSnapshot
	ForwardWrite
	ForwardRead
	ReadProbe
	ReadAck
	ReadResult
)

type Entry struct {
	Index, Term uint64
	Data        []byte
}

type Snapshot struct {
	Index, Term uint64
	Data        []byte
}

type HardState struct {
	Term, Vote, Commit uint64
}

type Message struct {
	Kind                   Kind
	From, To, Term         uint64
	Index, LogTerm, Commit uint64
	Entries                []Entry
	Snapshot               Snapshot
	Reject                 bool
	Hint                   uint64
	Context                []byte
}

type ReadState struct {
	Context []byte
	Index   uint64
}

// Ready contains immutable views, valid until Advance. The host must persist
// HardState, Snapshot and Entries atomically BEFORE releasing any messages,
// completed reads or applied results. No input may interleave with a batch.
type Ready struct {
	HardState          HardState
	Snapshot           Snapshot
	Entries, Committed []Entry
	Messages           []Message
	Reads              []ReadState
}

type Node struct {
	id           uint64
	voters       []uint64
	role         Role
	leader       uint64
	state, saved HardState

	// entries[0] follows the snapshot. dirty is the start of the suffix
	// replacing the durable log, zero if there is no pending replacement.
	base           Snapshot
	entries        []Entry
	dirty, applied uint64
	installing     bool

	elapsed, timeout int
	votes            map[uint64]bool
	replicas         map[uint64]*progress
	pending          map[string]*barrier
	messages         []Message
	reads            []ReadState
}

func New(id uint64, voters []uint64, state HardState, base Snapshot, tail []Entry) (*Node, error) {
	members := slices.Clone(voters)
	slices.Sort(members)
	if !slices.Contains(members, id) || members[0] == 0 || len(slices.Compact(members)) != len(voters) {
		return nil, errors.New("invalid voter set")
	}
	if base.Index == 0 || base.Term == 0 || base.Term > state.Term || state.Commit < base.Index ||
		state.Commit > base.Index+uint64(len(tail)) || (state.Vote != 0 && !slices.Contains(members, state.Vote)) {
		return nil, errors.New("invalid persistent Raft state")
	}
	prev := base.Term
	for i, e := range tail {
		if e.Index != base.Index+uint64(i)+1 || e.Term < prev || e.Term > state.Term {
			return nil, fmt.Errorf("invalid log at index %d", e.Index)
		}
		prev = e.Term
	}
	n := &Node{id: id, voters: members, state: state, saved: state, base: base, applied: base.Index, entries: slices.Clone(tail)}
	n.resetTimer()
	return n, nil
}

func (n *Node) Status() (Role, uint64, HardState) { return n.role, n.leader, n.state }
func (n *Node) majority() int                     { return len(n.voters)/2 + 1 }
func (n *Node) last() uint64                      { return n.base.Index + uint64(len(n.entries)) }

func (n *Node) term(i uint64) uint64 {
	if i == n.base.Index {
		return n.base.Term
	}
	if i < n.base.Index || i > n.last() {
		return 0
	}
	return n.entries[i-n.base.Index-1].Term
}

func (n *Node) send(m Message) {
	m.From = n.id
	if m.Term == 0 {
		m.Term = n.state.Term
	}
	n.messages = append(n.messages, m)
}

func (n *Node) HasReady() bool {
	return n.state != n.saved || n.dirty != 0 || n.installing || n.applied < n.state.Commit ||
		len(n.messages) > 0 || len(n.reads) > 0
}

func (n *Node) Ready() Ready {
	rd := Ready{Messages: n.messages, Reads: n.reads}
	if n.state != n.saved {
		rd.HardState = n.state
	}
	if n.installing {
		rd.Snapshot = n.base
	}
	if n.dirty != 0 {
		rd.Entries = n.entries[n.dirty-n.base.Index-1:]
	}
	// Replay just the committed suffix on restart. The snapshot already
	// represents all commands through base.Index, including on installation.
	if start := max(n.applied, n.base.Index); start < n.state.Commit {
		rd.Committed = n.entries[start-n.base.Index : n.state.Commit-n.base.Index]
	}
	return rd
}

func (n *Node) Advance() {
	n.saved = n.state
	n.applied = n.state.Commit
	n.dirty = 0
	n.installing = false
	n.messages = nil
	n.reads = nil
}

// Compact is called only after the host has checkpointed this applied index.
func (n *Node) Compact(index uint64, data []byte) error {
	if index <= n.base.Index || index > n.applied {
		return errors.New("checkpoint outside applied prefix")
	}
	base := Snapshot{Index: index, Term: n.term(index), Data: data}
	n.entries = slices.Clone(n.entries[index-n.base.Index:])
	n.base = base
	return nil
}

const electionTicks = 10

func (n *Node) resetTimer() {
	n.elapsed = 0
	n.timeout = electionTicks + rand.IntN(electionTicks)
}

func (n *Node) Tick() {
	n.elapsed++
	if n.role != Leader {
		if n.elapsed >= n.timeout {
			n.campaign(true)
		}
		return
	}
	if n.elapsed >= electionTicks {
		active := 1
		for _, p := range n.replicas {
			if p.active {
				active++
			}
			p.active = false
		}
		if active < n.majority() {
			n.follow(n.state.Term, 0)
			return
		}
		n.elapsed = 0
	}
	for _, p := range n.replicas {
		if p.wait > 0 {
			p.wait--
		}
	}
	n.broadcast()
	n.retryReads()
}

// Step accepts remote messages only. Pre-votes concern a hypothetical
// next term and must not erase a real vote or force a leader to step down.
func (n *Node) Step(m Message) {
	if m.To != n.id || m.From == n.id || !slices.Contains(n.voters, m.From) {
		return
	}
	if m.Kind == PreVote || m.Kind == PreVoteReply {
		n.preVote(m)
		return
	}
	if m.Term > n.state.Term {
		n.follow(m.Term, 0)
	}
	if m.Term < n.state.Term {
		switch m.Kind {
		case Vote:
			n.send(Message{To: m.From, Kind: VoteReply, Reject: true})
		case Append, InstallSnapshot, ReadProbe:
			n.send(Message{To: m.From, Kind: AppendReply, Index: m.Index, Reject: true, Hint: n.last() + 1})
		}
		return
	}
	switch m.Kind {
	case Vote:
		n.vote(m)
	case VoteReply:
		if n.role == Candidate {
			n.tally(m)
		}
	case Append, InstallSnapshot, ReadProbe:
		if n.role != Follower || n.leader != m.From {
			n.follow(m.Term, m.From)
		}
		n.elapsed = 0
		switch m.Kind {
		case Append:
			n.receiveAppend(m)
		case InstallSnapshot:
			n.receiveSnapshot(m)
		case ReadProbe:
			n.send(Message{To: m.From, Kind: ReadAck, Context: m.Context})
		}
	case AppendReply:
		if n.role == Leader {
			n.receiveReply(m)
		}
	case ForwardWrite:
		if n.role == Leader && len(m.Entries) == 1 {
			_ = n.Propose(m.Entries[0].Data)
		}
	case ForwardRead:
		if n.role == Leader {
			n.beginRead(m.From, m.Context)
		}
	case ReadAck:
		if n.role == Leader {
			n.confirmRead(m)
		}
	case ReadResult:
		if n.role == Follower && m.From == n.leader && m.Index != 0 {
			n.reads = append(n.reads, ReadState{Context: m.Context, Index: m.Index})
		}
	}
}
