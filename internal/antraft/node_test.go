package antraft

import (
	"slices"
	"testing"
)

func member(t *testing.T, count int, hs HardState, tail ...Entry) *Node {
	t.Helper()
	voters := make([]uint64, count)
	for i := range voters {
		voters[i] = uint64(i + 1)
	}
	n, err := New(1, voters, hs, Snapshot{Index: 1, Term: 1}, tail)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func drain(n *Node) Ready {
	rd := n.Ready()
	n.Advance()
	return rd
}

func TestElectionNeedsDistinctVoters(t *testing.T) {
	n := member(t, 5, HardState{Term: 4, Vote: 3, Commit: 1})
	for i := 0; i < 19 && n.role == Follower; i++ {
		n.Tick()
	}
	rd := drain(n)
	if n.role != PreCandidate || n.state.Term != 4 || n.state.Vote != 3 || rd.HardState != (HardState{}) || len(rd.Messages) != 4 {
		t.Fatal("pre-vote mutated durable state")
	}
	for _, from := range []uint64{2, 2, 1, 99} {
		n.Step(Message{Kind: PreVoteReply, To: 1, From: from, Term: 5})
	}
	if n.role != PreCandidate {
		t.Fatal("duplicate or unknown voter counted")
	}
	n.Step(Message{Kind: PreVoteReply, To: 1, From: 3, Term: 5})
	rd = drain(n)
	if n.role != Candidate || rd.HardState.Vote != 1 || rd.HardState.Term != 5 {
		t.Fatal(rd)
	}
	for _, from := range []uint64{2, 2} {
		n.Step(Message{Kind: VoteReply, To: 1, From: from, Term: 5})
	}
	n.Step(Message{Kind: VoteReply, To: 1, From: 3, Term: 4})
	if n.role != Candidate {
		t.Fatal("duplicate or stale vote counted")
	}
	n.Step(Message{Kind: VoteReply, To: 1, From: 3, Term: 5})
	rd = drain(n)
	if n.role != Leader || len(rd.Entries) != 1 || len(rd.Entries[0].Data) > 0 {
		t.Fatal("missing leader no-op")
	}
	for i := 0; i < electionTicks; i++ {
		n.Tick()
		drain(n)
	}
	if n.role != Follower || n.state.Vote != 1 || n.leader != 0 {
		t.Fatal("isolated leader retained authority or forgot vote")
	}
}

func TestVoteSurvivesRestartAndLogFreshness(t *testing.T) {
	tail := Entry{Term: 3, Index: 2}
	n := member(t, 3, HardState{Term: 3, Commit: 1}, tail)
	request := Message{Kind: Vote, From: 2, To: 1, Term: 4, LogTerm: 2, Index: 200}
	n.Step(request)
	if !drain(n).Messages[0].Reject {
		t.Fatal("longer but outdated log elected")
	}
	request.LogTerm = 3
	request.Index = 1
	n.Step(request)
	if !drain(n).Messages[0].Reject {
		t.Fatal("shorter log elected")
	}
	request.Index = 2
	n.Step(request)
	rd := drain(n)
	if rd.Messages[0].Reject || rd.HardState.Vote != 2 {
		t.Fatal(rd)
	}
	n = member(t, 3, rd.HardState, tail)
	request.From = 3
	n.Step(request)
	if !drain(n).Messages[0].Reject {
		t.Fatal("voted twice across restart")
	}
	request.Term = 5
	n.Step(request)
	if drain(n).Messages[0].Reject {
		t.Fatal("vote blocked in next term")
	}
}

func TestOldTermCommitAndReadBarrier(t *testing.T) {
	n := member(t, 3, HardState{Term: 3, Commit: 1}, Entry{Term: 2, Index: 2})
	n.campaign(false)
	drain(n)
	n.Step(Message{Kind: VoteReply, From: 2, To: 1, Term: 4})
	drain(n)
	n.ReadIndex([]byte("r"))
	n.Step(Message{Kind: AppendReply, From: 2, To: 1, Term: 4, Index: 2})
	if n.state.Commit != 1 || n.pending["r"].index != 0 {
		t.Fatal("majority copied only the old-term entry")
	}
	n.Step(Message{Kind: ReadAck, From: 2, To: 1, Term: 4, Context: []byte("r")})
	if len(drain(n).Reads) != 0 {
		t.Fatal("read released before current term commit")
	}
	n.Step(Message{Kind: AppendReply, From: 2, To: 1, Term: 4, Index: 3})
	rd := drain(n)
	if n.state.Commit != 3 || len(rd.Committed) != 2 || n.pending["r"].index != 3 {
		t.Fatal(rd)
	}
	for _, ack := range []Message{
		{Kind: ReadAck, From: 2, To: 1, Term: 3, Context: []byte("r")},
		{Kind: ReadAck, From: 2, To: 1, Term: 4, Context: []byte("other")},
		{Kind: AppendReply, From: 2, To: 1, Term: 4, Index: 3},
	} {
		n.Step(ack)
		if len(drain(n).Reads) != 0 {
			t.Fatal("unrelated acknowledgement released a read")
		}
	}
	n.Step(Message{Kind: ReadAck, From: 2, To: 1, Term: 4, Context: []byte("r")})
	rd = drain(n)
	if len(rd.Reads) != 1 || rd.Reads[0].Index != 3 {
		t.Fatal(rd)
	}
	n.ReadIndex([]byte("lost"))
	drain(n)
	n.Step(Message{Kind: Append, From: 3, To: 1, Term: 5, Index: 3, LogTerm: 4})
	n.Step(Message{Kind: ReadAck, From: 2, To: 1, Term: 4, Context: []byte("lost")})
	if n.role != Follower || len(n.pending) != 0 || len(drain(n).Reads) != 0 {
		t.Fatal("read survived leadership loss")
	}
}

func TestShortAppendCannotCommitDivergentTail(t *testing.T) {
	n := member(t, 3, HardState{Term: 4, Commit: 2}, Entry{Index: 2, Term: 2}, Entry{Index: 3, Term: 3}, Entry{Index: 4, Term: 3})
	if rd := drain(n); len(rd.Committed) != 1 || rd.Committed[0].Index != 2 {
		t.Fatal("wrong restart replay")
	}
	m := Message{Kind: Append, From: 2, To: 1, Term: 5, Index: 2, LogTerm: 2, Commit: 4}
	n.Step(m)
	if n.state.Commit != 2 || n.last() != 4 || len(drain(n).Committed) > 0 {
		t.Fatal("heartbeat committed or deleted divergent tail")
	}
	m.Index, m.LogTerm = 4, 4
	n.Step(m)
	if ack := drain(n).Messages[0]; !ack.Reject || ack.Hint != 3 {
		t.Fatal("expected first index of conflicting term", ack)
	}
	m.Index, m.LogTerm = 2, 2
	m.Entries = []Entry{{Term: 5, Index: 3, Data: []byte("Z")}}
	n.Step(m)
	rd := drain(n)
	if n.last() != 3 || n.state.Commit != 3 || len(rd.Entries) != 1 || string(rd.Committed[0].Data) != "Z" {
		t.Fatal(rd)
	}
	n.Step(m)
	rd = drain(n)
	if len(rd.Committed) != 0 || len(rd.Entries) != 0 || rd.Messages[0].Index != 3 {
		t.Fatal("duplicate append", rd)
	}
	m.Term = 6
	m.Entries[0] = Entry{Term: 6, Index: 3}
	n.Step(m)
	if n.term(3) != 5 {
		t.Fatal("committed entry overwritten")
	}
}

func TestDelayedRejectionAndCheckpoint(t *testing.T) {
	n := member(t, 3, HardState{Term: 1, Commit: 1})
	n.campaign(false)
	drain(n)
	n.Step(Message{Kind: VoteReply, From: 2, To: 1, Term: 2})
	drain(n)
	n.Step(Message{Kind: AppendReply, From: 2, To: 1, Index: 2, Term: 2})
	drain(n)
	n.Step(Message{Kind: AppendReply, From: 2, To: 1, Index: 1, Term: 2, Reject: true, Hint: 1})
	if n.replicas[2].next != 3 || n.replicas[2].match != 2 {
		t.Fatal("stale rejection rewound match")
	}
	if n.Compact(3, nil) == nil {
		t.Fatal("checkpoint beyond applied")
	}
	if err := n.Compact(2, []byte("s")); err != nil {
		t.Fatal(err)
	}
	n.Tick()
	msgs := drain(n).Messages
	if !slices.ContainsFunc(msgs, func(m Message) bool { return m.To == 3 && m.Kind == InstallSnapshot && string(m.Snapshot.Data) == "s" }) {
		t.Fatal(msgs)
	}
}

func TestInstallAndReplaySnapshots(t *testing.T) {
	n := member(t, 3, HardState{Term: 3, Commit: 1}, Entry{Index: 2, Term: 2}, Entry{Index: 3, Term: 3})
	m := Message{Kind: InstallSnapshot, To: 1, From: 2, Term: 4, Snapshot: Snapshot{Index: 2, Term: 2}}
	n.Step(m)
	if rd := drain(n); rd.Snapshot.Index != 0 || n.last() != 3 || len(rd.Committed) != 1 {
		t.Fatal("matching history discarded", rd)
	}
	m.Snapshot = Snapshot{Index: 9, Term: 4, Data: []byte("nine")}
	n.Step(m)
	rd := drain(n)
	if rd.Snapshot.Index != 9 || rd.HardState.Commit != 9 || n.last() != 9 || len(rd.Committed) != 0 {
		t.Fatal(rd)
	}
	n.Step(m)
	if rd = drain(n); rd.Snapshot.Index != 0 || rd.Messages[0].Index != 9 {
		t.Fatal("duplicate snapshot", rd)
	}
}
