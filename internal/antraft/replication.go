package antraft

import (
	"errors"
	"slices"
)

// Each remote voter has one logical batch in flight. Ticks drive retries.
// Only an actual AppendReply advances match.
type progress struct {
	match, next uint64
	active      bool
	wait        int
}

func (n *Node) Propose(data []byte) error {
	if n.leader == 0 {
		return errors.New("no elected leader")
	}
	if n.role != Leader {
		n.send(Message{To: n.leader, Kind: ForwardWrite, Entries: []Entry{{Data: data}}})
		return nil
	}
	if n.last()-n.state.Commit >= 4096 {
		return errors.New("too many uncommitted entries")
	}
	n.appendLocal(data)
	return nil
}

func (n *Node) appendLocal(data []byte) {
	n.replace([]Entry{{Term: n.state.Term, Index: n.last() + 1, Data: data}})
	if n.majority() == 1 {
		n.commitMajority()
	}
	n.broadcast()
}

// Changes are staged here and made durable by the host before sending
// Append or AppendReply. A replacement always discards the old suffix.
func (n *Node) replace(entries []Entry) {
	first := entries[0].Index
	start := first - n.base.Index - 1
	n.entries = append(n.entries[:start], entries...)
	if n.dirty == 0 || first < n.dirty {
		n.dirty = first
	}
}

func (n *Node) broadcast() {
	for id, p := range n.replicas {
		n.replicate(id, p)
	}
}

func (n *Node) replicate(id uint64, p *progress) {
	if p.wait > 0 {
		return
	}
	if p.next <= n.base.Index {
		n.send(Message{To: id, Kind: InstallSnapshot, Snapshot: n.base})
		p.wait = 5
		return
	}
	prev := p.next - 1
	batch := n.entries[prev-n.base.Index:]
	size := 0
	for i, e := range batch {
		size += len(e.Data) + 32
		if i > 0 && (i >= 64 || size > 1<<20) {
			batch = batch[:i]
			break
		}
	}
	if len(batch) > 0 {
		p.wait = 1
	}
	// Empty AppendEntries is also our periodic heartbeat. Its prefix is
	// checked exactly like a data-bearing RPC before propagating commit.
	n.send(Message{To: id, Kind: Append, Index: prev, LogTerm: n.term(prev), Entries: batch, Commit: n.state.Commit})
}

func (n *Node) ack(id, index uint64) {
	n.send(Message{To: id, Kind: AppendReply, Index: index})
}

func (n *Node) receiveAppend(m Message) {
	if m.Index < n.base.Index {
		// An elected leader necessarily contains our compacted prefix.
		n.ack(m.From, n.base.Index)
		return
	}
	if m.Index > n.last() || n.term(m.Index) != m.LogTerm {
		hint := n.last() + 1
		if m.Index <= n.last() {
			hint = m.Index
			for hint > n.base.Index && n.term(hint-1) == n.term(m.Index) {
				hint--
			}
		}
		n.send(Message{To: m.From, Kind: AppendReply, Index: m.Index, Reject: true, Hint: hint})
		return
	}
	prevTerm := m.LogTerm
	for i, e := range m.Entries {
		if e.Index != m.Index+1+uint64(i) || e.Term < prevTerm || e.Term > m.Term {
			return
		}
		prevTerm = e.Term
	}
	for i, e := range m.Entries {
		if n.term(e.Index) == e.Term {
			continue
		}
		if e.Index <= n.state.Commit {
			return
		} // a committed entry cannot be replaced
		n.replace(m.Entries[i:])
		break
	}
	// A delayed short batch may leave a longer divergent local tail.
	// Only the prefix verified by this RPC can become committed.
	matched := m.Index + uint64(len(m.Entries))
	n.state.Commit = max(n.state.Commit, min(matched, m.Commit))
	n.ack(m.From, matched)
}

func (n *Node) receiveReply(m Message) {
	p := n.replicas[m.From]
	p.active = true
	if m.Reject {
		// A delayed rejection cannot undo a later acknowledgement.
		if m.Index != p.next-1 || m.Index <= p.match {
			return
		}
		p.next = max(p.match+1, min(m.Index, m.Hint))
		p.wait = 0
		n.replicate(m.From, p)
		return
	}
	if m.Index <= p.match || m.Index > n.last() {
		return
	}
	p.match, p.next, p.wait = m.Index, m.Index+1, 0
	if n.commitMajority() {
		n.broadcast()
	} else if p.next <= n.last() {
		n.replicate(m.From, p)
	}
}

func (n *Node) commitMajority() bool {
	matched := []uint64{n.last()}
	for _, p := range n.replicas {
		matched = append(matched, p.match)
	}
	slices.Sort(matched)
	index := matched[len(matched)-n.majority()]
	// Raft section 5.4.2: counting replicas may directly commit only an entry
	// from this term. Earlier entries become committed with its prefix.
	if index <= n.state.Commit || n.term(index) != n.state.Term {
		return false
	}
	n.state.Commit = index
	for _, b := range n.pending {
		if b.index == 0 {
			n.probe(b)
		}
	}
	return true
}

func (n *Node) receiveSnapshot(m Message) {
	ss := m.Snapshot
	if ss.Index == 0 || ss.Term == 0 || ss.Term > m.Term {
		return
	}
	switch {
	case ss.Index <= n.state.Commit:
		n.ack(m.From, n.state.Commit)
		return
	case n.term(ss.Index) == ss.Term:
		// The matching log already represents this snapshot. Apply it
		// normally and preserve any newer suffix.
		n.state.Commit = ss.Index
	default:
		n.base = ss
		n.entries = nil
		n.dirty = 0
		n.installing = true
		n.state.Commit = ss.Index
	}
	n.ack(m.From, ss.Index)
}
