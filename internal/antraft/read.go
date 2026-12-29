package antraft

// A barrier belongs to one unique client context in one leadership term.
// Only replies to this specific probe count, never past heartbeat traffic.
type barrier struct {
	from, index uint64
	context     []byte
	acks        map[uint64]bool
	age         int
}

func (n *Node) ReadIndex(ctx []byte) {
	if n.role == Leader {
		n.beginRead(n.id, ctx)
	} else if n.leader != 0 {
		n.send(Message{To: n.leader, Kind: ForwardRead, Context: ctx})
	}
}

func (n *Node) beginRead(from uint64, ctx []byte) {
	if len(ctx) == 0 || n.pending[string(ctx)] != nil {
		return
	}
	b := &barrier{from: from, context: ctx, acks: map[uint64]bool{n.id: true}}
	n.pending[string(ctx)] = b
	// Until our first current-term commit we may not know the true
	// committed prefix inherited from the previous leader.
	if n.term(n.state.Commit) == n.state.Term {
		n.probe(b)
	}
}

func (n *Node) probe(b *barrier) {
	if b.index == 0 {
		b.index = n.state.Commit
	}
	if n.majority() == 1 {
		n.finishRead(b)
		return
	}
	for id := range n.replicas {
		if !b.acks[id] {
			n.send(Message{To: id, Kind: ReadProbe, Context: b.context})
		}
	}
}

func (n *Node) confirmRead(m Message) {
	b := n.pending[string(m.Context)]
	if b == nil || b.index == 0 {
		return
	}
	n.replicas[m.From].active = true
	b.acks[m.From] = true
	if len(b.acks) >= n.majority() {
		n.finishRead(b)
	}
}

func (n *Node) finishRead(b *barrier) {
	delete(n.pending, string(b.context))
	if b.from == n.id {
		n.reads = append(n.reads, ReadState{Index: b.index, Context: b.context})
	} else {
		n.send(Message{To: b.from, Kind: ReadResult, Index: b.index, Context: b.context})
	}
}

func (n *Node) retryReads() {
	for key, b := range n.pending {
		b.age++
		if b.age >= 50 {
			delete(n.pending, key)
			continue
		}
		if b.index != 0 && b.age%3 == 0 {
			n.probe(b)
		}
	}
}
