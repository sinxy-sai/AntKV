package antraft

func (n *Node) follow(term, leader uint64) {
	if term > n.state.Term {
		n.state.Term = term
		n.state.Vote = 0
	}
	// Keep Vote on a same-term transition. Losing a quorum does not
	// entitle a former leader to vote a second time in its own term.
	n.role, n.leader = Follower, leader
	n.votes = nil
	n.replicas = nil
	n.pending = nil
	n.resetTimer()
}

func (n *Node) campaign(pre bool) {
	n.resetTimer()
	n.leader = 0
	n.votes = map[uint64]bool{n.id: true}
	kind, term := PreVote, n.state.Term+1
	if pre {
		n.role = PreCandidate
	} else {
		n.role = Candidate
		n.state.Term = term
		n.state.Vote = n.id
		kind = Vote
	}
	if n.majority() == 1 {
		if pre {
			n.campaign(false)
		} else {
			n.win()
		}
		return
	}
	for _, id := range n.voters {
		if id != n.id {
			n.send(Message{To: id, Kind: kind, Term: term, Index: n.last(), LogTerm: n.term(n.last())})
		}
	}
}

func (n *Node) upToDate(m Message) bool {
	lastTerm := n.term(n.last())
	return m.LogTerm > lastTerm || (m.LogTerm == lastTerm && m.Index >= n.last())
}

func (n *Node) preVote(m Message) {
	if m.Kind == PreVote {
		// Keep a recently heard leader stable when an isolated peer returns.
		live := n.leader != 0 && n.elapsed < electionTicks
		grant := !live && m.Term > n.state.Term && n.upToDate(m)
		term := n.state.Term
		if grant {
			term = m.Term
		}
		n.send(Message{To: m.From, Kind: PreVoteReply, Term: term, Reject: !grant})
		return
	}
	if m.Reject && m.Term > n.state.Term {
		n.follow(m.Term, 0)
	} else if !m.Reject && n.role == PreCandidate && m.Term == n.state.Term+1 {
		n.tally(m)
	}
}

func (n *Node) vote(m Message) {
	grant := (n.state.Vote == 0 || n.state.Vote == m.From) && n.upToDate(m)
	if grant {
		n.state.Vote = m.From
		n.follow(m.Term, 0)
	}
	n.send(Message{To: m.From, Kind: VoteReply, Reject: !grant})
}

func (n *Node) tally(m Message) {
	if m.Reject || n.votes[m.From] {
		return
	}
	n.votes[m.From] = true
	if len(n.votes) < n.majority() {
		return
	}
	if n.role == PreCandidate {
		n.campaign(false)
	} else {
		n.win()
	}
}

func (n *Node) win() {
	n.role, n.leader = Leader, n.id
	n.elapsed = 0
	n.votes = nil
	n.pending = make(map[string]*barrier)
	n.replicas = make(map[uint64]*progress)
	for _, id := range n.voters {
		if id != n.id {
			n.replicas[id] = &progress{next: n.last() + 1}
		}
	}
	// Establish a current-term commit before serving ReadIndex, even
	// when the cluster has no user traffic after the election.
	n.appendLocal(nil)
}
