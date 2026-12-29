package antraft

import (
	"bytes"
	"cmp"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
)

// Exercise five voters without the adapter or the etcd library. The scheduler
// delivers at most one hop per logical tick and may drop, duplicate or delay
// individual RPCs. A restart reconstructs a voter from its saved batch only.
func TestUnreliableNetwork(t *testing.T) {
	for _, seed := range []uint64{7, 29, 51, 103} {
		t.Run(fmt.Sprint(seed), func(t *testing.T) { simulate(t, seed) })
	}
}

type voterDisk struct {
	hard HardState
	tail []Entry
}

func simulate(t *testing.T, seed uint64) {
	rng := rand.New(rand.NewPCG(seed, 1))
	ids := []uint64{1, 2, 3, 4, 5}
	base := Snapshot{Index: 1, Term: 1}
	nodes := map[uint64]*Node{}
	disks := map[uint64]*voterDisk{}
	leaders := map[uint64]uint64{}
	committed := map[uint64]Entry{}
	var queue []Message
	now := 0
	save := func(id uint64) {
		n, d := nodes[id], disks[id]
		if n.role == Leader {
			if old := leaders[n.state.Term]; old != 0 && old != id {
				t.Fatalf("term %d elected %d and %d", n.state.Term, old, id)
			}
			leaders[n.state.Term] = id
		}
		if !n.HasReady() {
			return
		}
		rd := n.Ready()
		if rd.HardState.Term != 0 {
			h := rd.HardState
			if h.Term < d.hard.Term || h.Commit < d.hard.Commit || (h.Term == d.hard.Term && d.hard.Vote != 0 && h.Vote != d.hard.Vote) {
				t.Fatalf("tick %d voter %d hard state %+v -> %+v", now, id, d.hard, h)
			}
			d.hard = h
		}
		if len(rd.Entries) != 0 {
			off := rd.Entries[0].Index - 2
			d.tail = append(d.tail[:off], rd.Entries...)
		}
		for _, e := range rd.Committed {
			if prev, ok := committed[e.Index]; ok && (prev.Term != e.Term || !bytes.Equal(prev.Data, e.Data)) {
				t.Fatalf("tick %d voter %d committed two values at %d", now, id, e.Index)
			}
			committed[e.Index] = e
		}
		// Stabilize map iteration order so a failing seed can be replayed.
		messages := slices.Clone(rd.Messages)
		slices.SortStableFunc(messages, func(a, b Message) int { return cmp.Compare(a.To, b.To) })
		for _, m := range messages {
			m.Entries = slices.Clone(m.Entries)
			queue = append(queue, m)
		}
		n.Advance()
	}
	restart := func(id uint64) {
		d := disks[id]
		n, err := New(id, ids, d.hard, base, d.tail)
		if err != nil {
			t.Fatal(err)
		}
		nodes[id] = n
		save(id)
	}
	for _, id := range ids {
		disks[id] = &voterDisk{hard: HardState{Term: 1, Commit: 1}}
		restart(id)
	}
	for now = 0; now < 420; now++ {
		faulty := now < 300
		if faulty && now%23 == 0 {
			restart(ids[rng.IntN(len(ids))])
		}
		for _, id := range ids {
			n := nodes[id]
			if n.elapsed == 0 {
				n.timeout = electionTicks + rng.IntN(electionTicks)
			}
			n.Tick()
			save(id)
			if n.role == Leader && now < 390 && now%3 == 0 {
				if err := n.Propose([]byte(fmt.Sprintf("%d/%d", now, id))); err != nil {
					t.Fatal(err)
				}
				save(id)
			}
		}
		incoming := queue
		queue = nil
		rng.Shuffle(len(incoming), func(i, j int) { incoming[i], incoming[j] = incoming[j], incoming[i] })
		for _, m := range incoming {
			if faulty {
				if now >= 100 && now < 170 && (m.From <= 2) != (m.To <= 2) {
					continue
				}
				switch rng.IntN(10) {
				case 0, 1:
					continue
				case 2:
					queue = append(queue, m)
					continue
				case 3:
					queue = append(queue, m)
				}
			}
			nodes[m.To].Step(m)
			save(m.To)
		}
	}
	if len(committed) < 10 {
		t.Fatal("cluster made too little progress after healing")
	}
	for id, d := range disks {
		if d.hard.Commit != uint64(len(committed))+1 || len(d.tail) != len(committed) {
			t.Fatalf("member %d failed to converge: commit=%d last=%d expected=%d", id, d.hard.Commit, len(d.tail)+1, len(committed)+1)
		}
		for i, e := range d.tail {
			want := committed[uint64(i+2)]
			if e.Term != want.Term || !bytes.Equal(e.Data, want.Data) {
				t.Fatalf("voter %d diverged at index %d", id, e.Index)
			}
		}
	}
}
