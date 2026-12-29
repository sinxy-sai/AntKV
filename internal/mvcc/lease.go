package mvcc

import (
	"errors"
	"sort"
)

type Lease struct {
	ID         string `json:"id"`
	TTL        int64  `json:"ttl"`
	DeadlineMS int64  `json:"deadline_ms"`
	Generation uint64 `json:"generation"`
}

// Only the leader proposes expiry. Replicas compare the generation in the
// log, so a queued expiration cannot delete a subsequently renewed lease.
func (s *Store) Expired(nowMS int64) []Command {
	var expired []Command
	for id, l := range s.Leases {
		if l.DeadlineMS <= nowMS {
			expired = append(expired, Command{Type: "expire", LeaseID: id, Generation: l.Generation})
		}
	}
	return expired
}

func (s *Store) lease(c Command) (*Lease, []Event, error) {
	l, exists := s.Leases[c.LeaseID]
	if c.Type == "expire" && (!exists || c.Generation != l.Generation) {
		return nil, nil, nil
	}
	if c.Type == "grant" {
		if c.LeaseID == "" || exists || c.TTL < 1 || c.TTL > 86400 {
			return nil, nil, errors.New("invalid grant, ttl must be 1..86400 seconds")
		}
		l = Lease{ID: c.LeaseID, TTL: c.TTL}
	} else if !exists {
		return nil, nil, errors.New("unknown lease")
	}

	if c.Type == "grant" || c.Type == "keepalive" {
		l.Generation++
		l.DeadlineMS = max(l.DeadlineMS, c.NowMS+l.TTL*1000)
		s.Leases[l.ID] = l
		return &l, nil, nil
	}
	// Revocation deletes only keys still attached to this lease. Sorting
	// gives all replicas the same event order even with randomized Go maps.
	var events []Event
	for k := range s.index {
		if kv, ok := s.lookup(k, s.Revision); ok && kv.Lease == l.ID {
			events = append(events, Event{Type: "delete", KV: KV{Key: k, ModRevision: s.Revision + 1}})
		}
	}
	sort.Slice(events, func(i, j int) bool { return events[i].KV.Key < events[j].KV.Key })
	delete(s.Leases, l.ID)
	return &l, events, nil
}
