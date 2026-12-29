// Package mvcc implements the deterministic state machine. Only the Raft
// event loop may access a Store. In particular, Apply never reads a clock.
package mvcc

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
)

var (
	ErrCompacted = errors.New("revision compacted")
	ErrFuture    = errors.New("future revision")
)

type KV struct {
	Key            string `json:"key"`
	Value          string `json:"value"`
	CreateRevision int64  `json:"create_revision"`
	ModRevision    int64  `json:"mod_revision"`
	Version        int64  `json:"version"`
	Lease          string `json:"lease,omitempty"`
}

type Event struct {
	Type string `json:"type"`
	KV   KV     `json:"kv"`
}

// A batch is the indivisible unit of the watch stream.
type Batch struct {
	Revision int64   `json:"revision"`
	Events   []Event `json:"events"`
}

type RangeResult struct {
	Revision int64 `json:"revision"`
	KVs      []KV  `json:"kvs"`
}

type Compare struct {
	Key         string `json:"key"`
	ModRevision int64  `json:"mod_revision"`
}

type Op struct {
	Type  string `json:"type"`
	Key   string `json:"key"`
	Value string `json:"value,omitempty"`
	Lease string `json:"lease,omitempty"`
}

type Txn struct {
	Compare []Compare `json:"compare,omitempty"`
	Success []Op      `json:"success,omitempty"`
	Failure []Op      `json:"failure,omitempty"`
}

// Command is the object replicated in an EntryNormal. ID correlates the
// applied result with a waiting client, including on a forwarding follower.
type Command struct {
	ID         string `json:"id"`
	Type       string `json:"type"`
	Txn        Txn    `json:"txn,omitempty"`
	Revision   int64  `json:"revision,omitempty"`
	LeaseID    string `json:"lease_id,omitempty"`
	TTL        int64  `json:"ttl,omitempty"`
	NowMS      int64  `json:"now_ms,omitempty"`
	Generation uint64 `json:"generation,omitempty"`
}

type Result struct {
	Revision  int64   `json:"revision"`
	Succeeded bool    `json:"succeeded"`
	Events    []Event `json:"events,omitempty"`
	Lease     *Lease  `json:"lease,omitempty"`
	Error     string  `json:"error,omitempty"`
}

// Base holds the live keys at Compacted. The remaining batches are dense
// (Compacted+1 ... Revision). The per-key index can be rebuilt from these.
type Store struct {
	Revision  int64            `json:"revision"`
	Compacted int64            `json:"compacted"`
	Base      []KV             `json:"base"`
	Batches   []Batch          `json:"batches"`
	Leases    map[string]Lease `json:"leases"`
	index     map[string][]Event
	changed   chan struct{}
}

func New() *Store {
	return &Store{Leases: make(map[string]Lease), index: make(map[string][]Event), changed: make(chan struct{})}
}

func (s *Store) Snapshot() ([]byte, error) { return json.Marshal(s) }

func (s *Store) Restore(data []byte) error {
	next := New()
	if err := json.Unmarshal(data, next); err != nil {
		return err
	}
	if next.Leases == nil || next.Compacted < 0 || next.Revision-next.Compacted != int64(len(next.Batches)) {
		return errors.New("invalid MVCC snapshot")
	}
	for i, b := range next.Batches {
		if b.Revision != next.Compacted+int64(i)+1 || len(b.Events) == 0 {
			return errors.New("non-contiguous MVCC history")
		}
	}
	next.reindex()
	close(s.changed) // recheck watch cursors against the incoming snapshot
	*s = *next
	return nil
}

func (s *Store) reindex() {
	s.index = make(map[string][]Event)
	for _, kv := range s.Base {
		s.index[kv.Key] = []Event{{Type: "put", KV: kv}}
	}
	for _, b := range s.Batches {
		s.indexEvents(b.Events)
	}
}

func (s *Store) indexEvents(events []Event) {
	for _, e := range events {
		s.index[e.KV.Key] = append(s.index[e.KV.Key], e)
	}
}

func (s *Store) lookup(key string, rev int64) (KV, bool) {
	history := s.index[key]
	i := sort.Search(len(history), func(i int) bool { return history[i].KV.ModRevision > rev })
	if i == 0 || history[i-1].Type == "delete" {
		return KV{}, false
	}
	return history[i-1].KV, true
}

// Range at revision zero reads the latest applied version.
func (s *Store) Range(key string, prefix bool, rev int64) (RangeResult, error) {
	if rev == 0 {
		rev = s.Revision
	} else if rev <= s.Compacted {
		return RangeResult{}, ErrCompacted
	}
	if rev > s.Revision {
		return RangeResult{}, ErrFuture
	}
	out := RangeResult{Revision: rev, KVs: []KV{}}
	add := func(k string) {
		if kv, ok := s.lookup(k, rev); ok {
			out.KVs = append(out.KVs, kv)
		}
	}
	if !prefix {
		add(key)
		return out, nil
	}
	for k := range s.index {
		if strings.HasPrefix(k, key) {
			add(k)
		}
	}
	sort.Slice(out.KVs, func(i, j int) bool { return out.KVs[i].Key < out.KVs[j].Key })
	return out, nil
}

// Watch returns up to 64 matching revisions, the next inclusive cursor and
// an edge-triggered wakeup. Reading the history and taking the channel in
// the same turn prevents a gap between replay and live delivery.
type Window struct {
	Batches []Batch
	Next    int64
	Changed <-chan struct{}
}

func (s *Store) Watch(prefix string, from int64) (Window, error) {
	if from == 0 {
		from = s.Revision + 1
	}
	if from <= s.Compacted {
		return Window{}, ErrCompacted
	}
	w := Window{Next: from, Changed: s.changed}
	for ; w.Next <= s.Revision && len(w.Batches) < 64; w.Next++ {
		b := s.Batches[w.Next-s.Compacted-1]
		match := Batch{Revision: b.Revision}
		for _, e := range b.Events {
			if strings.HasPrefix(e.KV.Key, prefix) {
				match.Events = append(match.Events, e)
			}
		}
		if len(match.Events) > 0 {
			w.Batches = append(w.Batches, match)
		}
	}
	if w.Next <= s.Revision {
		w.Changed = nil
	} // more history is already available
	return w, nil
}

func (s *Store) wakeWatchers() {
	close(s.changed)
	s.changed = make(chan struct{})
}

func (s *Store) Apply(c Command) Result {
	out := Result{Succeeded: true}
	var err error
	switch c.Type {
	case "txn":
		out.Succeeded, out.Events, err = s.transaction(c.Txn)
	case "compact":
		if c.Revision <= s.Compacted {
			err = ErrCompacted
			break
		}
		base, e := s.Range("", true, c.Revision)
		if e != nil {
			err = e
			break
		}
		s.Base = base.KVs
		s.Batches = append([]Batch(nil), s.Batches[c.Revision-s.Compacted:]...)
		s.Compacted = c.Revision
		s.reindex()
		s.wakeWatchers()
	case "grant", "keepalive", "revoke", "expire":
		out.Lease, out.Events, err = s.lease(c)
	default:
		err = errors.New("unknown command")
	}
	if err != nil {
		out.Error = err.Error()
		out.Succeeded = false
	}
	if len(out.Events) > 0 {
		s.Revision++
		s.Batches = append(s.Batches, Batch{Revision: s.Revision, Events: out.Events})
		s.indexEvents(out.Events)
		s.wakeWatchers()
	}
	out.Revision = s.Revision
	return out
}

func (t Txn) Validate() error {
	if len(t.Compare)+len(t.Success)+len(t.Failure) > 128 {
		return errors.New("at most 128 comparisons and operations")
	}
	for _, cmp := range t.Compare {
		if cmp.Key == "" || cmp.ModRevision < 0 {
			return errors.New("invalid comparison")
		}
	}
	for _, branch := range [][]Op{t.Success, t.Failure} {
		seen := make(map[string]bool)
		for _, op := range branch {
			if op.Key == "" || seen[op.Key] {
				return errors.New("keys must be nonempty and unique within each branch")
			}
			seen[op.Key] = true
			if op.Type != "put" && op.Type != "delete" {
				return errors.New("operation must be put or delete")
			}
			if op.Type == "delete" && (op.Value != "" || op.Lease != "") {
				return errors.New("delete only accepts a key")
			}
		}
	}
	return nil
}

func (s *Store) transaction(t Txn) (bool, []Event, error) {
	if err := t.Validate(); err != nil {
		return false, nil, err
	}
	ok := true
	for _, cmp := range t.Compare {
		kv, _ := s.lookup(cmp.Key, s.Revision) // absent keys have mod_revision zero
		if kv.ModRevision != cmp.ModRevision {
			ok = false
			break
		}
	}
	ops := t.Success
	if !ok {
		ops = t.Failure
	}
	// Stage all changes before touching the index. An invalid lease must
	// abort the entire branch, even if it appears in the last operation.
	var events []Event
	for _, op := range ops {
		old, exists := s.lookup(op.Key, s.Revision)
		kv := KV{Key: op.Key, ModRevision: s.Revision + 1}
		if op.Type == "delete" {
			if !exists {
				continue
			}
		} else {
			if _, found := s.Leases[op.Lease]; op.Lease != "" && !found {
				return false, nil, fmt.Errorf("unknown lease %q", op.Lease)
			}
			kv.Value, kv.Lease = op.Value, op.Lease
			kv.CreateRevision = old.CreateRevision
			if !exists {
				kv.CreateRevision = kv.ModRevision
			}
			kv.Version = old.Version + 1
		}
		events = append(events, Event{Type: op.Type, KV: kv})
	}
	return ok, events, nil
}
