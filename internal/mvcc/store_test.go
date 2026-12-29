package mvcc

import (
	"bytes"
	"errors"
	"fmt"
	"testing"
)

func txn(ops ...Op) Command  { return Command{Type: "txn", Txn: Txn{Success: ops}} }
func put(key, val string) Op { return Op{Type: "put", Key: key, Value: val} }
func del(key string) Op      { return Op{Type: "delete", Key: key} }

func TestMVCCAndTransactions(t *testing.T) {
	s := New()
	r := s.Apply(txn(put("b", "1"), put("a", "2")))
	if r.Revision != 1 || len(r.Events) != 2 || r.Events[1].KV.ModRevision != 1 {
		t.Fatal(r)
	}
	check := Command{Type: "txn", Txn: Txn{Compare: []Compare{{"a", 1}}, Success: []Op{put("a", "3")}, Failure: []Op{del("b")}}}
	if r = s.Apply(check); !r.Succeeded || r.Events[0].KV.Version != 2 {
		t.Fatal(r)
	}
	if r = s.Apply(check); r.Succeeded || r.Error != "" || r.Revision != 3 || r.Events[0].Type != "delete" {
		t.Fatal(r)
	}
	if r = s.Apply(txn(del("b"))); r.Revision != 3 || len(r.Events) != 0 {
		t.Fatal(r)
	}
	if r = s.Apply(txn(put("b", "4"))); r.Events[0].KV.CreateRevision != 4 || r.Events[0].KV.Version != 1 {
		t.Fatal(r)
	}
	keys, err := s.Range("", true, 1)
	if err != nil || len(keys.KVs) != 2 || keys.KVs[0].Value != "2" || keys.KVs[1].Key != "b" {
		t.Fatal(keys, err)
	}
	if keys, err = s.Range("b", false, 3); err != nil || len(keys.KVs) != 0 {
		t.Fatal(keys, err)
	}
	if _, err = s.Range("", true, 5); !errors.Is(err, ErrFuture) {
		t.Fatal(err)
	}
	for _, bad := range []Command{txn(put("a", "4"), del("a")), txn(put("a", "4"), Op{Type: "put", Key: "new", Lease: "missing"})} {
		if r = s.Apply(bad); r.Error == "" || r.Revision != 4 || len(r.Events) != 0 {
			t.Fatal(r)
		}
		if a, _ := s.lookup("a", 4); a.Value != "3" {
			t.Fatal("partial commit", a)
		}
	}
}

func TestWatchCompactionAndRecovery(t *testing.T) {
	s := New()
	w, err := s.Watch("/", 0)
	if err != nil || w.Next != 1 {
		t.Fatal(w, err)
	}
	s.Apply(txn(put("/stable", "v"), put("other", "v")))
	select {
	case <-w.Changed:
	default:
		t.Fatal("lost notification")
	}
	for i := 0; i < 70; i++ {
		s.Apply(txn(put("/k", fmt.Sprint(i)), put("/b", "x")))
	}
	w, err = s.Watch("/", w.Next)
	if err != nil || len(w.Batches) != 64 || w.Next != 65 || w.Changed != nil || len(w.Batches[0].Events) != 1 || len(w.Batches[1].Events) != 2 {
		t.Fatal(w, err)
	}
	if r := s.Apply(Command{Type: "compact", Revision: 65}); !r.Succeeded || r.Revision != 71 {
		t.Fatal(r)
	}
	if _, err = s.Watch("/", 65); !errors.Is(err, ErrCompacted) {
		t.Fatal(err)
	}
	if _, err = s.Range("/k", false, 65); !errors.Is(err, ErrCompacted) {
		t.Fatal(err)
	}
	data, err := s.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	restored := New()
	if err = restored.Restore(data); err != nil {
		t.Fatal(err)
	}
	keys, err := restored.Range("/", true, 66)
	if err != nil || len(keys.KVs) != 3 || keys.KVs[1].Value != "64" || keys.KVs[2].ModRevision != 1 {
		t.Fatal(keys, err)
	}
	w, err = restored.Watch("/k", 66)
	if err != nil || w.Next != 72 || len(w.Batches) != 6 || w.Changed == nil {
		t.Fatal(w, err)
	}
	restored.Apply(Command{Type: "compact", Revision: 71})
	if current, err := restored.Range("", true, 0); err != nil || len(current.KVs) != 4 {
		t.Fatal(current, err)
	}
	if err = restored.Restore([]byte("{")); err == nil || restored.Revision != 71 {
		t.Fatal("malformed restore changed state")
	}
}

func TestLeaseRenewalBeatsStaleExpiry(t *testing.T) {
	s := New()
	s.Apply(Command{Type: "grant", LeaseID: "L", TTL: 5, NowMS: 1000})
	attached := func(k string) Op { return Op{Type: "put", Key: k, Lease: "L"} }
	s.Apply(txn(attached("z"), attached("a"), attached("b")))
	s.Apply(txn(put("b", "detached")))
	due := s.Expired(6000)
	if len(due) != 1 || len(s.Expired(5999)) != 0 {
		t.Fatal(due)
	}
	s.Apply(Command{Type: "keepalive", LeaseID: "L", NowMS: 5000})
	if r := s.Apply(due[0]); r.Revision != 2 || len(s.Leases) != 1 {
		t.Fatal(r)
	}
	raw, _ := s.Snapshot()
	follower := New()
	if err := follower.Restore(raw); err != nil {
		t.Fatal(err)
	}
	for _, replica := range []*Store{s, follower} {
		r := replica.Apply(replica.Expired(10000)[0])
		if r.Revision != 3 || len(r.Events) != 2 || r.Events[0].KV.Key != "a" || r.Events[1].KV.Key != "z" {
			t.Fatal(r)
		}
		if kv, ok := replica.lookup("b", 3); !ok || kv.Lease != "" {
			t.Fatal(kv)
		}
	}
	left, _ := s.Snapshot()
	right, _ := follower.Snapshot()
	if !bytes.Equal(left, right) {
		t.Fatal("lease expiry diverged")
	}
}
