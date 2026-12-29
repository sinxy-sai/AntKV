package server

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sinxy-sai/AntKV/internal/cluster"
	"github.com/sinxy-sai/AntKV/internal/mvcc"
)

// Real TCP, independent bbolt files, no mock election or manual tick.
type lab struct {
	t       *testing.T
	cfg     map[uint64]cluster.Config
	running map[uint64]*Server
	client  http.Client
}

func bothEngines(t *testing.T, count uint64, test func(*testing.T, *lab)) {
	t.Helper()
	for _, engine := range []string{cluster.AntKV, cluster.Etcd} {
		t.Run(engine, func(t *testing.T) {
			x := newLab(t, count, engine)
			for id := range x.running {
				if got := x.status(id).Raft; got != engine {
					t.Fatalf("member %d runs %q, want %q", id, got, engine)
				}
			}
			test(t, x)
		})
	}
}

func newLab(t *testing.T, count uint64, engine string) *lab {
	t.Helper()
	x := &lab{t: t, cfg: map[uint64]cluster.Config{}, running: map[uint64]*Server{}, client: http.Client{Timeout: 8 * time.Second}}
	root := t.TempDir()
	peers := map[uint64]string{}
	listeners := map[uint64]net.Listener{}
	t.Cleanup(func() {
		for _, s := range x.running {
			if err := s.Close(); err != nil {
				t.Error(err)
			}
		}
		for _, l := range listeners {
			l.Close()
		}
	})
	for i := uint64(1); i <= count; i++ {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners[i] = l
		peers[i] = l.Addr().String()
		x.cfg[i] = cluster.Config{ID: i, Raft: engine, Cluster: t.Name(), Dir: filepath.Join(root, fmt.Sprint(i)), Peers: peers, SnapshotEvery: 5}
	}
	for id, l := range listeners {
		x.start(id, l)
	}
	return x
}

func (x *lab) start(id uint64, l net.Listener) {
	x.t.Helper()
	if l == nil {
		var err error
		l, err = net.Listen("tcp", x.cfg[id].Peers[id])
		if err != nil {
			x.t.Fatal(err)
		}
	}
	s, err := Start(x.cfg[id], l)
	if err != nil {
		x.t.Fatal(err)
	}
	x.running[id] = s
}

func (x *lab) stop(id uint64) {
	x.t.Helper()
	if err := x.running[id].Close(); err != nil {
		x.t.Fatal(err)
	}
	delete(x.running, id)
}

func (x *lab) url(id uint64, path string) string {
	return "http://" + x.cfg[id].Peers[id] + "/v1/" + path
}

func (x *lab) request(id uint64, method, path, body string, code int, v any) {
	x.t.Helper()
	req, err := http.NewRequest(method, x.url(id, path), strings.NewReader(body))
	if err != nil {
		x.t.Fatal(err)
	}
	resp, err := x.client.Do(req)
	if err != nil {
		x.t.Fatal(err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil || resp.StatusCode != code {
		x.t.Fatalf("%s %s: want %d, got %d %s (%v)", method, path, code, resp.StatusCode, data, err)
	}
	if v != nil {
		if err = json.Unmarshal(data, v); err != nil {
			x.t.Fatal(err)
		}
	}
}

func (x *lab) eventually(label string, ok func() bool) {
	x.t.Helper()
	deadline := time.Now().Add(12 * time.Second)
	for time.Now().Before(deadline) {
		if ok() {
			return
		}
		time.Sleep(40 * time.Millisecond)
	}
	x.t.Fatalf("timeout waiting for %s", label)
}

func (x *lab) status(id uint64) cluster.Status {
	var st cluster.Status
	x.request(id, "GET", "status", "", 200, &st)
	return st
}

func (x *lab) leader() uint64 {
	x.t.Helper()
	var leader uint64
	x.eventually("stable leader", func() bool {
		leader = 0
		for id := range x.running {
			st := x.status(id)
			if st.Leader == 0 || x.running[st.Leader] == nil || (leader != 0 && st.Leader != leader) {
				return false
			}
			leader = st.Leader
		}
		return x.status(leader).Role == "Leader"
	})
	return leader
}

func TestFailoverSnapshotAndQuorum(t *testing.T) {
	bothEngines(t, 3, failoverSnapshotAndQuorum)
}

func failoverSnapshotAndQuorum(t *testing.T, x *lab) {
	leader := x.leader()
	follower := leader%3 + 1
	var r mvcc.Result
	x.request(follower, "PUT", "kv?key=k", `{"value":"before"}`, 200, &r)
	if r.Revision != 1 || !r.Succeeded {
		t.Fatal(r)
	}
	x.stop(leader)
	newLeader := x.leader()
	if leader == newLeader {
		t.Fatal("failed leader still elected")
	}
	var read mvcc.RangeResult
	x.request(follower, "GET", "kv?key=k", "", 200, &read)
	if len(read.KVs) != 1 || read.KVs[0].Value != "before" {
		t.Fatal(read)
	}
	for i := 1; i <= 12; i++ {
		x.request(follower, "PUT", "kv?key=k", fmt.Sprintf(`{"value":"after-%d"}`, i), 200, &r)
	}
	checkpoint := x.status(newLeader).Snapshot
	if checkpoint <= 3 {
		t.Fatal("no checkpoint")
	}
	x.start(leader, nil)
	x.eventually("lagging peer to install snapshot and tail", func() bool {
		st := x.status(leader)
		return st.Revision == 13 && st.Snapshot >= checkpoint
	})
	x.request(leader, "GET", "kv?key=k&consistency=local", "", 200, &read)
	if len(read.KVs) != 1 || read.KVs[0].Value != "after-12" {
		t.Fatal(read)
	}
	x.request(leader, "GET", "kv?key=k&revision=1", "", 200, &read)
	if len(read.KVs) != 1 || read.KVs[0].Value != "before" {
		t.Fatal("lost historical version", read)
	}

	// Leave just the current leader. It may still believe it leads, but
	// neither a new proposal nor ReadIndex may complete on its own.
	remaining := x.leader()
	for id := range x.running {
		if id != remaining {
			x.stop(id)
		}
	}
	n := x.running[remaining].node
	ctx, cancel := context.WithTimeout(context.Background(), 400*time.Millisecond)
	_, err := n.Write(ctx, mvcc.Command{Type: "txn", Txn: mvcc.Txn{Success: []mvcc.Op{{Key: "other", Type: "put"}}}})
	cancel()
	if err == nil {
		t.Fatal("minority acknowledged a write")
	}
	ctx, cancel = context.WithTimeout(context.Background(), 400*time.Millisecond)
	_, err = n.Range(ctx, "k", false, 0, false)
	cancel()
	if err == nil {
		t.Fatal("minority served a linearizable read")
	}
	x.request(remaining, "GET", "kv?key=k&consistency=local", "", 200, &read)
	if read.Revision != 13 {
		t.Fatal("uncommitted result visible", read)
	}
	x.stop(remaining)
	for id := range x.cfg {
		x.start(id, nil)
	}
	x.leader()
	x.request(1, "GET", "kv?key=k", "", 200, &read)
	if len(read.KVs) != 1 || read.KVs[0].Value != "after-12" {
		t.Fatal("restart", read)
	}
}

func TestConcurrentCreateOnly(t *testing.T) {
	bothEngines(t, 3, concurrentCreateOnly)
}

func concurrentCreateOnly(t *testing.T, x *lab) {
	x.leader()
	const clients = 18
	var wg sync.WaitGroup
	results := make(chan bool, clients)
	for i := 0; i < clients; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 7*time.Second)
			defer cancel()
			c := mvcc.Command{Type: "txn", Txn: mvcc.Txn{Compare: []mvcc.Compare{{Key: "lock", ModRevision: 0}},
				Success: []mvcc.Op{{Type: "put", Key: "lock", Value: fmt.Sprint(i)}}}}
			r, err := x.running[uint64(i%3)+1].node.Write(ctx, c)
			if err != nil || r.Revision != 1 || r.Error != "" {
				t.Errorf("bad CAS result: %+v %v", r, err)
				return
			}
			results <- r.Succeeded
		}()
	}
	wg.Wait()
	close(results)
	winners := 0
	for ok := range results {
		if ok {
			winners++
		}
	}
	if winners != 1 {
		t.Fatalf("%d successful claims", winners)
	}
}

func TestHTTPWatchLeaseAndCompact(t *testing.T) {
	bothEngines(t, 1, httpWatchLeaseAndCompact)
}

func httpWatchLeaseAndCompact(t *testing.T, x *lab) {
	id := x.leader()
	x.request(id, "PUT", "kv?key=other", `{"value":"x"}`, 200, nil)
	x.request(id, "POST", "txn", `{"success":[{"type":"put","key":"/a"},{"type":"put","key":"/b"}]}`, 200, nil)
	resp, err := x.client.Get(x.url(id, "watch?prefix=/&from=1"))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	dec := json.NewDecoder(resp.Body)
	var start map[string]int64
	if err = dec.Decode(&start); err != nil || start["next_revision"] != 1 {
		t.Fatal(start, err)
	}
	next := func(rev int64, count int, kind string) {
		t.Helper()
		var b mvcc.Batch
		if err := dec.Decode(&b); err != nil || b.Revision != rev || len(b.Events) != count || b.Events[0].Type != kind {
			t.Fatal(b, err)
		}
	}
	next(2, 2, "put")
	var grant mvcc.Result
	x.request(id, "POST", "lease/grant", `{"ttl":1}`, 200, &grant)
	if grant.Lease == nil {
		t.Fatal(grant)
	}
	x.request(id, "POST", "lease/keepalive", fmt.Sprintf(`{"id":%q}`, grant.Lease.ID), 200, nil)
	x.request(id, "PUT", "kv?key=/ttl", fmt.Sprintf(`{"value":"test","lease":%q}`, grant.Lease.ID), 200, nil)
	next(3, 1, "put")
	next(4, 1, "delete")
	x.request(id, "POST", "compact", `{"revision":2}`, 200, nil)
	x.request(id, "GET", "kv?key=/a&revision=2", "", 410, nil)
	x.request(id, "GET", "watch?from=2", "", 410, nil)
	x.request(id, "GET", "kv?key=/a&revision=5", "", 400, nil)
	x.request(id, "PUT", "kv?key=a", `{"value":"x","typo":true}`, 400, nil)
	x.request(id, "PUT", "kv?key=a", `null`, 400, nil)
	x.request(id, "PUT", "kv?key=a", `{}`, 400, nil)
	x.request(id, "GET", "kv?prefix=&key=x", "", 400, nil)
	x.request(id, "POST", "txn", `{"success":[{"type":"put","key":"k"},{"type":"delete","key":"k"}]}`, 400, nil)
	if st := x.status(id); st.Revision != 4 || st.Compacted != 2 || st.Leases != 0 {
		t.Fatal(st)
	}
}
