package cluster

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"sync"
	"time"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

const groupHeader = "X-AntKV-Cluster"

type packet struct {
	snapshot bool
	body     []byte
}
type delivery struct {
	to               uint64
	snapshot, failed bool
}

// A bounded FIFO per peer keeps a slow member out of the Raft event loop.
// Like packet loss, a full queue is handled by Raft's replication retries.
type transport struct {
	group   string
	queues  map[uint64]chan packet
	in      chan pb.Message
	reports chan delivery
	wg      sync.WaitGroup
}

func newTransport(ctx context.Context, c Config, group string) *transport {
	t := &transport{group: group, queues: make(map[uint64]chan packet), in: make(chan pb.Message, 128), reports: make(chan delivery, 128)}
	for id, addr := range c.Peers {
		if id == c.ID {
			continue
		}
		q := make(chan packet, 64)
		t.queues[id] = q
		t.wg.Add(1)
		go t.sender(ctx, id, "http://"+addr+"/raft", q)
	}
	return t
}

func (t *transport) wait() { t.wg.Wait() }

func (n *Node) send(m pb.Message) error {
	// Marshal while the Ready batch still belongs to the event loop.
	body, err := m.Marshal()
	if err != nil {
		return err
	}
	p := packet{snapshot: m.Type == pb.MsgSnap, body: body}
	select {
	case n.transport.queues[m.To] <- p:
	default:
		n.report(delivery{to: m.To, snapshot: p.snapshot, failed: true})
	}
	return nil
}

func (n *Node) report(r delivery) {
	if r.failed {
		n.raft.ReportUnreachable(r.to)
	}
	if r.snapshot {
		status := raft.SnapshotFinish
		if r.failed {
			status = raft.SnapshotFailure
		}
		n.raft.ReportSnapshot(r.to, status)
	}
}

func (t *transport) sender(ctx context.Context, id uint64, url string, q <-chan packet) {
	defer t.wg.Done()
	client := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 1}, Timeout: 3 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	defer client.CloseIdleConnections()
	for {
		select {
		case <-ctx.Done():
			return
		case p := <-q:
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(p.body))
			if err == nil {
				req.Header.Set(groupHeader, t.group)
				req.Header.Set("Content-Type", "application/octet-stream")
				var resp *http.Response
				resp, err = client.Do(req)
				if err == nil {
					resp.Body.Close()
					if resp.StatusCode == http.StatusNoContent && !p.snapshot {
						continue
					}
					if resp.StatusCode != http.StatusNoContent {
						err = raft.ErrStepPeerNotFound
					}
				}
			}
			select {
			case t.reports <- delivery{to: id, failed: err != nil, snapshot: p.snapshot}:
			case <-ctx.Done():
				return
			}
		}
	}
}

// PeerHTTP accepts only wire messages from the configured group. The
// fingerprint detects misconfiguration, it is not authentication.
func (n *Node) PeerHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get(groupHeader) != n.transport.group {
		http.Error(w, "wrong cluster", http.StatusForbidden)
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 64<<20))
	var m pb.Message
	if err != nil || m.Unmarshal(body) != nil || m.To != n.cfg.ID || n.transport.queues[m.From] == nil || !wireMessage(m) {
		http.Error(w, "invalid raft message", http.StatusBadRequest)
		return
	}
	select {
	case <-n.done:
		http.Error(w, "stopped", http.StatusServiceUnavailable)
	case <-r.Context().Done():
	case n.transport.in <- m:
		w.WriteHeader(http.StatusNoContent)
	}
}

func wireMessage(m pb.Message) bool {
	switch m.Type {
	case pb.MsgProp, pb.MsgReadIndex, pb.MsgReadIndexResp:
		return len(m.Entries) == 1 && m.Entries[0].Type == pb.EntryNormal && len(m.Entries[0].Data) > 0
	case pb.MsgSnap:
		return m.Snapshot != nil && !raft.IsEmptySnap(*m.Snapshot)
	case pb.MsgApp, pb.MsgAppResp, pb.MsgVote, pb.MsgVoteResp, pb.MsgPreVote, pb.MsgPreVoteResp, pb.MsgHeartbeat, pb.MsgHeartbeatResp:
		return true
	default:
		return false
	}
}
