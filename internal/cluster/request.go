package cluster

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"time"

	"github.com/sinxy-sai/AntKV/internal/mvcc"
	"go.etcd.io/raft/v3"
)

type request struct {
	ctx   context.Context
	local bool
	cmd   *mvcc.Command
	read  func() response
	index uint64
	reply chan response
}

type response struct {
	write  mvcc.Result
	kv     mvcc.RangeResult
	watch  mvcc.Window
	status Status
	err    error
}

func (n *Node) call(ctx context.Context, r *request) response {
	r.ctx = ctx
	r.reply = make(chan response, 1)
	select {
	case <-ctx.Done():
		return response{err: ctx.Err()}
	case <-n.done:
		return response{err: ErrStopped}
	case n.requests <- r:
	}
	select {
	case <-ctx.Done():
		return response{err: ctx.Err()}
	case <-n.done:
		return response{err: ErrStopped}
	case out := <-r.reply:
		return out
	}
}

func (n *Node) accept(r *request) {
	if r.ctx.Err() != nil {
		return
	}
	if r.local {
		r.reply <- r.read()
		return
	}
	if n.raft.BasicStatus().Lead == raft.None {
		r.reply <- response{err: ErrNoLeader}
		return
	}
	n.seq++
	id := n.session + "-" + strconv.FormatUint(n.seq, 10)
	if r.cmd != nil {
		c := r.cmd
		c.ID = id
		if c.Type == "grant" {
			c.LeaseID = id
		}
		if c.Type == "grant" || c.Type == "keepalive" {
			c.NowMS = time.Now().UnixMilli()
		}
		data, err := json.Marshal(c)
		if err == nil {
			err = n.raft.Propose(data)
		}
		if err != nil {
			r.reply <- response{err: err}
			return
		}
	} else {
		n.raft.ReadIndex([]byte(id))
	}
	n.pending[id] = r
}

func (n *Node) Write(ctx context.Context, c mvcc.Command) (mvcc.Result, error) {
	out := n.call(ctx, &request{cmd: &c})
	return out.write, out.err
}

func (n *Node) Range(ctx context.Context, key string, prefix bool, rev int64, local bool) (mvcc.RangeResult, error) {
	out := n.call(ctx, &request{local: local, read: func() response {
		result, err := n.kv.Range(key, prefix, rev)
		return response{kv: result, err: err}
	}})
	return out.kv, out.err
}

// On the first call establish a linearizable starting position. Subsequent
// windows only follow ordered local apply, with a caller-owned cursor.
func (n *Node) Watch(ctx context.Context, prefix string, from int64, first bool) (mvcc.Window, error) {
	out := n.call(ctx, &request{local: !first, read: func() response {
		w, err := n.kv.Watch(prefix, from)
		return response{watch: w, err: err}
	}})
	return out.watch, out.err
}

func (n *Node) Status(ctx context.Context) (Status, error) {
	out := n.call(ctx, &request{local: true, read: func() response {
		s := n.raft.BasicStatus()
		return response{status: Status{
			Raft: n.cfg.Raft,
			ID:   n.cfg.ID, Address: n.cfg.Peers[n.cfg.ID], Role: strings.TrimPrefix(s.RaftState.String(), "State"),
			Leader: s.Lead, Term: s.Term, Commit: s.Commit, Applied: n.applied, Snapshot: n.snapshot,
			Revision: n.kv.Revision, Compacted: n.kv.Compacted, Leases: len(n.kv.Leases),
		}}
	}})
	return out.status, out.err
}
