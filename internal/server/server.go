// Package server exposes a small JSON API alongside the binary Raft transport.
package server

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/sinxy-sai/AntKV/internal/cluster"
)

type Server struct {
	node     *cluster.Node
	peers    map[uint64]string
	httpDone chan struct{}
	serveErr error
}

// Start takes ownership of l, including on error.
func Start(cfg cluster.Config, l net.Listener) (*Server, error) {
	n, err := cluster.Start(cfg)
	if err != nil {
		l.Close()
		return nil, err
	}
	s := &Server{node: n, peers: cfg.Peers, httpDone: make(chan struct{})}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /raft", n.PeerHTTP)
	mux.HandleFunc("GET /v1/status", s.status)
	mux.HandleFunc("GET /v1/cluster", s.members)
	mux.HandleFunc("GET /v1/kv", s.get)
	mux.HandleFunc("GET /v1/watch", s.watch)
	for _, path := range []string{"PUT /v1/kv", "DELETE /v1/kv", "POST /v1/txn", "POST /v1/compact",
		"POST /v1/lease/grant", "POST /v1/lease/keepalive", "POST /v1/lease/revoke"} {
		mux.HandleFunc(path, s.write)
	}
	dashboard(mux)
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 10 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 16 << 10}
	go func() {
		defer close(s.httpDone)
		if err := srv.Serve(l); err != nil && !errors.Is(err, http.ErrServerClosed) {
			s.serveErr = err
			n.Close()
		}
	}()
	go func() { <-n.Done(); srv.Close() }()
	return s, nil
}

func (s *Server) Done() <-chan struct{} { return s.node.Done() }

func (s *Server) Close() error {
	err := s.node.Close()
	<-s.httpDone
	return errors.Join(err, s.serveErr)
}

func (s *Server) status(w http.ResponseWriter, r *http.Request) {
	st, err := s.node.Status(r.Context())
	if err != nil {
		fail(w, err)
		return
	}
	respond(w, 200, st)
}

// members collects independent observations, never a consensus read. Only
// statically configured addresses can be queried.
func (s *Server) members(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 750*time.Millisecond)
	defer cancel()
	var ids []uint64
	for id := range s.peers {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	states := make([]cluster.Status, len(ids))
	var wg sync.WaitGroup
	client := http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	for i, id := range ids {
		addr := s.peers[id]
		states[i] = cluster.Status{ID: id, Address: addr, Role: "Unreachable"}
		wg.Add(1)
		go func() {
			defer wg.Done()
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/v1/status", nil)
			if err != nil {
				return
			}
			resp, err := client.Do(req)
			if err != nil {
				return
			}
			defer resp.Body.Close()
			var st cluster.Status
			if resp.StatusCode == 200 && json.NewDecoder(resp.Body).Decode(&st) == nil && st.ID == id {
				states[i] = st
			}
		}()
	}
	wg.Wait()
	respond(w, 200, states)
}
