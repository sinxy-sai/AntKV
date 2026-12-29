package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"time"
	"unicode/utf8"

	"github.com/sinxy-sai/AntKV/internal/mvcc"
)

const requestTimeout = 4 * time.Second

type problem struct {
	Error string `json:"error"`
}

func respond(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func fail(w http.ResponseWriter, err error) {
	code := http.StatusServiceUnavailable
	switch {
	case errors.Is(err, mvcc.ErrCompacted):
		code = http.StatusGone
	case errors.Is(err, mvcc.ErrFuture):
		code = http.StatusBadRequest
	case errors.Is(err, context.DeadlineExceeded):
		code = http.StatusGatewayTimeout
	}
	respond(w, code, problem{err.Error()})
}

func decode(w http.ResponseWriter, r *http.Request, v any) error {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 128<<10))
	if err != nil {
		return err
	}
	body = bytes.TrimSpace(body)
	if !utf8.Valid(body) || len(body) == 0 || body[0] != '{' {
		return errors.New("expected a UTF-8 JSON object")
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return err
	}
	if dec.Decode(new(any)) != io.EOF {
		return errors.New("expected one JSON object")
	}
	return nil
}

func revision(raw string) (int64, error) {
	if raw == "" {
		return 0, nil
	}
	rev, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || rev < 0 {
		return 0, errors.New("expected a nonnegative revision")
	}
	return rev, nil
}

func (s *Server) get(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	key, prefix := q.Get("key"), q.Has("prefix")
	if prefix {
		key = q.Get("prefix")
	}
	rev, err := revision(q.Get("revision"))
	local := q.Get("consistency") == "local"
	if err != nil || (!prefix && key == "") || (prefix && q.Has("key")) || !utf8.ValidString(key) ||
		(!local && q.Get("consistency") != "" && q.Get("consistency") != "linearizable") {
		respond(w, 400, problem{"use key or prefix, a nonnegative revision and consistency=linearizable|local"})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
	defer cancel()
	out, err := s.node.Range(ctx, key, prefix, rev, local)
	if err != nil {
		fail(w, err)
		return
	}
	respond(w, 200, out)
}

func parseCommand(w http.ResponseWriter, r *http.Request) (mvcc.Command, error) {
	var c mvcc.Command
	var err error
	switch r.URL.Path {
	case "/v1/kv":
		op := mvcc.Op{Type: "delete", Key: r.URL.Query().Get("key")}
		if !utf8.ValidString(op.Key) || len(op.Key) > 8192 {
			return c, errors.New("invalid key")
		}
		if r.Method == http.MethodPut {
			var body struct {
				Value *string `json:"value"`
				Lease string  `json:"lease"`
			}
			err = decode(w, r, &body)
			if err != nil {
				return c, err
			}
			if body.Value == nil {
				return c, errors.New("put requires a string value")
			}
			op.Type, op.Value, op.Lease = "put", *body.Value, body.Lease
		}
		c.Type = "txn"
		c.Txn.Success = []mvcc.Op{op}
	case "/v1/txn":
		c.Type = "txn"
		err = decode(w, r, &c.Txn)
	case "/v1/compact":
		var body struct {
			Revision int64 `json:"revision"`
		}
		err = decode(w, r, &body)
		c.Type, c.Revision = "compact", body.Revision
		if body.Revision <= 0 {
			return c, errors.New("compact requires a positive revision")
		}
	case "/v1/lease/grant":
		var body struct {
			TTL int64 `json:"ttl"`
		}
		err = decode(w, r, &body)
		c.Type, c.TTL = "grant", body.TTL
	case "/v1/lease/keepalive", "/v1/lease/revoke":
		var body struct {
			ID string `json:"id"`
		}
		err = decode(w, r, &body)
		c.Type, c.LeaseID = r.URL.Path[len("/v1/lease/"):], body.ID
	}
	if err == nil && c.Type == "txn" {
		err = c.Txn.Validate()
	}
	return c, err
}

func (s *Server) write(w http.ResponseWriter, r *http.Request) {
	if origin := r.Header.Get("Origin"); origin != "" && origin != "http://"+r.Host {
		respond(w, 403, problem{"cross-origin write denied"})
		return
	}
	cmd, err := parseCommand(w, r)
	if err != nil {
		respond(w, 400, problem{err.Error()})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
	defer cancel()
	out, err := s.node.Write(ctx, cmd)
	if err != nil {
		fail(w, err)
		return
	}
	if out.Error != "" {
		respond(w, 400, out)
		return
	}
	respond(w, 200, out)
}

func (s *Server) watch(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	from, err := revision(q.Get("from"))
	if err != nil {
		respond(w, 400, problem{err.Error()})
		return
	}
	w.Header().Set("Content-Type", "application/x-ndjson")
	w.Header().Set("Cache-Control", "no-store")
	controller := http.NewResponseController(w)
	enc := json.NewEncoder(w)
	send := func(v any) bool {
		_ = controller.SetWriteDeadline(time.Now().Add(10 * time.Second))
		defer controller.SetWriteDeadline(time.Time{})
		return enc.Encode(v) == nil && controller.Flush() == nil
	}
	for first := true; ; first = false {
		ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
		window, err := s.node.Watch(ctx, q.Get("prefix"), from, first)
		cancel()
		if err != nil {
			if first {
				fail(w, err)
			} else {
				send(problem{err.Error()})
			}
			return
		}
		if first {
			if from == 0 {
				from = window.Next
			}
			if !send(map[string]int64{"next_revision": from}) {
				return
			}
		}
		for _, batch := range window.Batches {
			if !send(batch) {
				return
			}
		}
		from = window.Next
		if window.Changed != nil {
			select {
			case <-r.Context().Done():
				return
			case <-s.Done():
				return
			case <-window.Changed:
			}
		}
	}
}
