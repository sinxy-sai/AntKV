package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/sinxy-sai/AntKV/internal/mvcc"
)

func TestClientRequests(t *testing.T) {
	for _, tc := range []struct {
		args         []string
		method, path string
	}{
		{[]string{"put", "k +/", "v", "lease-id"}, "PUT", "/v1/kv?key=k+%2B%2F"},
		{[]string{"-local", "get", "k", "4"}, "GET", "/v1/kv?consistency=local&key=k&revision=4"},
		{[]string{"list", "/a"}, "GET", "/v1/kv?prefix=%2Fa"},
		{[]string{"watch", "/a", "5"}, "GET", "/v1/watch?from=5&prefix=%2Fa"},
		{[]string{"del", "k"}, "DELETE", "/v1/kv?key=k"},
		{[]string{"cas", "k", "2", "v"}, "POST", "/v1/txn"},
		{[]string{"compact", "1"}, "POST", "/v1/compact"},
		{[]string{"lease", "keepalive", "id"}, "POST", "/v1/lease/keepalive"},
	} {
		t.Run(strings.Join(tc.args, " "), func(t *testing.T) {
			mock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != tc.method || strings.TrimSuffix(r.RequestURI, "?") != tc.path {
					t.Errorf("%s %s", r.Method, r.RequestURI)
				}
				if tc.args[0] == "cas" {
					var txn mvcc.Txn
					if json.NewDecoder(r.Body).Decode(&txn) != nil || len(txn.Compare) != 1 || txn.Compare[0].ModRevision != 2 || txn.Success[0].Value != "v" {
						t.Errorf("wrong CAS: %+v", txn)
					}
				}
				w.WriteHeader(200)
			}))
			defer mock.Close()
			args := append([]string{"-addr", strings.TrimPrefix(mock.URL, "http://")}, tc.args...)
			if err := run(context.Background(), args); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestPeerList(t *testing.T) {
	for _, s := range []string{"0=a", "1=a,1=b", "bad", "1=", "=a"} {
		if _, err := parsePeers(s); err == nil {
			t.Fatalf("accepted %q", s)
		}
	}
	if peers, err := parsePeers("1=a:1,3=b:2"); err != nil || len(peers) != 2 || peers[3] != "b:2" {
		t.Fatal(peers, err)
	}
}
