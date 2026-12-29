package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"time"

	"github.com/sinxy-sai/AntKV/internal/mvcc"
)

func client(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("client", flag.ContinueOnError)
	addr := flags.String("addr", defaultAddr, "host:port")
	local := flags.Bool("local", false, "allow stale get/list")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() == 0 {
		return errors.New(usage)
	}
	verb, a := flags.Arg(0), flags.Args()[1:]
	method, path := "GET", verb
	q := url.Values{}
	var body io.Reader
	bad := errors.New("invalid command or arguments, see antkv help")
	number := func(v string) (int64, error) {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil || n < 0 {
			return 0, errors.New("expected a nonnegative integer")
		}
		return n, nil
	}
	encode := func(v any) { data, _ := json.Marshal(v); body = bytes.NewReader(data) }
	if *local {
		if verb != "get" && verb != "list" {
			return bad
		}
		q.Set("consistency", "local")
	}
	switch verb {
	case "status", "cluster":
		if len(a) != 0 {
			return bad
		}
	case "get", "list", "watch":
		if len(a) > 2 || (verb == "get" && len(a) == 0) {
			return bad
		}
		key := ""
		if len(a) > 0 {
			key = a[0]
		}
		if verb == "get" {
			q.Set("key", key)
		} else {
			q.Set("prefix", key)
		}
		if verb != "watch" {
			path = "kv"
		}
		if len(a) == 2 {
			if verb == "watch" {
				q.Set("from", a[1])
			} else {
				q.Set("revision", a[1])
			}
		}
	case "put":
		if len(a) != 2 && len(a) != 3 {
			return bad
		}
		method, path = "PUT", "kv"
		q.Set("key", a[0])
		data := map[string]string{"value": a[1]}
		if len(a) == 3 {
			data["lease"] = a[2]
		}
		encode(data)
	case "del":
		if len(a) != 1 {
			return bad
		}
		method, path = "DELETE", "kv"
		q.Set("key", a[0])
	case "cas":
		if len(a) != 3 {
			return bad
		}
		rev, err := number(a[1])
		if err != nil {
			return err
		}
		method, path = "POST", "txn"
		encode(mvcc.Txn{Compare: []mvcc.Compare{{Key: a[0], ModRevision: rev}}, Success: []mvcc.Op{{Type: "put", Key: a[0], Value: a[2]}}})
	case "txn":
		if len(a) != 0 {
			return bad
		}
		method = "POST"
		body = os.Stdin
	case "compact":
		if len(a) != 1 {
			return bad
		}
		rev, err := number(a[0])
		if err != nil {
			return err
		}
		method = "POST"
		encode(map[string]int64{"revision": rev})
	case "lease":
		if len(a) != 2 {
			return bad
		}
		method, path = "POST", "lease/"+a[0]
		switch a[0] {
		case "grant":
			ttl, err := number(a[1])
			if err != nil {
				return err
			}
			encode(map[string]int64{"ttl": ttl})
		case "keepalive", "revoke":
			encode(map[string]string{"id": a[1]})
		default:
			return bad
		}
	default:
		return bad
	}
	if verb != "watch" {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 6*time.Second)
		defer cancel()
	}
	req, err := http.NewRequestWithContext(ctx, method, "http://"+*addr+"/v1/"+path+"?"+q.Encode(), body)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("%s %s", resp.Status, msg)
	}
	_, err = io.Copy(os.Stdout, resp.Body)
	return err
}
