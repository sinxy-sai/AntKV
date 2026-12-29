package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/sinxy-sai/AntKV/internal/cluster"
	"github.com/sinxy-sai/AntKV/internal/server"
)

// The demo shares a supervisor, but each member has its own log, event loop,
// TCP listener and failure boundary. Commands are deliberately stdin-only.
func demo(ctx context.Context, args []string) (err error) {
	flags := flag.NewFlagSet("demo", flag.ContinueOnError)
	engine := flags.String("raft", cluster.AntKV, "Raft engine: antkv or etcd")
	dir := flags.String("dir", "antkv-demo", "root directory for three members")
	port := flags.Int("port", 7411, "first of three consecutive loopback ports")
	interval := flags.Uint64("snapshot-every", 64, "checkpoint interval in applied entries")
	if err = flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *port < 1 || *port > 65533 {
		return errors.New("expected -port 1..65533")
	}
	peers := make(map[uint64]string)
	for id := uint64(1); id <= 3; id++ {
		peers[id] = fmt.Sprintf("127.0.0.1:%d", *port+int(id)-1)
	}
	active := make(map[uint64]*server.Server)
	exited := make(chan *server.Server)
	ctx, cancel := context.WithCancel(ctx)
	defer func() {
		cancel()
		for _, s := range active {
			err = errors.Join(err, s.Close())
		}
	}()
	launch := func(id uint64) error {
		s, e := start(cluster.Config{ID: id, Raft: *engine, Cluster: "antkv-demo", Peers: peers, Dir: filepath.Join(*dir, fmt.Sprintf("node-%d", id)), SnapshotEvery: *interval})
		if e != nil {
			return e
		}
		active[id] = s
		go func() {
			<-s.Done()
			select {
			case exited <- s:
			case <-ctx.Done():
			}
		}()
		return nil
	}
	for id := uint64(1); id <= 3; id++ {
		if err = launch(id); err != nil {
			return err
		}
	}
	fmt.Println("Demo commands: stop ID | start ID | status | quit")
	lines := make(chan string)
	go func() {
		scanner := bufio.NewScanner(os.Stdin)
		for scanner.Scan() {
			select {
			case lines <- scanner.Text():
			case <-ctx.Done():
				return
			}
		}
	}()
	for {
		select {
		case <-ctx.Done():
			return nil
		case dead := <-exited:
			for id, s := range active {
				if s == dead {
					delete(active, id)
					return s.Close()
				}
			}
		case line := <-lines:
			fields := strings.Fields(line)
			if len(fields) == 0 {
				continue
			}
			switch fields[0] {
			case "quit":
				return nil
			case "status":
				if len(active) == 0 {
					fmt.Println("no running members")
				}
				for id := range active {
					if e := client(ctx, []string{"-addr", peers[id], "cluster"}); e != nil {
						fmt.Println(e)
					}
					break
				}
				continue
			}
			if len(fields) == 2 {
				id, _ := strconv.ParseUint(fields[1], 10, 64)
				if fields[0] == "stop" && active[id] != nil {
					if e := active[id].Close(); e != nil {
						return e
					}
					delete(active, id)
					fmt.Printf("stopped %d\n", id)
					continue
				}
				if fields[0] == "start" && peers[id] != "" && active[id] == nil {
					if e := launch(id); e != nil {
						fmt.Println(e)
					}
					continue
				}
			}
			fmt.Println("Check ID and state: stop ID | start ID | status | quit")
		}
	}
}
