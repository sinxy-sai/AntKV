package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"

	"github.com/sinxy-sai/AntKV/internal/cluster"
	"github.com/sinxy-sai/AntKV/internal/server"
)

const defaultAddr = "127.0.0.1:7411"

const usage = `AntKV · a small Raft learning lab
  antkv demo  [-raft antkv|etcd] [-dir antkv-demo] [-port 7411] [-snapshot-every 64]
  antkv serve [-raft antkv|etcd] [-id 1] [-peers 1=127.0.0.1:7411] [-dir antkv-data] [-cluster antkv] [-snapshot-every 256]
  antkv [-addr HOST:PORT] [-local] COMMAND [ARGS...]

  status | cluster                   inspect a member or poll every peer
  put KEY VALUE [LEASE_ID]           create or update a key
  get KEY [REV] | list [PREFIX [REV]]
  del KEY | cas KEY MOD_REV VALUE    use mod_revision=0 to create only
  txn                                read a JSON transaction from stdin
  watch [PREFIX [FROM_REV]]          stream NDJSON, inclusive start
  compact REV                        discard history through REV
  lease grant TTL | lease keepalive ID | lease revoke ID

Default address is 127.0.0.1:7411. -local allows stale get/list reads.
Default Raft is antkv. Use -raft etcd for pre-existing directories from v1.
Open the address in a browser for the Chinese learning dashboard.`

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, os.Args[1:]); err != nil && !errors.Is(err, flag.ErrHelp) && ctx.Err() == nil {
		fmt.Fprintln(os.Stderr, "antkv:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	if len(args) == 0 {
		fmt.Println(usage)
		return nil
	}
	switch args[0] {
	case "help", "-h", "--help":
		fmt.Println(usage)
		return nil
	case "serve":
		return serve(ctx, args[1:])
	case "demo":
		return demo(ctx, args[1:])
	default:
		return client(ctx, args)
	}
}

func parsePeers(raw string) (map[uint64]string, error) {
	peers := make(map[uint64]string)
	for _, part := range strings.Split(raw, ",") {
		k, v, ok := strings.Cut(part, "=")
		id, err := strconv.ParseUint(k, 10, 64)
		if err != nil || !ok || id == 0 || v == "" || peers[id] != "" {
			return nil, fmt.Errorf("invalid peer %q", part)
		}
		peers[id] = v
	}
	return peers, nil
}

func start(c cluster.Config) (*server.Server, error) {
	addr := c.Peers[c.ID]
	if addr == "" {
		return nil, fmt.Errorf("id %d missing from -peers", c.ID)
	}
	l, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	s, err := server.Start(c, l)
	if err != nil {
		return nil, err
	}
	fmt.Printf("member %d  http://%s  raft=%s  data=%s\n", c.ID, addr, c.Raft, c.Dir)
	return s, nil
}

func serve(ctx context.Context, args []string) error {
	var c cluster.Config
	flags := flag.NewFlagSet("serve", flag.ContinueOnError)
	flags.StringVar(&c.Raft, "raft", cluster.AntKV, "Raft engine: antkv or etcd")
	flags.Uint64Var(&c.ID, "id", 1, "local member ID")
	peers := flags.String("peers", "1="+defaultAddr, "comma-separated id=host:port pairs including self")
	flags.StringVar(&c.Dir, "dir", "antkv-data", "member data directory")
	flags.StringVar(&c.Cluster, "cluster", "antkv", "fixed group name shared by all peers")
	flags.Uint64Var(&c.SnapshotEvery, "snapshot-every", 256, "checkpoint interval in applied entries")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("unexpected argument to serve")
	}
	var err error
	c.Peers, err = parsePeers(*peers)
	if err != nil {
		return err
	}
	s, err := start(c)
	if err != nil {
		return err
	}
	select {
	case <-ctx.Done():
	case <-s.Done():
	}
	return s.Close()
}
