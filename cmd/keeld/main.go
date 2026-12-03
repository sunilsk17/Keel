// Command keeld runs one replica of a Keel cluster.
//
// A three-node cluster on one machine:
//
//	keeld -id 1 -peers 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003 -client-addr 127.0.0.1:8001 -http-addr 127.0.0.1:9001
//	keeld -id 2 -peers ... -client-addr 127.0.0.1:8002 -http-addr 127.0.0.1:9002
//	keeld -id 3 -peers ... -client-addr 127.0.0.1:8003 -http-addr 127.0.0.1:9003
//
// Every node of a cluster must be given the same -peers list. A node listed
// in -peers but not in -voters starts empty and serves only once it has
// been added with "keelctl members add".
package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/sunilsk17/Keel/internal/addrbook"
	"github.com/sunilsk17/Keel/raft"
	"github.com/sunilsk17/Keel/server"
	"github.com/sunilsk17/Keel/system"
)

func main() {
	log.SetFlags(log.LstdFlags | log.Lmicroseconds)
	log.SetPrefix("keeld: ")
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	id := flag.Uint64("id", 0, "this node's ID (required)")
	peers := flag.String("peers", "", "peer addresses of all nodes, as id=host:port,... (required)")
	voters := flag.String("voters", "", "founding voters, as a comma-separated ID list (default: every node in -peers)")
	clientAddr := flag.String("client-addr", "", "address to serve clients on (required)")
	httpAddr := flag.String("http-addr", "", "address to serve /status and /members on (optional)")
	dir := flag.String("dir", "", "data directory (default: data/node<id>)")
	sys := flag.String("system", "baseline", "server configuration: baseline, keel, K1+K4, keel-K3, ...")
	execCost := flag.Duration("exec-cost", 0, "synthetic CPU time spent executing each command")
	tick := flag.Duration("tick", 10*time.Millisecond, "Raft tick interval")
	election := flag.Int("election-ticks", 50, "election timeout in ticks")
	heartbeat := flag.Int("heartbeat-ticks", 5, "heartbeat interval in ticks")
	snapEvery := flag.Uint64("snapshot-every", 20000, "entries applied between snapshots")
	noSync := flag.Bool("nosync", false, "do not fsync the log (unsafe; for experiments without a disk model)")
	statusEvery := flag.Duration("log-status", 0, "log a status line at this interval (0: never)")
	flag.Parse()

	if *id == 0 || *peers == "" || *clientAddr == "" {
		flag.Usage()
		return fmt.Errorf("-id, -peers and -client-addr are required")
	}
	book, err := addrbook.Parse(*peers)
	if err != nil {
		return err
	}
	spec, err := system.Parse(*sys)
	if err != nil {
		return err
	}
	cfg := server.DefaultConfig(raft.NodeID(*id))
	cfg.Peers = book
	if *voters != "" {
		if cfg.Voters, err = addrbook.IDs(*voters); err != nil {
			return err
		}
	}
	cfg.Dir = *dir
	if cfg.Dir == "" {
		cfg.Dir = fmt.Sprintf("data/node%d", *id)
	}
	cfg.ClientAddr = *clientAddr
	cfg.HTTPAddr = *httpAddr
	cfg.Tick = *tick
	cfg.ExecCost = *execCost
	cfg.NoSync = *noSync
	cfg.Discipline = spec.Discipline
	cfg.Replica.Keel = spec.Keel
	cfg.Replica.ElectionTicks = *election
	cfg.Replica.HeartbeatTicks = *heartbeat
	cfg.Replica.SnapshotEvery = *snapEvery

	s, err := server.Start(cfg)
	if err != nil {
		return err
	}
	log.Printf("node %d (%s) serving clients on %s, peers on %s, data in %s",
		*id, spec.Name, s.ClientAddr(), s.PeerAddr(), cfg.Dir)

	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)
	var ticks <-chan time.Time
	if *statusEvery > 0 {
		t := time.NewTicker(*statusEvery)
		defer t.Stop()
		ticks = t.C
	}
	for {
		select {
		case sig := <-sigs:
			log.Printf("%v: stopping", sig)
			return s.Stop()
		case <-s.Done():
			if err := s.Stop(); err != nil {
				return err
			}
			return fmt.Errorf("event loop stopped")
		case <-ticks:
			st := s.Status()
			log.Printf("%s term=%d leader=%d commit=%d applied=%d queue=%d/%d drops=%d/%d limit=%d inflight=%d",
				st.State, st.Term, st.Leader, st.Commit, st.Applied, st.ClientQueue, st.PeerQueue,
				st.ClientDrops, st.PeerDrops, st.Limit, st.Inflight)
		}
	}
}
