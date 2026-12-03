// Command keelctl talks to a Keel cluster.
//
//	keelctl -servers 1=127.0.0.1:8001,2=127.0.0.1:8002,3=127.0.0.1:8003 put greeting hello
//	keelctl -servers ... get greeting
//	keelctl -http 1=127.0.0.1:9001,2=127.0.0.1:9002,3=127.0.0.1:9003 status
//	keelctl -http ... members add 4
//
// The address lists can also be given in the KEEL_SERVERS and KEEL_HTTP
// environment variables.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/sunilsk17/Keel/client"
	"github.com/sunilsk17/Keel/internal/addrbook"
	"github.com/sunilsk17/Keel/raft"
	"github.com/sunilsk17/Keel/server"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "keelctl:", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, `usage: keelctl [flags] <command> [args]

commands:
  get KEY
  put KEY VALUE
  append KEY VALUE
  del KEY
  cas KEY EXPECTED VALUE
  status
  members add|remove ID

flags:`)
	flag.PrintDefaults()
}

func run() error {
	servers := flag.String("servers", os.Getenv("KEEL_SERVERS"), "client addresses, as id=host:port,...")
	httpAddrs := flag.String("http", os.Getenv("KEEL_HTTP"), "HTTP addresses, as id=host:port,...")
	timeout := flag.Duration("timeout", 5*time.Second, "give up after this long")
	flag.Usage = usage
	flag.Parse()
	args := flag.Args()
	if len(args) == 0 {
		usage()
		os.Exit(2)
	}
	switch args[0] {
	case "status":
		return status(*httpAddrs)
	case "members":
		if len(args) != 3 || (args[1] != "add" && args[1] != "remove") {
			return errors.New("usage: members add|remove ID")
		}
		return members(*httpAddrs, args[1], args[2])
	}

	book, err := addrbook.Parse(*servers)
	if err != nil {
		return fmt.Errorf("-servers: %w", err)
	}
	policy := client.Backoff()
	policy.Deadline = *timeout
	c, err := client.New(client.Config{Servers: book, Policy: policy})
	if err != nil {
		return err
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	want := map[string]int{"get": 2, "put": 3, "append": 3, "del": 2, "cas": 4}
	n, ok := want[args[0]]
	if !ok {
		usage()
		os.Exit(2)
	}
	if len(args) != n {
		return fmt.Errorf("%s takes %d argument(s)", args[0], n-1)
	}
	switch args[0] {
	case "get":
		v, found, err := c.Get(ctx, args[1])
		if err != nil {
			return err
		}
		if !found {
			return errors.New("not found")
		}
		fmt.Println(string(v))
	case "put":
		return c.Put(ctx, args[1], []byte(args[2]))
	case "append":
		return c.Append(ctx, args[1], []byte(args[2]))
	case "del":
		existed, err := c.Delete(ctx, args[1])
		if err != nil {
			return err
		}
		if !existed {
			return errors.New("not found")
		}
	case "cas":
		swapped, cur, found, err := c.CAS(ctx, args[1], []byte(args[2]), []byte(args[3]))
		switch {
		case err != nil:
			return err
		case !found:
			return errors.New("not found")
		case !swapped:
			return fmt.Errorf("mismatch: current value is %q", cur)
		}
	}
	return nil
}

var httpClient = &http.Client{Timeout: 2 * time.Second}

func status(addrs string) error {
	book, err := addrbook.Parse(addrs)
	if err != nil {
		return fmt.Errorf("-http: %w", err)
	}
	tw := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', tabwriter.AlignRight)
	fmt.Fprintln(tw, "node\tstate\tterm\tleader\tcommit\tapplied\tvoters\tqueue\tdrops\tlimit\tinflight\t")
	for _, id := range addrbook.Sorted(book) {
		var st server.Status
		resp, err := httpClient.Get("http://" + book[id] + "/status")
		if err == nil {
			err = json.NewDecoder(resp.Body).Decode(&st)
			resp.Body.Close()
		}
		if err != nil {
			fmt.Fprintf(tw, "%d\tunreachable\t\t\t\t\t\t\t\t\t\t\n", id)
			continue
		}
		fmt.Fprintf(tw, "%d\t%s\t%d\t%d\t%d\t%d\t%s\t%d/%d\t%d/%d\t%d\t%d\t\n",
			id, st.State, st.Term, st.Leader, st.Commit, st.Applied, joinIDs(st.Voters),
			st.ClientQueue, st.PeerQueue, st.ClientDrops, st.PeerDrops, st.Limit, st.Inflight)
	}
	return tw.Flush()
}

func joinIDs(ids []raft.NodeID) string {
	var b strings.Builder
	for i, id := range ids {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprint(&b, id)
	}
	return b.String()
}

// members sends a membership change to whichever node accepts it: the
// leader. Followers answer 409 Conflict.
func members(addrs, op, id string) error {
	book, err := addrbook.Parse(addrs)
	if err != nil {
		return fmt.Errorf("-http: %w", err)
	}
	var last string
	for _, n := range addrbook.Sorted(book) {
		resp, err := httpClient.Post("http://"+book[n]+"/members?"+op+"="+id, "", nil)
		if err != nil {
			last = err.Error()
			continue
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode == http.StatusOK {
			fmt.Printf("node %d: %s", n, body)
			return nil
		}
		last = strings.TrimSpace(string(body))
	}
	return fmt.Errorf("no node accepted the change: %s", last)
}
