# Operations

How to run a Keel cluster, talk to it, watch it and change its membership.
Everything here uses the binaries built by `make build` into `bin/`.

## Starting a cluster

Every node needs:

- its ID;
- the peer address of every node that is or may become a member;
- an address for clients;
- optionally, an address for its HTTP status endpoint.

A three-node cluster on one machine:

```sh
PEERS=1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003
for i in 1 2 3; do
  bin/keeld -id $i -peers $PEERS -system keel \
    -client-addr 127.0.0.1:800$i -http-addr 127.0.0.1:900$i \
    -dir data/node$i &
done
```

The first leader is elected within about a second. Stop a node with
`SIGINT` or `SIGTERM`; it closes its log cleanly. A node restarted with the
same `-dir` recovers its log, hard state and latest snapshot and rejoins.

### `keeld` flags

| Flag | Default | Meaning |
|---|---|---|
| `-id` | required | This node's ID (a positive integer) |
| `-peers` | required | `id=host:port,...` for every node, this one included |
| `-voters` | all of `-peers` | Founding voters. A node outside this list starts empty and waits to be added. |
| `-client-addr` | required | TCP address for clients |
| `-http-addr` | none | Address for `/status` and `/members` |
| `-dir` | `data/node<id>` | Write-ahead log and snapshots |
| `-system` | `baseline` | Server configuration: `baseline`, `keel`, `K2+K4`, `keel-K3`, ... (see [design.md](design.md#selecting-a-configuration)) |
| `-tick` | 10ms | Raft tick |
| `-election-ticks` | 50 | Election timeout in ticks, randomized up to twice this |
| `-heartbeat-ticks` | 5 | Heartbeat interval in ticks |
| `-snapshot-every` | 20000 | Entries applied between snapshots |
| `-exec-cost` | 0 | Synthetic CPU time per applied command, for experiments |
| `-nosync` | off | Skip fsync. Unsafe; for experiments only. |
| `-log-status` | 0 | Log a status line at this interval |

PreVote and CheckQuorum are always on.

## Using the cluster

`keelctl` takes the client addresses from `-servers` or `KEEL_SERVERS`, and
the HTTP addresses from `-http` or `KEEL_HTTP`:

```sh
export KEEL_SERVERS=1=127.0.0.1:8001,2=127.0.0.1:8002,3=127.0.0.1:8003
export KEEL_HTTP=1=127.0.0.1:9001,2=127.0.0.1:9002,3=127.0.0.1:9003

bin/keelctl put color blue
bin/keelctl append color ,green
bin/keelctl get color                 # blue,green
bin/keelctl cas color blue,green red  # swap only if the value matches
bin/keelctl del color
```

Writes are exactly-once: the client library numbers each command in its
session and retries with the same number, and the server answers a retry
from its session table. Reads are linearizable through ReadIndex.

From Go, use package `client`:

```go
c, err := client.New(client.Config{
	Servers: map[raft.NodeID]string{1: "127.0.0.1:8001", 2: "127.0.0.1:8002", 3: "127.0.0.1:8003"},
	Policy:  client.Pushback(), // honor Keel's retry hints
})
if err != nil {
	return err
}
defer c.Close()
err = c.Put(ctx, "color", []byte("blue"))
```

## Watching a node

`GET /status` returns a JSON snapshot that is refreshed on every tick:

| Field | Meaning |
|---|---|
| `state`, `term`, `leader` | Raft role, current term and known leader |
| `commit`, `applied`, `last_index` | Log positions |
| `voters` | Current configuration |
| `client_queue`, `peer_queue` | Inbox occupancy |
| `client_drops`, `peer_drops` | Events lost to a full inbox |
| `admission_limit`, `inflight` | Keel's in-flight limit and current proposals (K4) |
| `work` | Cumulative counters: requests, proposals, applies, drops (K2), rejections (K4), coalesced retries and cache hits (K3), duplicates applied, redirects |
| `transport` | Peer messages sent, received, and dropped because a peer's send queue was full |
| `cpu_ms`, `pid`, `uptime_ms` | Process CPU time, process ID, uptime |

`keelctl status` prints the essentials for every node as a table.

## Changing membership

Membership changes add or remove one voter at a time. Every node needs the
peer address of every node that may become a member, so plan spare nodes
up front: list them in `-peers` everywhere and leave them out of
`-voters`. A node outside the voter list starts empty and waits to be
added:

```sh
PEERS=1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003,4=127.0.0.1:7004
for i in 1 2 3 4; do
  bin/keeld -id $i -peers $PEERS -voters 1,2,3 \
    -client-addr 127.0.0.1:800$i -http-addr 127.0.0.1:900$i -dir data/node$i &
done
bin/keelctl members add 4
bin/keelctl members remove 2
```

`keelctl` sends the change to each node in turn until the leader accepts
it. A node that falls far behind is caught up with a snapshot.

## Generating load

`keel-load` offers an open-loop Poisson load and records a timeline. It
merges client-side measurements with each node's `/status`:

```sh
bin/keel-load -rate 2000 -duration 30s -policy pushback -out run.csv
bin/keel-load -rate 2000 -duration 40s -trigger pause:10s:0.4s -out pause.csv
```

`-trigger pause:AT:FOR` stops the leader's process with `SIGSTOP` at `AT`
and resumes it with `SIGCONT` after `FOR`. This requires the nodes to run
on the same machine as `keel-load`. `-trigger spike:AT:FOR:F` multiplies
the offered load by F for `FOR`. The CSV columns are those of the
simulator (see [simulator.md](simulator.md#metrics)) with three
differences: `leader_cpu` is the leader process's measured CPU use in place
of `leader_util`, `timeouts` counts attempts that got no response, and
there is no `late` column, because a server cannot tell when a client has
given up.
