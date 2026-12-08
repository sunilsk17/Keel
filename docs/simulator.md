# Simulator

`sim/` is a discrete-event simulator that runs real `replica.Replica`
objects on a virtual clock. Only the clock, the network and the disk are
simulated. Raft, the state machine, request tracking and Keel are the same
code the TCP server runs.

The simulator has two uses. Performance scenarios measure how a cluster
behaves under load and triggers (`keel-sim run` and `keel-sim map`).
Correctness campaigns inject faults and check every safety property
(`keel-sim check` and `go test ./sim`).

## Determinism

A run is a pure function of its configuration and seed. Every source of
randomness is drawn from seeded generators:

- election timeouts and retry-hint jitter in the replicas;
- arrivals, keys and backoff jitter in the workload;
- latency jitter and faults in the network.

Events at the same instant run in the order they were scheduled, and no
decision depends on Go's map iteration order. Two runs of the same scenario
produce identical results; `TestDeterminism` and `TestCampaignDeterminism`
check this. A failing campaign seed therefore replays exactly, with a full
trace.

## Node model

Each node is a single-threaded event loop with a bounded inbox (4096
events), as in [design.md](design.md#the-event-loop). An iteration takes
CPU time determined by the work it did. The replica counts every unit of
work (`replica.Work`), and the cost model (`sim/cost.go`) charges a service
time per unit:

| Work | Cost |
|---|---|
| Loop iteration | 5 µs |
| Tick | 2 µs |
| Peer message received / per entry carried | 12 µs / 3 µs |
| Client request received | 35 µs |
| Proposal | 4 µs |
| Peer message sent / per entry carried | 12 µs / 2 µs |
| Client response sent | 12 µs |
| Command applied | 100 µs |
| Read served | 15 µs |
| Snapshot taken or installed | 2 ms |
| fsync | 500 µs + 2 µs per KiB |

The loop is blocked during the fsync, which covers every entry persisted in
that iteration (group commit). With these costs a three-node cluster
saturates at about 5,000 writes per second, limited by the leader's CPU.
The 100 µs apply cost stands for executing a command. The real server can
add the same cost with `keeld -exec-cost 100us`. With it, the real cluster
reaches about 6,000 writes per second on a 4-core VM. Its per-request
overheads are lower than the model's, so experiments compare the two at
the same fraction of capacity.

A paused node completes nothing until it resumes. A crash discards the
outputs of any iteration still in progress, together with all volatile
state. The node restarts from what its storage holds. Slowdowns multiply
a node's CPU costs or its fsync latency.

The network delivers messages between each pair of nodes in FIFO order
after a latency of 100 µs ± 20 µs. Faults can cut links, add jitter,
and drop, duplicate or reorder messages.

## Workload

`Workload` is an open-loop client population. Operations arrive as a
Poisson process at the offered rate, regardless of how the service is
doing. They are spread over 64 sessions and 1000 keys, and by default
every operation writes a 128-byte value. Each operation is retried
according to a `client.RetryPolicy` until it succeeds or the policy gives
up. Clients pick servers with `client.Targets`, the same code the real
client uses. A response to an attempt that has already timed out is
ignored, as it would be by a real RPC client.

## Triggers

A trigger starts at a given time, targets the node leading at that moment
and is reverted after its duration. On the command line a trigger is
written `kind:AT:FOR[:FACTOR]`, for example `pause:5s:0.5s` or
`slowdisk:5s:2s:20`.

| Kind | Effect | Default factor |
|---|---|---|
| `pause` | Freezes the leader, like `SIGSTOP` or a stop-the-world collection | |
| `slowdisk` | Multiplies the leader's fsync latency by the factor | 20 |
| `slowcpu` | Multiplies the leader's CPU costs by the factor | 3 |
| `spike` | Multiplies the offered load by the factor | 2 |
| `crash` | Crashes the leader and restarts it when the trigger ends | |
| `isolate` | Cuts the leader off from its peers; clients can still reach it | |

## Metrics

A run records a timeline in buckets of 100 ms. These are the main columns
of `keel-sim run` output:

| Column | Meaning |
|---|---|
| `offered` | Operations arriving, per second |
| `attempts`, `retries` | Requests sent, and those that were retries |
| `goodput` | Operations that succeeded before the client gave up |
| `gaveup` | Operations abandoned by their client |
| `p50_ms`, `p99_ms` | Latency of successful operations, first attempt to success |
| `commits` | Command entries applied by the leader |
| `duplicates` | Commits of a command that had already been applied |
| `late` | First commits of a command whose client had already given up |
| `leader_util` | Fraction of the bucket the leader's loop was busy |
| `client_queue`, `peer_queue` | Leader inbox occupancy |
| `dropped`, `rejected`, `coalesced`, `cache_hits` | Keel decisions (K2, K4, K3) |
| `client_drops`, `peer_drops` | Events lost to a full inbox |

`keel-sim map` reduces each run to one row. Its main column is
`ratio_after`: goodput divided by offered load over the last 5 s of the
run, which starts 15 s after the trigger ends. A ratio near zero is a
metastable failure. `recovery_s` is the time from the end of the trigger
after which every one-second window kept goodput at 90% of offered load or
more, or -1 if goodput did not hold there for the last 3 s. `recovered` is true when that time leaves at least 3 s before the end
of the run and `ratio_after` is at least 0.9.

## Correctness tooling

### Oracles

With `Options.Check` set, a cluster checks as it runs:

- **Election safety:** at most one leader per term.
- **State machine safety:** no two nodes apply different entries at the
  same index, and a snapshot agrees with what was applied at its index.
- **Leader completeness:** a new leader holds every entry any node has
  applied.
- **Log matching:** checked every 100 ms between every pair of running
  nodes.

A campaign run also records every client operation. It then checks the
history with `lincheck`, one partition per key. When the faults stop, it
also checks that the final members converge to identical state machines
and that clients make progress.

### Campaigns

`sim.Check` runs one randomized campaign. The seed draws:

- the protocol parameters: heartbeat and election ticks, PreVote and
  CheckQuorum, batch sizes and the apply limit;
- the number of clients and keys.

The run then injects a fault every 150 ms on average for 6 s, repairs
everything, and allows 8 s for convergence.

Faults:

- crashes and restarts;
- pauses;
- partitions;
- isolating the leader, with or without its clients;
- network jitter, loss, duplication and reordering;
- slow disks and slow CPUs;
- adding and removing voters.

Half of the crashes and pauses target the leader. Event-triggered faults
crash a node at specific points:

- within 20 ms of winning an election;
- as a new leader applies its first commit;
- at a random delay after the current leader's next commit.

These reach schedules that timed faults almost never hit.

```sh
bin/keel-sim check -systems baseline,keel -seeds 1000   # about 3 min on 4 cores
go test ./sim -run TestCampaign -seeds 200
```

A failing run prints its seed, parameters, violations and the trace of
faults, so it can be replayed and debugged.

### Directed scenarios

`sim/directed_test.go` scripts three schedules that random faults are
unlikely to produce:

- **Figure 8** of the Raft paper: an entry from an earlier term reaches a
  majority without an entry of the current term, and a later leader would
  overwrite it.
- **Deposed-leader read:** a leader is cut off from its peers but not its
  clients, a new value is committed elsewhere, and the old leader is asked
  to read it.
- **Read during an apply backlog:** a new leader takes office with a long
  run of committed but unapplied entries and is asked to read keys those
  entries write.

### Seeded bugs

`internal/bugs` holds switches for seven deliberate bugs, which only builds
with the `simbugs` tag can turn on. `TestOraclesCatchSeededBugs` turns
them on one at a time. For each bug it runs campaign seeds until an oracle fires (at most
300), and then runs the directed scenarios:

```sh
go test -tags simbugs ./sim -run TestOracles -v
```

`experiments/results/oracles.csv` shows which oracle caught each bug and
at which seed.
