# Keel

Overload control for Raft that keeps a cluster out of metastable failures.

A metastable failure is an outage that outlasts its cause. A pause or a
load burst builds a backlog, requests time out, clients retry, and the
retries keep the system overloaded after the original problem is gone
([Bronson et al., HotOS '21](https://dl.acm.org/doi/10.1145/3458336.3465286);
[Huang et al., OSDI '22](https://www.usenix.org/conference/osdi22/presentation/huang-lexiang)).

Raft is especially exposed to this because a leader can't drop a request
once it is in the log. Every replica has to persist, replicate and apply
it, even if the client has already given up, and even if it is a retry of
a command that is already committed. Client sessions keep retries correct,
but each duplicate still costs as much as the original.

This repo contains:

- a Raft key-value store in Go, using only the standard library;
- a deterministic simulator that runs the same replica code;
- Keel, five overload-control mechanisms that act before a request enters
  the log;
- the experiments, their results and plots.

## The problem

In a three-node cluster at 40% of capacity, a 0.5 s leader pause is too
short to trigger an election. Followers keep sending clients to the
stalled leader, so every retry piles up in its queue. When the leader
resumes it never catches up: it stays 93% busy committing duplicates and
requests whose clients have left, and goodput stays at zero.

![Timeline of a 0.5 s leader pause](docs/figures/timeline-shortpause.png)

A pause long enough to cause a failover does less damage at the same
load, because the new leader starts with an empty queue. Without Keel the
cluster is most fragile just below the election timeout, where it gets
stuck at 30% of capacity. With Keel it recovers at every load below 90%:

![Leader pauses across loads and durations](docs/figures/map-pause.png)

The same happens on a real three-process cluster with write-ahead logs on
disk. Stopping the leader with `SIGSTOP` for 0.4 s at 40% of capacity
leaves the baseline at zero goodput for the rest of every run, while Keel
recovers every time:

![Leader pauses on a real cluster](docs/figures/real-pause.png)

## Keel

Every Keel decision happens before a request is proposed, so none of them
can change what Raft commits.

| | Mechanism | What it does |
|---|---|---|
| K1 | Priority inbox | Serves peer messages before client requests. |
| K2 | Deadline drop | Drops a request whose client-supplied time budget ran out while it was queued. |
| K3 | Retry coalescing | Answers a retry from the session table, or attaches it to the entry already in flight. |
| K4 | Admission control | Rejects requests that queued longer than 20 ms, and bounds proposals in flight with an AIMD limit on commit latency. |
| K5 | Retry hints | Rejections carry a retry-after hint that grows under sustained overload; clients honor it, or give up at once if it exceeds their deadline. |

In the simulator, Keel:

- costs nothing below capacity;
- recovers from leader pauses, slow disks and load spikes that leave the
  baseline at zero goodput, at every load below 90% of capacity;
- holds about 4,900 writes/s up to an offered 8,000 writes/s, where the
  baseline collapses at 5,500.

Turning the mechanisms on and off one at a time
([ablation](docs/figures/ablation.png)):

- K4 and K5 do most of the work, and K2 handles short pauses at high load.
- Admission control without retry hints fails in a rejection storm: the
  leader spends all its time turning requests away.
- K1 made no measurable difference.

Limitations:

- It costs about 3% of goodput right at capacity.
- Requests it turns away see higher latency.
- At 90% of capacity and above, some triggers still beat it, most often a
  pause close to the election timeout.
- The 20 ms admission targets are too tight for the real test machine,
  where they cap goodput about 22% below the baseline's peak. With 40 ms
  targets the cap goes away ([real-capacity](docs/figures/real-capacity.png)).

## Correctness

The same replica code runs in the simulator and in the TCP server. The
simulator checks Raft's safety properties while it runs, checks client
histories for linearizability, and checks that the cluster converges after
faults are repaired. Randomized campaigns inject:

- crashes, pauses and partitions;
- message loss, duplication and reordering;
- slow disks and slow CPUs;
- membership changes;
- faults triggered by events, such as crashing a leader at its first
  commit.

To make sure the checks actually catch things, seven common Raft bugs can
be switched on in test builds. The random campaign catches five of them,
and directed scenarios catch the other two: the Figure 8 commit rule, and
reading before the read index is applied. The campaign also found a real
liveness bug in the client, which `client/targets.go` fixes.

## Getting started

Requires Go 1.24.

```sh
git clone https://github.com/sunilsk17/Keel && cd Keel
make            # vet, test, build into bin/
```

Run a three-node cluster on one machine:

```sh
for i in 1 2 3; do
  bin/keeld -id $i -system keel \
    -peers 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003 \
    -client-addr 127.0.0.1:800$i -http-addr 127.0.0.1:900$i &
done
export KEEL_SERVERS=1=127.0.0.1:8001,2=127.0.0.1:8002,3=127.0.0.1:8003
export KEEL_HTTP=1=127.0.0.1:9001,2=127.0.0.1:9002,3=127.0.0.1:9003
bin/keelctl put greeting hello
bin/keelctl get greeting
bin/keelctl status
```

Simulate the pause from the first figure, with and without Keel:

```sh
bin/keel-sim run -system keel     -rate 2000 -trigger pause:5s:0.5s -out keel.csv
bin/keel-sim run -system baseline -rate 2000 -trigger pause:5s:0.5s -out base.csv
```

Run a correctness campaign:

```sh
bin/keel-sim check -seeds 100
```

## Reproducing the results

Simulator results are deterministic: the same seeds give byte-identical
CSV files on any machine.

```sh
experiments/run.sh sim      # simulator experiments, about 25 min on 4 cores
experiments/run.sh safety   # correctness campaign and seeded bugs, about 5 min
experiments/run.sh real     # real-cluster experiments on loopback, about 20 min
python3 experiments/plot.py # figures in docs/figures
```

See [docs/experiments.md](docs/experiments.md) for what each experiment
measures.

## Layout

| Path | Contents |
|---|---|
| `raft/` | Raft core: I/O-free, deterministic; PreVote, CheckQuorum, ReadIndex, snapshots, membership changes |
| `kv/` | Key-value state machine with client sessions for exactly-once writes |
| `keel/` | The overload controller (K2, K4, K5) |
| `replica/` | Raft, state machine, request tracking and Keel combined; shared by simulator and server |
| `sim/` | Discrete-event simulator, cost model, workloads, fault campaigns, oracles, directed scenarios |
| `lincheck/` | Linearizability checker (Wing–Gong search with Lowe's refinements, per-key partitioning) |
| `wal/`, `transport/`, `server/` | Write-ahead log, peer transport, TCP server |
| `client/` | Client library and the retry policies shared with the simulator |
| `api/`, `wire/` | Client protocol and peer message encoding |
| `system/` | Named server and client configurations (`baseline`, `keel`, `keel-K3`, ...) |
| `cmd/` | `keeld` server, `keelctl` CLI, `keel-load` load generator, `keel-sim` simulator |
| `experiments/` | Scripts, results (CSV) and plotting |
| `docs/` | Design, simulator, operations and experiment notes |

## Documentation

- [Design](docs/design.md): how a request flows through a replica and where
  each Keel mechanism acts
- [Simulator](docs/simulator.md): the cost model, triggers, metrics and
  correctness tooling
- [Operations](docs/operations.md): running and inspecting a cluster
- [Experiments](docs/experiments.md): what each experiment measures and how
  to rerun it

## License

MIT. See [LICENSE](LICENSE).
