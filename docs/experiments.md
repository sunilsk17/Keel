# Experiments

The scripts in `experiments/` produce every result in this repository.
Results are committed as CSV files in `experiments/results`, and
`experiments/plot.py` draws the figures in `docs/figures` from them.

```sh
experiments/run.sh sim      # simulator experiments
experiments/run.sh safety   # correctness campaign and seeded bugs
experiments/run.sh real     # real cluster on loopback (experiments/real.sh)
python3 experiments/plot.py
```

`WORKERS` sets the number of parallel simulations (default: all cores).
On four cores the simulator experiments take about 25 minutes and the
safety experiments about 5.

Simulator results are deterministic. The same command produces
byte-identical CSV files on any machine, so any result can be checked by
rerunning the line that produced it.

## Common setting

All simulator experiments use a three-node cluster with the default cost
model, which saturates at about 5,000 writes per second. The election
timeout is 500 ms to 1 s and heartbeats go out every 50 ms. Clients
offer 128-byte writes over 1000 keys from 64 sessions as an open-loop
Poisson process. Each attempt gets 100 ms and each operation 1 s. See
[simulator.md](simulator.md) for the model.

`baseline` and `keel` name server configurations; see
[design.md](design.md#selecting-a-configuration). Unless a system name
overrides it, baseline clients back off exponentially and Keel clients
also honor retry hints.

## Simulator experiments

| Output | Figure | What it shows |
|---|---|---|
| `steady.csv` | [steady](figures/steady.png) | Goodput and latency against offered load, 1k to 10k writes/s, no trigger. 3 seeds, 5 s warm-up, 10 s measured. |
| `timeline-shortpause-*.csv` | [timeline-shortpause](figures/timeline-shortpause.png) | 0.5 s leader pause at 2,000 writes/s (40% of capacity). No failover. |
| `timeline-pause-*.csv` | [timeline-pause](figures/timeline-pause.png) | 2 s leader pause at 4,000 writes/s (80%). Failover within the pause. |
| `timeline-spike-*.csv` | | Load doubled for 2 s at 3,750 writes/s (75%). |
| `map-pause.csv` | [map-pause](figures/map-pause.png) | Leader pause: 10 loads × 11 durations from 0.1 to 8 s × 5 seeds. |
| `map-slowdisk.csv` | [map-slowdisk](figures/map-slowdisk.png) | Leader fsync 20 times slower: 10 loads × 6 durations × 3 seeds. |
| `map-spike.csv` | [map-spike](figures/map-spike.png) | Load doubled: 8 loads × 6 durations × 3 seeds. |
| `ablation.csv` | [ablation](figures/ablation.png) | 12 configurations (each mechanism alone, Keel without each), pauses of 0.5 s and 2 s at 2,000 and 4,000 writes/s, 5 seeds. |
| `ablation-overload.csv` | [ablation](figures/ablation.png) | The same configurations at 6,000 writes/s (120%), no trigger, 3 seeds. |
| `policies.csv` | [policies](figures/policies.png) | Aggressive, backoff and hint-honoring clients against both servers, pauses of 0.5 s and 2 s, 3 seeds. |
| `targets-steady.csv` | | Keel with admission targets of 10, 20, 40 and 80 ms at 4k to 8k writes/s, no trigger, 3 seeds. |
| `targets-pause.csv` | | The same targets after 0.5 s and 2 s pauses at 2k, 4k and 4.5k writes/s, 5 seeds. |

In the map experiments, each run has 5 s of warm-up, the trigger, and 20 s
of observation. The reported `ratio_after` is goodput over offered load in
the last 5 s. A run counts as a metastable failure if this ratio is near
zero although the trigger ended at least 15 s earlier.

To look at a single run in detail:

```sh
bin/keel-sim run -system baseline -rate 2000 -trigger pause:5s:0.5s -out run.csv
```

The timeline has one row per 100 ms, with offered load, goodput, attempts,
the leader's queue, utilization and commits, and Keel's decisions. The
columns are listed in [simulator.md](simulator.md#metrics).

## Correctness experiments

| Output | What it shows |
|---|---|
| `campaign.txt` | 1000 campaign seeds for each of `baseline` and `keel`: violations, inconclusive histories, operations, faults and elections |
| `oracles.csv` | For each seeded bug: the first campaign seed (of 300) that exposed it, the oracle that fired, and the directed scenario that catches it |

## Real-cluster experiments

`experiments/real.sh` runs three `keeld` processes on the loopback
interface and drives them with `keel-load`. Every run starts from empty data
directories with fsync enabled, and every node is given a synthetic
execution cost of 100 µs per command (`-exec-cost`), the simulator's apply
cost. The script has four parts:

| Part | Output | What it does |
|---|---|---|
| `capacity` | `real/steady-<system>-<rate>.csv` | 15 s at each offered load from 1,000 to 8,000 writes/s ([real-capacity](figures/real-capacity.png)) |
| `pause` | `real/pause-<system>-<n>.csv` | `SIGSTOP` the leader for 2 s at `RATE` (default 4,000/s, 67% of capacity), 3 runs each ([real-pause](figures/real-pause.png)) |
| `shortpause` | `real/shortpause-<system>-<n>.csv` | `SIGSTOP` the leader for 0.4 s at `SHORT_RATE` (default 2,400/s, 40%), 3 runs each |
| `targets` | `real/steady-keel-<target>-<rate>.csv` | Keel's capacity with admission targets of 40 and 80 ms |

The pause rates are fractions of the real cluster's capacity, about 6,000
writes/s on the test machine, which is higher than the simulator's 5,000. On
another machine, run `capacity` first and scale `RATE` and `SHORT_RATE`
to the same fractions.

Real-cluster numbers depend on the machine: its core count, its disk's
fsync latency and other load. They are meant to show that the effects seen
in simulation occur with real processes, sockets and disks, not to
reproduce the simulator's numbers exactly. Run them on an otherwise idle
machine. The results in the repository came from a 4-core cloud VM, with
the cluster and the load generator sharing the machine.
