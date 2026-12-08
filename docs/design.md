# Design

This document describes how a request travels through a Keel replica and
where each overload-control mechanism acts.

## Layers

```
            client library (client/)          simulator clients (sim/)
                     |                                  |
              TCP (server/)                    virtual network (sim/)
                     \                                  /
                      +-------- replica (replica/) ----+
                      |   inbox -> HandleRequest -> Process
                      |     |           |             |
                      |  keel/      kv/ sessions    raft/
                      +--------------------------------+
                     /                                  \
          WAL + TCP transport                  disk and CPU model
          (wal/, transport/)                   (sim/cost.go)
```

`replica.Replica` combines a Raft node, the key-value state machine and the
Keel controller into one deterministic object. It performs no I/O and never
reads a clock: the runtime passes in the current time, feeds it events and
carries out what it returns. There are two runtimes, the TCP server in
`server/` and the simulator in `sim/`, so the code that is tested in
simulation is the code that serves requests.

## The event loop

Each node is a single event loop, the structure of most Raft
implementations built on a Ready-style core such as etcd's. One iteration:

1. Take up to `Batch` (64) events from the inbox. Peer messages go to
   `Step`, client requests to `HandleRequest`.
2. Call `Tick` for each elapsed tick (10 ms).
3. Call `Process`. It proposes the writes admitted in step 1, starts one
   ReadIndex round for the admitted reads, persists new entries and hard
   state (one fsync, if anything must be durable), applies up to 256
   committed entries, answers clients and returns the messages to send.
4. Send the messages.

The inbox (`replica.Inbox`) is bounded at 4096 events, the size of etcd's
receive buffer. When it is full, new events are dropped and counted. The
inbox's discipline is FIFO, round-robin between peer and client queues, or
priority for peer messages (K1).

## Client protocol

A `api.Request` is one attempt at an operation:

| Field | Meaning |
|---|---|
| `ID` | Unique per attempt; matches the response on a multiplexed connection |
| `Command` | `ClientID`, `Seq`, `Ack`, operation, key, value; identical across retries |
| `Budget` | How long the client will wait for this attempt, measured at send time |
| `Attempt` | 1 for the first attempt, then 2, 3, ... |

A response carries one of four codes. `ok` holds the result. `not-leader`
may name the leader. `overloaded` carries a retry hint. `unavailable` means
the request was accepted but its fate is unknown, for example because
leadership changed before it committed.

Writes are exactly-once through client sessions in the style of RIFL
(`kv/`). The store keeps the result of every command whose result the
client has not yet acknowledged; `Ack` is the lowest sequence number the
client still waits for. A command whose `Seq` already has a result is
answered from the table instead of being executed again. The session table
is a deterministic function of the log and is part of every snapshot.

Reads use ReadIndex: the leader confirms its leadership with a quorum, waits
until it has applied up to the commit index it recorded, and then reads
locally. Reads do not enter the log.

## Where Keel acts

All of Keel's decisions are made in `Replica.HandleRequest`, before a request
can become a log entry:

```
request dequeued
  |
  |-- not leader? ------------------------------> not-leader (+ hint)
  |-- K2: arrival + budget <= now? -------------> dropped, no reply
  |-- K3: result in session table? -------------> ok (cached result)
  |-- K3: same (client, seq) in flight? --------> attached to that proposal
  |-- K4: queued > 20 ms, or in-flight >= limit? -> overloaded (+ K5 hint)
  |
  v
proposed (writes) or queued for ReadIndex (reads)
```

**K1, priority inbox** (`replica/inbox.go`). Peer messages are served
before client requests, so a client backlog cannot delay heartbeats,
votes or acknowledgements.

**K2, deadline drop** (`keel.Controller.Expired`). The server turns the
relative budget into a deadline on its own clock when the request arrives,
so client and server clocks need not agree. An expired request is dropped
without a reply: its client is no longer waiting, and a reply would only
cost time.

**K3, retry coalescing** (`Replica.HandleRequest`). A retry whose result is
cached is answered at once. A retry of a command still in flight is
attached to the existing proposal's list of waiters, and the commit answers
every attempt. Coalescing runs before admission control because it adds
nothing to the log. When a leader steps down it abandons its pending
proposals and answers them `unavailable`. A retry sent to the next leader
may then put a second copy in the log, which the session table filters at
apply time.

**K4, admission control** (`keel.Controller.Admit`, `Tick`). There are two
tests:

- Queueing delay: a request that waited in the inbox longer than
  `QueueTarget` is rejected.
- In-flight limit: a write is rejected when `inflight >= limit`.

Every `AdjustInterval` the limit is revised from the mean commit latency of
the proposals that completed in that interval. It is multiplied by 0.75
if the mean exceeded `LatencyTarget`. Otherwise it grows by
`1 + 0.1 * limit` if the limit was reached. A node that becomes leader
restarts the limit at `InitialLimit`.

**K5, retry hints** (`keel.Controller.reject`, `client.RetryPolicy.After`).
A rejection carries a hint drawn uniformly from `[h, 2h)`. The base `h`
moves once per interval:

- It doubles, up to `MaxRetryAfter`, when rejections outnumbered
  admissions.
- It halves, down to `RetryAfter`, when rejections were rare.

A client with `HonorRetryAfter` waits for the larger of the hint and its
own backoff. If that wait would pass its deadline, it gives up at once.

### Parameters

`keel.Full()` holds the defaults used in all experiments:

| Parameter | Value |
|---|---|
| `QueueTarget` | 20 ms |
| `LatencyTarget` | 20 ms |
| `InitialLimit`, `MinLimit`, `MaxLimit` | 64, 16, 4096 |
| `AdjustInterval` | 50 ms |
| `RetryAfter`, `MaxRetryAfter` | 50 ms, 1 s |

Client policies are in `client/policy.go`. All of them use a 100 ms attempt
timeout and a 1 s deadline. `backoff` waits 10 ms before the first retry
and doubles the wait up to 200 ms, with jitter. `pushback` is `backoff`
that also honors hints. `aggressive` retries at once.

## Why Keel cannot affect safety

Keel decides only whether and when a request is proposed. It never reorders
the log, never removes or alters an entry, and never touches the state
machine:

- Dropping or rejecting a request is, to Raft, the same as losing it in the
  network.
- An answer from the session table is the result that the command produced
  when it was applied.
- An attempt attached to an in-flight proposal is answered with that
  proposal's result when it is applied.

The simulator's oracles check these claims on every campaign run against
both configurations (see [simulator.md](simulator.md)).

## Selecting a configuration

Package `system` gives names to configurations. The simulator and the
server parse the same names:

| Name | Meaning |
|---|---|
| `baseline` | No mechanism, FIFO inbox, `backoff` clients |
| `keel` | K1 to K5, `pushback` clients |
| `K2+K4` | The baseline plus the listed mechanisms |
| `keel-K3` | Every mechanism except the listed ones |
| `.../rr` | Round-robin inbox instead of FIFO (when K1 is off) |
| `.../aggressive`, `.../backoff`, `.../pushback` | Override the client policy |
| `.../target=40ms` | Set both K4 targets (when K4 is on) |
