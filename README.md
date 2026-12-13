# chaosraft

**Raft from scratch in Go, hunted by a FoundationDB-style deterministic simulator.** One seed
replays one exact execution of a 3–7 node cluster under drops, duplication, reordering,
partitions (incl. one-way and gray failures), crash-restarts that lose unsynced writes and
clock drift. Every run is checked against Raft's safety invariants and a linearizability
checker. Standard library only.

## Headline results

All numbers below come from `go run ./cmd/experiments` on an Apple M5 Pro (18 cores); raw
CSVs are in [`results/`](results/).

- **All 11 injected bugs were found.** The hunt was 1.26 M simulated runs of up to 10 virtual
  seconds each (≤ 3,500 simulated cluster-hours; a run stops at its first violation). It took
  13 min 40 s of wall-clock time.
- **No false alarms.** The correct implementation passed 100,000 swarm runs (278 simulated
  cluster-hours) and 5,000 fixed-config runs with zero violations.
- **Speed: 182 simulated cluster-hours per wall-clock minute.** That is 1,092 ten-second
  5-node runs per second (29 M events/s) on 18 cores, with linearizability checking on. A
  single core manages 265 runs/s. All 2,000 seeds produced bit-identical traces with 1 worker and
  with 18.
- **Swarm testing beats a fixed fault mix by 6–12.5×.** Randomising the configuration per seed
  (Groce et al. 2012) instead of using one chaos profile finds `commit-past-new` 12.5× more
  often, `ack-before-fsync` 11×, `snapshot-drops-sessions` 10.6× and `stale-read` 5.9×. Three
  bugs were never found by the fixed profile.
- **The hardest bugs need ~10⁴–10⁵ runs.** Figure-8 commit was caught in 4 of 100,000 runs
  (first at seed 43,509). Lease bugs were caught in 14 and 5 of 100,000. All 4 Figure-8 hits
  used AppendEntries batches of ≤ 2 entries. That fits the leader's new-term no-op masking the
  bug when it travels in the same batch.

![bug hunt](figures/bughunt.png)

## Bug-injection study

Each bug is a realistic one-line-ish mistake behind a flag (`raft.Bugs`, `kv.Store`). For each
bug I ran seeds 1..100,000 in swarm mode and 1..5,000 in the fixed chaos profile. *First seed*
is the smallest failing seed. Replay it with `go run ./cmd/chaosraft -swarm -seed N -bug B -v`.
*Fails by* is when the violation shows up: the detection time for invariant violations, or the
shortest failing run prefix for linearizability violations (found by bisection, since runs are
prefix-deterministic).

| bug | what's wrong | swarm hit rate | fixed hit rate | first seed | fails by | caught by |
|---|---|---:|---:|---:|---:|---|
| `no-dedup` | no client session table, so retried writes apply twice | 98.5% | 100% | 1 | 0.66 s | linearizability |
| `relative-next` | leader does `nextIndex += len(entries)` (6.824 classic) | 45.3% | 58.4% | 2 | 6.29 s | state-machine safety |
| `unconditional-truncate` | follower truncates after `prevLogIndex` on every AppendEntries | 43.5% | 63.7% | 2 | 3.59 s | state-machine safety |
| `stale-read` | leader serves reads locally, with no ReadIndex or lease | 10.8% | 1.82% | 39 | 7.07 s | linearizability |
| `snapshot-drops-sessions` | snapshots omit the dedup table | 6.12% | 0.58% | 44 | 3.34 s | linearizability |
| `ack-before-fsync` | follower acks before its log append is durable | 2.70% | 0.24% | 50 | 1.50 s | state-machine safety |
| `commit-past-new` | `commitIndex = min(leaderCommit, lastLogIndex)` | 2.50% | 0.20% | 50 | 3.56 s | state-machine safety |
| `vote-not-persisted` | `votedFor` lives only in memory | 0.022% | 0.020% | 1,203 | 7.39 s | election safety |
| `lease-from-ack` | lease timed from when acks arrive, not from when the heartbeat was sent | 0.014% | 0 / 5,000 | 7,714 | 1.89 s | lease safety |
| `lease-no-drift` | lease length ignores clock-rate drift | 0.005% | 0 / 5,000 | 5,928 | 6.40 s | lease safety |
| `figure8-commit` | leader commits old-term entries by counting replicas | 0.004% | 0 / 5,000 | 43,509 | 9.92 s | state-machine safety |

A whole failing run fits on one screen. Here is the smallest swarm seed for `lease-from-ack`
(3 nodes). A gray failure stops leader n0 from sending and slows some links. Because the
buggy lease is timed from when acks arrive, n0 still believes it holds a lease when n1 wins
term 5:

```
$ go run ./cmd/chaosraft -swarm -seed 7714 -bug lease-from-ack -v
  0.163341s  n1 became LEADER for term 1 (last index 1)
  0.699441s  PARTITION symmetric [1]
  0.866520s  partition healed
  0.875464s  n0 became LEADER for term 2 (last index 19)
  1.085414s  CRASH n1 (term 2, follower, 0 unsynced writes lost)
  1.132802s  RESTART n1
  1.263445s  CRASH n0 (term 2, leader, 1 unsynced writes lost)
  1.269308s  RESTART n0
  1.566003s  n0 became LEADER for term 4 (last index 32)
  1.705265s  PARTITION gray: [0] cannot send, random links slow
  1.878537s  partition healed
  1.888181s  n1 became LEADER for term 5 (last index 38)
  1.888181s  VIOLATION lease-safety: n0 (term 4) holds a read lease although a leader for term 5 exists
```

Observations:

- **Three bugs are invisible to Raft's own invariants.** `stale-read`, `no-dedup` and
  `snapshot-drops-sessions` keep every replica consistent while lying to clients. Only the
  linearizability checker catches them.
- **The fault model decides what you can find** (figure below, 5,000 swarm runs per cell).
  Turning off crashes takes `ack-before-fsync` from 2.8% to exactly 0% and cuts
  `snapshot-drops-sessions` 7×. It also cuts `stale-read` 5×: crash-induced leader changes,
  not only partitions, create deposed leaders.
- **Defences mask each other.** The leader's no-op in a new term hides Figure 8: all 4 hits
  needed AppendEntries batches of ≤ 2 entries. Lease bugs are rare for a similar reason. A
  lease needs CheckQuorum, and a leader that loses its quorum steps down within about two
  election timeouts. In my debugging traces this step-down closed most of a buggy lease's
  unsafe window. Lease bugs are flagged by a white-box *lease safety* invariant: no node may
  hold a lease once a higher-term leader exists. The invariant fires at the moment of
  overlap, so I cannot say how many of the 19 lease failures would also have produced an
  observable stale read.

![ablation](figures/ablation.png)

**Lease safety depends on the assumed drift bound.** Setup: 5 nodes, 3 partitions/s, 10,000
runs per point. `lease-no-drift` failed 0 times at ±0% and ±10% drift, 4 times at ±20%,
16 at ±30% and 31 at ±40%. The correct lease is shortened by `2d/(1+d)`. It had 0 failures
at every drift level, 50,000 runs in total.

<img src="figures/lease.png" width="520" alt="lease drift">

## Elections: Raft paper Figure 16, reproduced in simulation

Leader crashed at a random point in its heartbeat interval. The plot measures the time until a
new leader exists. Setup: 5 nodes, 1–5 ms one-way latency, heartbeat = min timeout / 2,
1,000 trials per range.

![election](figures/election.png)

| timeout range | median | p95 | max |
|---|---:|---:|---:|
| 150–150 ms | 3,881 ms | 57,429 ms | 468,518 ms |
| 150–151 ms | 1,048 ms | 4,901 ms | 11,577 ms |
| 150–155 ms | 254 ms | 755 ms | 1,664 ms |
| 150–175 ms | 138 ms | 319 ms | 656 ms |
| 150–300 ms | 171 ms | 246 ms | 464 ms |
| 12–24 ms | 23 ms | 56 ms | 105 ms |

A few milliseconds of randomisation turn a multi-second, heavy-tailed outage into about one
election timeout, the same qualitative result as the paper. With identical timeouts the
simulator needs help to break symmetry. Each 1 ms timer tick has ±2% jitter and clocks drift
±0.1%. Without these, some 150–150 trials elected no leader at all within 120 simulated
seconds: perfectly symmetric nodes split every vote.

## Availability under partitions

The default chaos profile has no crashes. Partitions last 100–1,000 ms and arrive at
0–4 per second. There are 4 closed-loop clients, and each point is 30 seeds × 10 s.
No safety violation was found in any of the 630 runs.

- Throughput falls from 177 ± 4 ops/s with no partitions to 110 ± 16 ops/s at 4 partitions
  per second. The share of 100 ms windows in which some client completed an operation falls
  from 98.8% to 76.3%.
- **Lease reads halve median read latency** (6.3 ms vs 11.9 ms; they skip the ReadIndex
  heartbeat round) and raise throughput by 12% (198 vs 177 ops/s with no partitions).
- CheckQuorum made no difference to throughput or availability beyond seed-to-seed noise
  here.

![availability](figures/availability.png)

## Design

```
raft/      Node: pure state machine. Tick / Step / Propose / ReadIndex in, Ready out
           (messages, committed entries, snapshot, read states). No goroutines, no clock,
           no I/O, so it is trivially deterministic. Storage interface + MemStorage
           (volatile write cache; Crash() drops unsynced writes). Snapshots/InstallSnapshot,
           ReadIndex, leader leases with a clock-drift margin, CheckQuorum, injectable bugs.
kv/        Replicated state machine: Get/Put/Append with per-client sessions for
           exactly-once semantics; deterministic snapshot encoding.
lincheck/  Linearizability checker: Wing & Gong search with Lowe's just-in-time
           linearization, memoised on (linearized set, state) as in Porcupine. Histories
           are split per key. Memo keys are 128-bit Zobrist hashes updated in O(1), and
           the string state is a pair of 61-bit polynomial hashes, so appends are O(1).
           Operations whose outcome is unknown get an infinite return time.
sim/       Discrete-event simulator: one heap of (time, seq) events, one PCG stream
           seeded per run, virtual time in µs. Per-node clock rate and timer jitter.
           Server-side glue (proposal tracking, ReadIndex reads, snapshots), closed-loop
           clients that retry with the same sequence number, invariant checkers, and
           SwarmConfig, which derives cluster size, timeouts, batch size, CheckQuorum,
           read mode, snapshot interval and every fault knob from the seed.
cmd/       chaosraft (run/replay/search seeds), experiments (writes results/*.csv)
```

Safety checks run on every event: **election safety** (at most one leader per term),
**state-machine safety** (no two nodes apply different entries at an index) and **lease
safety**. **Linearizability** of the client history is checked at the end of each run.
Determinism is enforced by construction: no map iteration on any ordered path, no
goroutines, no wall clock. It is also tested: same seed means the same 64-bit trace hash,
sequential runs match parallel ones, and a shorter run is an exact prefix of a longer one.

## Running it

```sh
go test ./...                                  # 31 tests (+17 table subtests)
go vet ./...

go run ./cmd/chaosraft -list                   # injectable bugs
go run ./cmd/chaosraft -seed 7 -v              # one run with an event trace
go run ./cmd/chaosraft -swarm -seeds 100000    # search for violations
go run ./cmd/chaosraft -swarm -seed 7714 -bug lease-from-ack -v   # replay a failure

go run ./cmd/experiments                       # all experiments → results/*.csv (~35 min)
uv venv .venv && uv pip install --python .venv/bin/python matplotlib
.venv/bin/python scripts/plot.py               # results/*.csv → figures/*.png
```

## Limitations

- **The simulator tests a model, not a deployment.** Real disks, kernels and networks have
  failure modes that are not modelled (torn writes, fsync lies, bit rot, process pauses).
  Messages are Go structs passed by value, so there is no serialization layer.
- **The bugs were planted by me**, so this measures how well the simulator finds known bug
  classes. It does not show that the correct implementation has no bugs. "0 violations in
  100,000 runs" is evidence, not a proof.
- **Linearizability checking is NP-complete.** The search is capped at 2 M steps per run.
  160 of the 100,000 correct-implementation swarm runs (0.16%) hit the cap and were not
  fully verified; invariants were still checked. Memoisation uses 128-bit hashes; a
  collision could only hide a violation, never invent one.
- **Lease bugs are caught by a white-box invariant**, not by an observed stale read. The
  invariant is stricter than linearizability.
- **Parallel scaling is GC-bound.** 18 workers give about 4× one worker, because each run
  allocates a few MB of short-lived garbage.
- **Scope:** no membership changes, no pre-vote, and no real network transport.

## License

MIT, see [LICENSE](LICENSE).
