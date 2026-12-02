# One CPU per node, with a six-node Precog cluster (smoke run)

**Smoke run on a 4-CPU host.** Every broker node had a 1-CPU quota and a 4.5 GiB memory limit on a cgroup v1 host, unpinned, sharing the four logical CPUs with the load generator. Numbers compare the systems in one sitting on one machine; they are not comparable with other sittings or with a host that gives each node and the client their own cores.

Every run's numbers are reported. There is no pass/fail threshold and no run is rejected for latency or for driver lag; apply your own latency target to the tables. Only a run that ended with an error has no numbers.

| System | Version | Setup |
| --- | --- | --- |
| Precog, 3 nodes (`precog`) | `55a7230b377a4af3be4292c726683d49a350fdf8`, Go client `1f6aa901ccae` | Every stream on all three nodes, an append acknowledged on two. lz4 batch compression on (client default). |
| Precog, 6 nodes (`precog6`) | same | `target_copies` 3: each stream on three of the six nodes by rendezvous hashing, an append acknowledged on two. |
| Redpanda | v26.3.1 | RF3, acks all, fsync on, `--smp 1`. |
| Apache Iggy | 0.9.0 | Three-node VSR, topic durability persisted. |
| s2-lite | 0.52.0 on Silo RELEASE.2026-11-12 | SlateDB WAL in a three-node Silo `EC:1` bucket, 5 ms flush interval. |
| PostgreSQL | 18.7 | Primary and two streaming standbys, `synchronous_commit=on`, `ANY 1 (node1, node2)`. |

All six systems ran interleaved in one matrix per profile, three fresh clusters per cell, timed cells with 30 s warmup and 90 s measurement. Benchmark revision `697e1547c4cf91fde29fc3be19233cb0d6e22e05`, which includes the cheaper load generator (2.4 µs instead of 17 µs to generate a record, payload buffers reused, GC target 400).

[Saturation](saturation/summary.md) · [Paced](paced/summary.md) · [Burst](burst/summary.md) · [Deltas](deltas/summary.md)

## Saturation (`agent-episode-v1`, 128 appends in flight)

Median appends per second over three runs, with the range and p99 append latency.

| Streams | Precog 3 nodes | Precog 6 nodes | Redpanda | Iggy | PostgreSQL | s2-lite |
| ---: | --- | --- | --- | --- | --- | --- |
| 100 | 20,044 [19,897–20,465], 19.0 ms | 13,631 [12,063–15,642], 21.5 ms | 12,342 [11,404–12,898], 17.4 ms | 4,832 [4,422–5,720], 48.9 ms | 5,335 [4,982–5,721], 81.3 ms | 702 [670–768], 579 ms |
| 1,000 | 18,746 [17,712–18,915], 22.6 ms | 12,651 [12,400–13,254], 29.0 ms | 12,889 [12,830–13,157], 19.2 ms | 5,538 [4,696–5,753], 69.6 ms | 5,393 [4,567–5,679], 90.4 ms | 870 [856–885], 586 ms |
| 10,000 | 18,027 [17,271–20,475], 26.0 ms | 11,826 [10,474–11,877], 33.5 ms | 14,319 [13,848–15,430], 20.3 ms | 4,949 [4,928–5,866], 75.5 ms | 5,573 [5,551–5,644], 92.4 ms | 916 [889–960], 568 ms |
| 50,000 | 17,108 [15,688–17,885], 33.3 ms | 10,480 [10,101–11,291], 44.8 ms | 13,504 [13,502–13,801], 22.9 ms | 5,179 [4,633–5,401], 97.6 ms | 4,822 [4,774–5,166], 106.4 ms | 212 [206–215], 1,244 ms |

- **Precog, 3 against 6 nodes.** On this host the six-node cluster was 32–39% slower. Its nodes each used about 0.37 of their CPU and the three-node cluster's about 0.63: with six 1-CPU quotas and the load generator on four physical CPUs, extra nodes add replication hops and connections without adding CPU. This run shows the six-node setup works (load spreads evenly over all six nodes, readback passes) but cannot show scale-out; that needs a host with a core per node and separate client cores.
- **PostgreSQL** held about 5,000 appends/s, half its rate with two CPUs per node; its primary used 0.98–0.99 of its one CPU while each standby used 0.07–0.08.
- **Redpanda** stayed close to its two-CPU result (12,300–14,300 appends/s against 10,600–12,600); three-node Precog rose from 14,600–16,800 to 17,100–20,000. Both comparisons cross sittings and a load-generator change that leaves more of the shared CPUs to the brokers, so the CPU quota is not the only difference.

## Paced sessions (`agent-paced-v1`)

p50 / p99 scheduled-to-ack latency in ms, median over three runs. Latency counts from each record's scheduled time, so queueing behind a slow append counts.

| Sessions | Events/s | Precog 3 nodes | Precog 6 nodes | Redpanda | Iggy | PostgreSQL | s2-lite |
| ---: | ---: | --- | --- | --- | --- | --- | --- |
| 2,000 | 227 | 1.90 / 4.80 | 1.87 / 4.87 | 2.05 / 13.34 | 3.19 / 14.06 | 2.22 / 6.37 | 219 / 992 |
| 10,000 | 1,175 | 1.50 / 22.74 | 1.71 / 11.44 | 1.90 / 7.78 | 5.82 / 79.43 | 1.72 / 66.45 | 217 / 1,162 |
| 25,000 | 2,938 | 1.63 / 22.48 | 2.15 / 26.28 | 2.71 / 12.88 | 17.0 / 598 | 1.96 / 301 | 1,187 / 12,516 |
| 50,000 | 5,869 | 2.08 / 48.63 | 4.47 / 57.54 | 5.10 / 30.21 | failed | 17,918 / 67,780 | 99,053 / 183,073 |
| 100,000 | 11,685 | 5.16 / 130.29 | 15.17 / 210.24 | 8.81 / 73.66 | failed | 108,716 / 221,728 | 278,099 / 441,308 |

| Sessions | Driver lag p99 ms: Precog 3 / Precog 6 / Redpanda | Client cores: Precog 3 / Redpanda |
| ---: | --- | --- |
| 50,000 | 2.35 / 1.92 / 1.31 | 0.69 / 0.45 |
| 100,000 | 9.01 / 54.92 / 1.73 | 0.82 / 0.46 |

- Precog had the lowest p50 at every size from 10,000 sessions up and the lowest p99 at 2,000; Redpanda had the lowest p99 from 10,000 sessions up.
- At 100,000 sessions Precog's load generator ran 9 ms behind schedule at p99 (55 ms for six nodes) with 0.8 client cores on CPUs shared with the brokers, against 1.7 ms and 0.46 cores for Redpanda; part of Precog's p99 there is the client, not the broker.
- PostgreSQL and s2-lite fell behind from 25,000–50,000 sessions: every append lane waited on them (1.3–2.7 million lane waits) and records queued for seconds to minutes.
- Iggy failed every run at 50,000 and 100,000 sessions: an append got no acknowledgment within the driver's 30 s per-append deadline.

## Burst and deltas

| Profile | Sessions | Precog 3 nodes | Precog 6 nodes | Redpanda | Iggy | PostgreSQL | s2-lite |
| --- | ---: | --- | --- | --- | --- | --- | --- |
| `agent-burst-v1` p50 / p99 ms | 10,000 | 1.62 / 16.35 | 1.71 / 13.21 | 2.11 / 12.88 | 6.47 / 47.58 | 1.90 / 39.98 | 202 / 958 |
| `agent-deltas-v1` (hypothetical) p50 / p99 ms | 200 | 1.38 / 18.42 | 1.63 / 12.55 | 2.11 / 12.09 | 11.04 / 288.36 | 1.75 / 157.81 | 269 / 1,606 |

## Notes on these files

- The runs were recorded while the driver still rejected a run whose p99 scheduling lag exceeded 5 ms. Those 24 runs (Precog and six-node Precog at 100,000 sessions, Iggy at 25,000, PostgreSQL at 50,000 and 100,000, s2-lite at 25,000 and above) kept their complete numbers, which the summaries report, but the driver skipped their readback; they are marked † in the summaries. The driver no longer rejects runs, and a check at 100,000 Precog sessions afterwards completed with readback of all 133 sampled records.
- The runner recorded the first four six-node Precog saturation runs with the driver's adapter name, `precog`. Their files (`precog6-*-r1.json`, `broker_nodes` 6) were relabelled `precog6`, with a `relabelled` field saying so; the runner now keeps its own broker name.
- Summaries were rebuilt from the run files with the threshold-free summarizer.

## Reproduce

```sh
git switch --detach 697e1547c4cf91fde29fc3be19233cb0d6e22e05
go build -trimpath -buildvcs=false -o bin/agent-bench ./cmd/agent-bench
bin="--precog-binary ../precog-source/target/release/precog-node --precog-revision 55a7230b377a4af3be4292c726683d49a350fdf8"
out=results/local/cpu1-2026-12-02
brokers="precog precog6 redpanda iggy s2lite postgres"
t="--smoke --node-cpus 1 --warmup 30 --duration 90 --timeout 900 $bin"
python3 orchestration/matrix.py --out $out/saturation --repetitions 3 --brokers $brokers -- --smoke --node-cpus 1 --timeout 5400 $bin
python3 orchestration/matrix.py --out $out/paced --repetitions 3 --profile agent-paced-v1 \
  --sessions 2000 10000 25000 50000 100000 --brokers $brokers -- $t
python3 orchestration/matrix.py --out $out/burst --repetitions 3 --profile agent-burst-v1 --sessions 10000 --brokers $brokers -- $t
python3 orchestration/matrix.py --out $out/deltas --repetitions 3 --profile agent-deltas-v1 --sessions 200 --brokers $brokers -- $t
```

On the current revision the driver no longer takes `-max-lag` or `-p99-target`. Each directory holds the summary, the plan and `raw-runs.tar.gz` with every run's JSON; `SHA256SUMS` covers the archive.
