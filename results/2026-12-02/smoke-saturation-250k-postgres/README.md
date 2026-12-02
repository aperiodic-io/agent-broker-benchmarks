# Saturation, 100,000–250,000 sessions, and PostgreSQL HA (smoke run)

**Smoke run, not a publishable result.** Brokers were unpinned and shared four logical CPUs with the load generator on a cgroup v1 host, with a 4.5 GiB, two-CPU quota per node. The audit rejects these rows. They are not comparable with the published matrix or with other smoke runs. The reference host has to run these matrices without `--smoke` for a published result.

| System | Version | Setup |
| --- | --- | --- |
| Precog | `55a7230b377a4af3be4292c726683d49a350fdf8` (`main`), Go client `1f6aa901ccae` | Three nodes, two stable copies, `flush_delay_ms=0`, client lz4 batch compression on (its default). |
| Redpanda | v26.3.1, `redpandadata/redpanda@sha256:260532f7…` | RF3, acks all, fsync on. |
| Apache Iggy | 0.9.0 server and Go SDK, `apache/iggy@sha256:b35fc284…` | Three-node VSR, topic durability persisted. |
| s2-lite | 0.52.0 on Silo RELEASE.2026-11-12 | One s2-lite server; SlateDB WAL in a three-node Silo `EC:1` bucket, 5 ms flush interval. |
| PostgreSQL | 18.7, `postgres@sha256:64c8b0d3…` | Primary and two streaming standbys, `synchronous_commit=on`, `synchronous_standby_names='ANY 1 (node1, node2)'`, `fsync=on`, `full_page_writes=on`. No failover manager. |

Every system acknowledges a record only once it is on stable storage on two of three nodes. [Broker settings](../../../docs/brokers.md)

Three sittings on the same host, each with fresh clusters per run:

1. **100,000 and 250,000 sessions** (`agent-paced-v1`): Precog and Redpanda interleaved, three runs per cell, 30 s warmup and 90 s measurement. Benchmark revision `37309e342c57134194587d9adc0eb2212a3bd3ea`. [Summary](paced-100k-250k/summary.md)
2. **Saturation** (`agent-episode-v1`, closed loop, 128 appends in flight): Precog, Redpanda, Iggy and s2-lite interleaved, three runs per cell, revision `37309e3`. The container restarted twice during this matrix; the five unfinished cases were rerun afterwards from the same revision, and the s2-lite 50,000-stream run interrupted by the restarts was discarded and repeated from a fresh cluster. [Summary](saturation/summary.md)
3. **PostgreSQL** on every profile, alone, revision `9ffd186198b0ee495d185848e8584097aee9e148`. It did not share a matrix with the other systems, so set its numbers beside theirs with care. [Paced](postgres/paced/summary.md) · [Burst](postgres/burst/summary.md) · [Deltas](postgres/deltas/summary.md) · [Saturation](postgres/saturation/summary.md)

## Saturation throughput (`agent-episode-v1`)

Median appends per second of three runs (each append is one record), with the range and p99 append latency.

| Streams | Precog | Redpanda | Iggy | s2-lite | PostgreSQL |
| ---: | --- | --- | --- | --- | --- |
| 100 | 14,793 [14,541–16,029], 17.8 ms | 10,554 [10,521–11,118], 18.6 ms | 6,171 [6,040–6,581], 36.3 ms | 799 [737–892], 544.4 ms | 9,995 [9,642–10,176], 35.1 ms |
| 1,000 | 14,640 [14,597–15,267], 25.7 ms | 11,452 [10,682–11,825], 23.7 ms | 6,721 [6,286–7,134], 57.4 ms | 971 [971–1,001], 568.6 ms | 9,632 [9,543–9,969], 50.7 ms |
| 10,000 | 16,781 [16,191–17,824], 25.9 ms | 12,627 [11,285–12,703], 22.8 ms | 6,675 [5,922–6,951], 61.3 ms | 1,062 [1,043–1,115], 507.9 ms | 10,192 [9,989–10,255], 62.4 ms |
| 50,000 | 16,418 [15,961–17,375], 31.3 ms | 12,507 [12,329–13,105], 23.6 ms | 6,363 [6,047–6,725], 78.6 ms | 273 [263–284], 990.1 ms | 10,170 [9,991–10,414], 63.9 ms |

| Streams | Precog / Redpanda / Iggy / s2-lite / PostgreSQL cluster CPU cores | Max node charged MiB |
| ---: | --- | --- |
| 10,000 | 1.61 / 1.61 / 2.52 / 0.34 / 1.99 | 380 / 771 / 2,021 / 1,128 / 759 |
| 50,000 | 1.64 / 1.65 / 2.46 / 1.55 / 1.98 | 1,156 / 1,982 / 4,601 / 3,943 / 2,295 |

- Precog had the highest throughput at every stream count: 28–40% above Redpanda, with similar cluster CPU and 45–58% of Redpanda's peak node memory. Redpanda had the lowest p99 from 1,000 streams up.
- PostgreSQL held about 10,000 appends/s at every stream count. Its primary used 1.73 of its two-CPU quota while each standby used 0.13 cores, so the single primary sets the ceiling; the standbys only replay WAL.
- Iggy reached about 6,300 appends/s and its 50,000-stream node hit the 4.5 GiB memory cap.
- s2-lite stayed near 1,000 appends/s up to 10,000 streams, bound by Silo's write latency with its CPU mostly idle. At 50,000 streams it fell to about 270 appends/s with p99 near 1 s, and its node reached the 4.5 GiB memory cap.

## 100,000 and 250,000 sessions (`agent-paced-v1`)

| Sessions | Events/s | Precog p50 / p99 ms | Redpanda p50 / p99 ms |
| ---: | ---: | --- | --- |
| 100,000 | 11,685 | 4.0–5.1 / 111–174, driver lag p99 24–37 ms (client-limited) | 8.68 / 41.03, 3 of 3 valid |
| 250,000 | ≈29,000 | p50 42–52 s (collapsed) | 14–21 / 141–276, driver lag p99 72–148 ms (client-limited) |

- Redpanda served 100,000 sessions within the 50 ms target in all three runs (p99 40–66 ms per run, median 41 ms) with driver lag under the 5 ms guard.
- Every Precog run at 100,000 sessions exceeded the lag guard, so the runner rejects them as client-limited. Precog's Go client used 1.19–1.23 cores against 0.67–0.69 for Redpanda's franz-go client, about 102 µs against 58 µs per event, on CPUs shared with the brokers. Precog's own append latency was lower (p50 3.5–4.4 ms against Redpanda's 7.5–8.0 ms) with the same 1.6 cluster cores. The cell needs pinned client CPUs to say whether the broker or the client is the limit.
- At 250,000 sessions Precog fell behind: append p50 rose to 52–56 ms, 3.7 million lane waits queued behind slow appends and scheduled-to-ack p50 reached 42–52 s, with nodes at 3.7–3.9 GiB of their 4.5 GiB budget. Redpanda's driver also fell behind, with 350,000–650,000 lane waits; neither system has a valid run at this size on this host.

## PostgreSQL HA

| Profile | Sessions | Valid | p50 / p99 ms | Append p99 ms | Cluster µs per event |
| --- | ---: | ---: | --- | ---: | ---: |
| `agent-paced-v1` | 2,000 | 3 / 3 | 2.20 / 5.32 | 4.09 | 1,160 |
| `agent-paced-v1` | 10,000 | 3 / 3 | 1.84 / 33.95 | 14.12 | 766 |
| `agent-paced-v1` | 25,000 | 3 / 3 | 1.93 / 158.86 | 76.81 | 486 |
| `agent-paced-v1` | 50,000 | 0 / 3 | 3.0–4.0 / 577–698 | 154–222 | — |
| `agent-paced-v1` | 100,000 | 0 / 3 | 9.6–14.8 s / 48–61 s | 222–261 | — |
| `agent-burst-v1` | 10,000 | 3 / 3 | 1.95 / 39.71 | 28.90 | 698 |
| `agent-deltas-v1` (hypothetical) | 200 | 3 / 3 | 1.77 / 69.47 | 16.09 | 573 |

Medians of valid runs; the 50,000 and 100,000 rows give the range over the three rejected runs.

- PostgreSQL served 10,000 sessions within the 50 ms target and missed it at 25,000, where every run had p99 above 150 ms. Burst groups went in as one multi-row `INSERT` (1.16 records per append).
- At 50,000 and 100,000 sessions all 1,024 append lanes were waiting on PostgreSQL (32,000–45,000 lane waits at 50,000; 2.4–2.5 million at 100,000), which the runner reports as client-limited; the client used 0.83–0.90 cores, and the cause is append latency at the primary.
- The deltas profile's p99 of 69 ms misses the 50 ms target.
- Every run read back its sampled streams from the primary and found the same record counts on a standby, and checked `synchronous_commit`, the quorum setting and both standbys streaming before timing.

## Reproduce

Use Go 1.26.2, Rust 1.97.0 and Docker. Drop `--smoke` on a host with cgroup v2 and enough CPUs to pin each node and the client. Build Precog as in the [earlier run](../../2026-12-01/timed-smoke-precog-55a7230-redpanda-iggy/README.md#reproduce).

```sh
git switch --detach 37309e342c57134194587d9adc0eb2212a3bd3ea
go build -trimpath -buildvcs=false -o bin/agent-bench ./cmd/agent-bench
precog_rev=55a7230b377a4af3be4292c726683d49a350fdf8
bin="--precog-binary ../precog-source/target/release/precog-node --precog-revision $precog_rev"
out=results/local/timed-smoke-2026-12-01-b
python3 orchestration/matrix.py --out $out/paced-100k-250k --repetitions 3 --profile agent-paced-v1 \
  --sessions 100000 250000 --brokers precog redpanda -- --smoke --warmup 30 --duration 90 --timeout 900 $bin
python3 orchestration/matrix.py --out $out/saturation --repetitions 3 \
  --brokers precog redpanda iggy s2lite -- --smoke --timeout 5400 $bin

git switch --detach 9ffd186198b0ee495d185848e8584097aee9e148
go build -trimpath -buildvcs=false -o bin/agent-bench ./cmd/agent-bench
run="--smoke --warmup 30 --duration 90 --timeout 900"
python3 orchestration/matrix.py --out $out/postgres/paced --repetitions 3 --profile agent-paced-v1 \
  --sessions 2000 10000 25000 50000 100000 --brokers postgres -- $run
python3 orchestration/matrix.py --out $out/postgres/burst --repetitions 3 --profile agent-burst-v1 \
  --sessions 10000 --brokers postgres -- $run
python3 orchestration/matrix.py --out $out/postgres/deltas --repetitions 3 --profile agent-deltas-v1 \
  --sessions 200 --brokers postgres -- $run
python3 orchestration/matrix.py --out $out/postgres/saturation --repetitions 3 --brokers postgres -- --smoke --timeout 5400
```

Redpanda's data directory needs `fs.aio-max-nr` of at least 1,048,576 on a small host. Each matrix directory holds the summary, the plan and `raw-runs.tar.gz` with every run's JSON; `SHA256SUMS` covers the archive.
