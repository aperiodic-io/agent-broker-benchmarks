# Precog, Redpanda and s2-lite at measured agent timing (smoke run)

**Smoke run, not a publishable result.** Brokers were unpinned and shared four logical CPUs with the load generator on a cgroup v1 host, with a 4.5 GiB, two-CPU quota per node. The audit rejects these rows. They compare the three systems on one host in one sitting; they are not comparable with the published matrix or with other smoke runs. The reference host has to run the timed matrix without `--smoke` for a published result.

| System | Version | Setup |
| --- | --- | --- |
| Precog | `fe038694239d377b246108cd61893781f69156fc` (`main`), Go client `41d65a615110` | Three nodes, two stable copies, `flush_delay_ms=0`. Client lz4 batch compression on (its default); a second run with it off. [Commit](https://github.com/aperiodic-io/precog/commit/fe038694239d377b246108cd61893781f69156fc) |
| Redpanda | v26.3.1, `redpandadata/redpanda@sha256:260532f7…` | RF3, acks all, fsync on. |
| s2-lite | 0.52.0, `ghcr.io/s2-streamstore/s2@sha256:8bd9d986…` | One server on node 0; SlateDB database and WAL in a bucket on Silo. WAL flush interval 5 ms. |
| Silo | RELEASE.2026-11-12, `pgsty/silo@sha256:c20d1123…` | Three nodes, one drive each, `EC:1`: an object write returns after two of three drives fdatasync it. |

Each cell ran three fresh clusters with 30 s warmup and 90 s measurement. Precog, Redpanda and s2-lite ran interleaved in one matrix per profile; uncompressed Precog ran afterwards in the same sitting. Benchmark revision `535fa4f379618f5031e4feb0b8770d0dc1910427`.

[Paced](paced/summary.md) · [Burst](burst/summary.md) · [Deltas](deltas/summary.md) · Uncompressed Precog: [paced](precog-uncompressed/paced/summary.md), [burst](precog-uncompressed/burst/summary.md), [deltas](precog-uncompressed/deltas/summary.md) · [Broker settings](../../../docs/brokers.md)

## Session capacity (`agent-paced-v1`)

Medians of valid runs; latency counts from each record's scheduled time.

| Sessions | Events/s | Precog lz4 p50 / p99 ms | Precog raw p50 / p99 ms | Redpanda p50 / p99 ms | s2-lite p50 / p99 ms |
| ---: | ---: | --- | --- | --- | --- |
| 2,000 | 227 | 1.90 / 4.57 | 1.80 / 5.69 | 2.08 / 5.55 | 212 / 929 |
| 10,000 | 1,175 | 1.62 / 7.36 | 1.52 / 12.03 | 2.15 / 8.68 | 215 / 1,158 (2 of 3 valid) |
| 25,000 | 2,938 | 1.63 / 18.68 | 1.70 / 27.07 | 3.51 / 14.19 | none valid |
| 50,000 | 5,869 | none valid | 2.51 / 36.57 (1 of 3 valid) | 7.45 / 28.51 | none valid |

| Sessions | Precog lz4 / raw / Redpanda cluster µs per event | Precog lz4 / raw / Redpanda max node MiB |
| ---: | --- | --- |
| 2,000 | 959 / 955 / 1,266 | 172 / 203 / 531 |
| 10,000 | 665 / 649 / 900 | 341 / 533 / 770 |
| 25,000 | 427 / 428 / 544 | 609 / 1,078 / 1,223 |

- Compression lowered Precog's p99 by 20–39% and its peak node memory by up to 44%, at no measurable cluster CPU cost.
- Precog had the lowest median at every size and the lowest p99 at 2,000 and 10,000 sessions. Redpanda had the lower p99 at 25,000 and was the only system with all 50,000-session runs valid.
- At 50,000 sessions the load generator, not the broker, fell behind in five of six Precog runs: driver lag p99 was 4.5–6.0 ms against the 5 ms guard, with the client using 0.93–1.04 cores on CPUs shared with the brokers. Compression added about 0.08 client cores. The cell needs a host with pinned client CPUs to settle.
- s2-lite missed the 50 ms target at every size. Its CPU was mostly idle; each append waits for a SlateDB WAL write to Silo, and on this host small Silo PUTs take about 6 ms at the median and 90–310 ms at p90 and above. At 25,000 and 50,000 sessions every one of the 1,024 append lanes was waiting on s2-lite, which the runner reports as client-limited; the cause there is broker latency, not client CPU.

## Burst and deltas

| Profile | Sessions | Precog lz4 p99 ms | Precog raw p99 ms | Redpanda p99 ms | s2-lite p99 ms | Records/append (Precog, s2-lite) |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| `agent-burst-v1` | 10,000 | 13.34 | 17.37 | 14.58 | 963 | 1.16, 1.22 (native) |
| `agent-deltas-v1` (hypothetical) | 200 | 15.43 | 19.73 | 10.45 | none valid | — |

Redpanda writes burst groups one record at a time. All three s2-lite deltas runs had p99 of 1.25–1.52 s and a driver lag p99 of 8.1–8.6 ms with no lane waits, so the guard rejected them as well.

## Reproduce

Use Go 1.26.2, Rust 1.97.0 and Docker. Drop `--smoke` on a host with cgroup v2 and enough CPUs to pin each node and the client.

```sh
git switch --detach 535fa4f379618f5031e4feb0b8770d0dc1910427
go build -trimpath -buildvcs=false -o bin/agent-bench ./cmd/agent-bench
git clone https://github.com/aperiodic-io/precog.git ../precog-source
precog_rev=fe038694239d377b246108cd61893781f69156fc
git -C ../precog-source switch --detach "$precog_rev"
(cd ../precog-source && cargo build --release --locked -p precog-cluster --bin precog-node)
run="--smoke --warmup 30 --duration 90 --timeout 900 --precog-binary ../precog-source/target/release/precog-node --precog-revision $precog_rev"
out=results/local/timed-smoke-2026-12-01
for v in on off; do
  if [ $v = on ]; then brokers="precog redpanda s2lite"; dir=$out; else brokers=precog; dir=$out/precog-uncompressed; fi
  python3 orchestration/matrix.py --out $dir/paced --repetitions 3 --profile agent-paced-v1 \
    --sessions 2000 10000 25000 50000 --brokers $brokers -- $run --precog-compression $v
  python3 orchestration/matrix.py --out $dir/burst --repetitions 3 --profile agent-burst-v1 \
    --sessions 10000 --brokers $brokers -- $run --precog-compression $v
  python3 orchestration/matrix.py --out $dir/deltas --repetitions 3 --profile agent-deltas-v1 \
    --sessions 200 --brokers $brokers -- $run --precog-compression $v
done
```

Redpanda's data directory needs `fs.aio-max-nr` of at least 1,048,576 on a small host. Each profile directory holds the summary, the plan and `raw-runs.tar.gz` with every run's JSON; `SHA256SUMS` covers the archive.
