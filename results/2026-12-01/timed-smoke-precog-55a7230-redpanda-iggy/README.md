# Precog, Redpanda and Iggy at measured agent timing (smoke run)

**Smoke run, not a publishable result.** Brokers were unpinned and shared four logical CPUs with the load generator on a cgroup v1 host, with a 4.5 GiB, two-CPU quota per node. The audit rejects these rows. They compare the three systems on one host in one sitting; they are not comparable with the published matrix or with other smoke runs, including the [earlier run the same day](../timed-smoke-precog-redpanda-s2lite/README.md). The reference host has to run the timed matrix without `--smoke` for a published result.

| System | Version | Setup |
| --- | --- | --- |
| Precog | `55a7230b377a4af3be4292c726683d49a350fdf8` (`main`), Go client `1f6aa901ccae` | Three nodes, two stable copies, `flush_delay_ms=0`, client lz4 batch compression on (its default). [Commit](https://github.com/aperiodic-io/precog/commit/55a7230b377a4af3be4292c726683d49a350fdf8) |
| Redpanda | v26.3.1, `redpandadata/redpanda@sha256:260532f7…` | RF3, acks all, fsync on. |
| Apache Iggy | 0.9.0 server and Go SDK, `apache/iggy@sha256:b35fc284…` | Three-node VSR, topic durability persisted. 0.10.0 has since been released; it is not qualified here. |

Each cell ran three fresh clusters with 30 s warmup and 90 s measurement, all three systems interleaved in one matrix per profile. Benchmark revision `6c870a5879f0d360da628ae2a08439f13e8b63e2`.

[Paced](paced/summary.md) · [Burst](burst/summary.md) · [Deltas](deltas/summary.md) · [Broker settings](../../../docs/brokers.md)

## Session capacity (`agent-paced-v1`)

Medians of valid runs; latency counts from each record's scheduled time.

| Sessions | Events/s | Precog p50 / p99 ms | Redpanda p50 / p99 ms | Iggy p50 / p99 ms |
| ---: | ---: | --- | --- | --- |
| 2,000 | 227 | 1.60 / 3.60 | 1.82 / 4.87 | 2.79 / 12.55 |
| 10,000 | 1,175 | 1.40 / 6.73 | 1.73 / 6.31 | 4.21 / 24.05 |
| 25,000 | 2,938 | 1.27 / 15.43 | 2.83 / 14.84 | 9.99 / 283.38 (2 of 3 valid) |
| 50,000 | 5,869 | 2.02 / 27.07 | 5.36 / 23.92 | none valid |

| Sessions | Precog / Redpanda / Iggy cluster µs per event | Precog / Redpanda / Iggy max node MiB |
| ---: | --- | --- |
| 2,000 | 825 / 1,114 / 1,671 | 173 / 531 / 531 |
| 10,000 | 599 / 770 / 1,181 | 330 / 779 / 1,885 |
| 25,000 | 389 / 532 / 718 | 581 / 1,226 / 3,554 |
| 50,000 | 253 / 294 / — | 1,019 / 1,955 / — |

- Precog and Redpanda both served all 50,000 sessions within the 50 ms target in every run, so the sweep did not find either one's capacity. This is the first sitting in which every Precog run at 50,000 sessions kept the driver within its lag guard.
- Precog had the lower median at every size and the lower p99 at 2,000 sessions; Redpanda had a lower p99 by 0.4–3.2 ms at 10,000 to 50,000 sessions. Precog used 14–27% less cluster CPU per event and 33–52% of Redpanda's peak node memory.
- Iggy served 10,000 sessions. At 25,000 its valid runs had p99 of 283 ms and one run's driver fell behind; the summary names the client-limited run as the limit, but the valid runs already miss the target. At 50,000 one run fell behind with 61,946 lane waits behind slow appends and two failed with an append that missed its 30 s deadline.

## Burst and deltas

| Profile | Sessions | Precog p99 ms | Redpanda p99 ms | Iggy p99 ms | Precog records/append |
| --- | ---: | ---: | ---: | ---: | --- |
| `agent-burst-v1` | 10,000 | 11.96 | 13.01 | 27.20 | 1.16 (native) |
| `agent-deltas-v1` (hypothetical) | 200 | 8.04 | 8.34 | 105.12 | — |

Redpanda and Iggy write burst groups one record at a time.

## Reproduce

Use Go 1.26.2, Rust 1.97.0 and Docker. Drop `--smoke` on a host with cgroup v2 and enough CPUs to pin each node and the client.

```sh
git switch --detach 6c870a5879f0d360da628ae2a08439f13e8b63e2
go build -trimpath -buildvcs=false -o bin/agent-bench ./cmd/agent-bench
git clone https://github.com/aperiodic-io/precog.git ../precog-source
precog_rev=55a7230b377a4af3be4292c726683d49a350fdf8
git -C ../precog-source switch --detach "$precog_rev"
(cd ../precog-source && cargo build --release --locked -p precog-cluster --bin precog-node)
run="--smoke --warmup 30 --duration 90 --timeout 900 --precog-binary ../precog-source/target/release/precog-node --precog-revision $precog_rev"
out=results/local/timed-smoke-2026-12-01-b
brokers="precog redpanda iggy"
python3 orchestration/matrix.py --out $out/paced --repetitions 3 --profile agent-paced-v1 \
  --sessions 2000 10000 25000 50000 --brokers $brokers -- $run
python3 orchestration/matrix.py --out $out/burst --repetitions 3 --profile agent-burst-v1 \
  --sessions 10000 --brokers $brokers -- $run
python3 orchestration/matrix.py --out $out/deltas --repetitions 3 --profile agent-deltas-v1 \
  --sessions 200 --brokers $brokers -- $run
```

Redpanda's data directory needs `fs.aio-max-nr` of at least 1,048,576 on a small host. Each profile directory holds the summary, the plan and `raw-runs.tar.gz` with every run's JSON; `SHA256SUMS` covers the archive.
