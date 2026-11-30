# Durable agent streams with two live subscribers

[Latest Precog retest and updated comparison](../live-2026-11-30-precog-f024e98/README.md)

This campaign attempted all 132 cases across 11 brokers and four stream counts.
119 attempts passed the audit. Every counted attempt verified both live
subscribers' complete payload sequences, two stable copies per publisher ACK,
and enforced two CPU cores, 8 GiB RAM and zero swap per broker node. The lowest
sampled free space during valid runs was 26.20 GiB.

[Throughput, latency, CPU and memory](summary.md) · [Raw attempts](raw-runs.tar.gz) ·
[Audit and failed attempts](audit.json) · [Live layouts and timing](../../docs/methodology.md#two-live-subscribers)

Each table cell shows the median and throughput range of valid attempts. Cells
with fewer than three valid attempts provide diagnostic evidence. Producer
and live subscriber metrics use separate timing boundaries. The earlier
[zero-subscriber comparison](../2026-11-29/summary-current-precog.md)
uses a different Precog revision and does not isolate subscriber overhead.

## 50,000 streams

| Broker | Valid runs | Median events/s | Producer ACK p99 (ms) | Subscriber p99 (ms) | Peak node memory (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: |
| artemis | 3 / 3 | 11,279 | 28.41 | 29.25 | 4,701 |
| iggy | 3 / 3 | 4,714 | 81.38 | 86.45 | 4,736 |
| kafka | 3 / 3 | 1,636 | 120.51 | 120.82 | 2,930 |
| nats | 3 / 3 | 10,386 | 31.32 | 52.65 | 3,094 |
| precog | 3 / 3 | 8,063 | 66.03 | 79.87 | 2,900 |
| pulsar | 3 / 3 | 13,714 | 31.01 | 37.94 | 4,281 |
| rabbitmq | 3 / 3 | 3,287 | 74.61 | 71.58 | 1,069 |
| redis | 3 / 3 | 355 | 728.84 | 1,186.20 | 4,283 |
| redpanda | 3 / 3 | 14,208 | 17.62 | 16.79 | 2,631 |
| robustmq | 0 / 3 | — | — | — | — |
| valkey | 3 / 3 | 370 | 694.28 | 922.99 | 4,298 |

Peak cgroup memory includes page cache. The subscriber latency column uses
the slower of the two subscribers’ p99 readings for each run.

## Reproduce

Build the benchmark at `0a6b548f07578e8af5afd8950e885d48bfbf70e1` with Go 1.26.2, fetch
the pinned NATS binary, and build Precog from `785baf0fc99078b6f7d7ff1f740202dbc1cd3e45`
using Rust 1.97.0.

```sh
go build -trimpath -buildvcs=false -mod=readonly -o bin/agent-bench ./cmd/agent-bench
sh orchestration/fetch-nats.sh
git clone https://github.com/aperiodic-io/precog.git ../precog-source
git -C ../precog-source switch --detach 785baf0fc99078b6f7d7ff1f740202dbc1cd3e45
(cd ../precog-source && cargo build --release --locked -p precog-cluster --bin precog-node)
python3 orchestration/matrix.py --out results/local/live --repetitions 3 \
  --brokers precog robustmq nats redpanda iggy kafka redis rabbitmq pulsar artemis valkey -- \
  --followers 2 --precog-binary ../precog-source/target/release/precog-node \
  --precog-revision 785baf0fc99078b6f7d7ff1f740202dbc1cd3e45 --timeout 5400
python3 orchestration/audit.py results/local/live
```

The audit exits with status 1 when the run has recorded failures. Check
`audit.json` for details and use `sha256sum -c SHA256SUMS` in this directory
to verify the raw archive.
