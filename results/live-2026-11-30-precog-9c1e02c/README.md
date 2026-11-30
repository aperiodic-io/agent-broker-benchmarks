# Precog main retest

Precog ran at `9c1e02c364789d40ee4c5a84656c332afa59eb59`, pinned from upstream `main` for the retest. The benchmark uses the same client binary, seed, payloads and schedule as the [previous Precog retest](../live-2026-11-30-precog-f024e98/README.md). The external-broker measurements are from November 29. [Precog commit](https://github.com/aperiodic-io/precog/commit/9c1e02c364789d40ee4c5a84656c332afa59eb59)

[Live broker comparison](comparison.md) · [Two-subscriber results](followers-2/summary.md) · [Zero-subscriber control](followers-0/summary.md)

## Throughput and latency

Each row reports the median of three fresh clusters per configuration. Subscriber latency uses the worse p99 across the two readers per run. The first cohort ran with two live subscribers per stream and the second ran with zero subscribers on the same Precog binary.

| Streams | Previous live appends/s | Latest live appends/s | Latest zero-subscriber appends/s | Live ACK p99 (ms) | Zero-subscriber ACK p99 (ms) | Subscriber p99 (ms) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 100 | 12,856 | 13,592 | 14,486 | 16.20 | 17.15 | 22.71 |
| 1,000 | 11,676 | 12,232 | 16,588 | 36.43 | 23.46 | 55.38 |
| 10,000 | 10,608 | 10,472 | 13,569 | 49.07 | 40.04 | 55.12 |
| 50,000 | 8,177 | 8,310 | 12,224 | 66.02 | 48.66 | 82.72 |

At 50,000 streams, the live median rose 1.6% over the prior build, with overlapping throughput ranges. Subscriber p99 rose from 78.98 ms to 82.72 ms. Adding two subscribers on the new build reduced median throughput by 32.0%. Precog placed fifth in the updated live comparison by throughput.

The zero-subscriber 10,000-stream runs ranged from 11,358 to 15,220 appends/s. The raw records include host pressure samples alongside those runs.

## Per-node memory

The table takes the highest node per run, then the median across runs. Peak cgroup charge includes filesystem cache.

| Streams | Previous live peak (MiB) | Latest live peak (MiB) | Latest zero-subscriber peak (MiB) | Latest live steady anonymous (MiB) | Latest zero-subscriber steady anonymous (MiB) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 100 | 515 | 515 | 500 | 112 | 109 |
| 1,000 | 525 | 527 | 524 | 118 | 114 |
| 10,000 | 737 | 737 | 718 | 188 | 164 |
| 50,000 | 2,865 | 2,827 | 2,794 | 523 | 438 |

All 24 runs passed the audit. Each run used three nodes with two pinned logical CPUs, 8 GiB memory and zero swap per node. Producer ACKs required two durable copies with `flush_delay_ms=0`. Both live subscribers verified every event in their stream histories. Minimum sampled free disk space was 26.57 GiB. The two configurations ran sequentially on one host.

## Reproduce

Build the benchmark at `0a6b548f07578e8af5afd8950e885d48bfbf70e1` using Go 1.26.2. Build Precog using Rust 1.97.0 on Linux with Docker and cgroup v2.

```sh
mkdir -p bin
go build -trimpath -buildvcs=false -mod=readonly -o bin/agent-bench ./cmd/agent-bench
git clone https://github.com/aperiodic-io/precog.git ../precog-source
rev=9c1e02c364789d40ee4c5a84656c332afa59eb59
git -C ../precog-source switch --detach "$rev"
(cd ../precog-source && cargo build --release --locked -p precog-cluster --bin precog-node)
for followers in 2 0; do
  out="results/local/precog-9c1e02c-followers-$followers"
  python3 orchestration/matrix.py --out "$out" --brokers precog --repetitions 3 -- \
    --followers "$followers" --precog-binary ../precog-source/target/release/precog-node \
    --precog-revision "$rev" --timeout 5400
  python3 orchestration/audit.py "$out"
done
```

Each results folder contains the schedule, audit and raw evidence archive. Verify its integrity with `sha256sum -c SHA256SUMS`, extract the archive into a fresh directory and run `python3 orchestration/audit.py` against that directory.
