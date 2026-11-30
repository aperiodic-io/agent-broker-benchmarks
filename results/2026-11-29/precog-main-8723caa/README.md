# Precog main refresh

The refresh pins Precog `8723caa370e5a27eef68a719ea519cbb79191b63`, the upstream `main` revision at the start of the run. It repeats the four cardinalities with three fresh clusters each. The comparison uses these Precog runs and the original external-broker results. [Precog revision](https://github.com/aperiodic-io/precog/commit/8723caa370e5a27eef68a719ea519cbb79191b63)

[Broker comparison](../summary-current-precog.md) · [Precog-only results](summary.md) · [Raw runs](raw-runs.tar.gz) · [Audit](audit.json) · [Previous Precog refresh](../precog-main/README.md)

## Changes from the previous Precog refresh

| Streams | Events/s, previous → latest | Latest events/s per stream | ACK p99 (ms), previous → latest | Steady anonymous (MiB), previous → latest | Peak cgroup charge (MiB), previous → latest |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 100 | 19,730 → 19,011 | 190.11 | 18.79 → 13.68 | 116 → 109 | 493 → 488 |
| 1,000 | 18,800 → 16,787 | 16.79 | 32.23 → 30.31 | 119 → 115 | 529 → 524 |
| 10,000 | 14,213 → 14,775 | 1.48 | 54.70 → 34.13 | 169 → 168 | 723 → 715 |
| 50,000 | 10,422 → 12,003 | 0.24 | 120.13 → 51.95 | 369 → 446 | 2,793 → 2,415 |

Appends/s per stream is the rate each stream received. A busy real coding-agent session writes 0.2–0.3 events/s, so the 100-stream row, at roughly 600–950 times that rate, is a history-depth and saturation test, not 100 agents. Only the 50,000-stream row offers a realistic per-session rate. [Session capacity at measured timing](../../docs/workload.md#agent-paced-v1)

All 12 runs passed the audit. The minimum sampled free space was 32.89 GiB.

At 50,000 streams, median throughput rose 15.2% and p99 ACK latency fell
56.8%. Steady anonymous memory rose 20.9% and peak cgroup charge fell
13.5%. At 1,000 streams, throughput fell 10.7%. P99 ACK latency fell at
all four cardinalities. Against the archived broker medians, Precog leads
through 10,000 streams and follows Pulsar and Redpanda at 50,000.

Each run used three nodes with two pinned logical CPUs, 8 GiB RAM and swap disabled per node. The workload keeps one writer per stream, waits for two stable copies with `flush_delay_ms=0`, and verifies sampled payloads after timing. Memory figures in the table use the highest node in each run, then take the median of the three runs. Charged memory includes filesystem cache.

The refresh exercises the current append path, including changes such as allocation-free lookup of a stream’s class and moving sealed-segment absorption off the async runtime. Its aggregate results do not isolate the impact of individual fixes. The workload has zero live followers, so it does not exercise the new multi-stream feed. [Stream class lookup](https://github.com/aperiodic-io/precog/pull/263) · [Sealed-segment absorption](https://github.com/aperiodic-io/precog/pull/257) · [Multi-stream feed](https://github.com/aperiodic-io/precog/pull/294)

## Reproduce

Check out benchmark revision `0a276ce9e56b9c443db4fce508d21879929994e9` and use Go 1.26.2, Rust 1.97.0, Linux with cgroup v2, and a local Docker daemon. The measured host used ext4. The runner keeps at least 8 GiB free during timed runs and cleans up the temporary data.

```sh
mkdir -p bin
go build -trimpath -buildvcs=false -mod=readonly -o bin/agent-bench ./cmd/agent-bench
git clone https://github.com/aperiodic-io/precog.git ../precog-source
rev=8723caa370e5a27eef68a719ea519cbb79191b63
git -C ../precog-source switch --detach "$rev"
(cd ../precog-source && cargo build --release --locked -p precog-cluster --bin precog-node)
python3 orchestration/matrix.py --out results/local/precog-main-8723caa \
  --brokers precog --repetitions 3 -- \
  --driver "$PWD/bin/agent-bench" \
  --precog-binary "$PWD/../precog-source/target/release/precog-node" \
  --precog-revision "$rev" --timeout 5400
python3 orchestration/audit.py results/local/precog-main-8723caa
```

Verify the published archive and rerun the audit from the benchmark repository.

```sh
release="$PWD/results/2026-11-29/precog-main-8723caa"
(cd "$release" && sha256sum -c SHA256SUMS)
raw=$(mktemp -d)
tar -xzf "$release/raw-runs.tar.gz" -C "$raw"
python3 orchestration/audit.py "$raw"
```

The comparison is built by taking the external rows from [the original campaign](../summary.json) and the four Precog rows from [this refresh](summary.json). Both campaigns use the same seed, workload and resource limits. The newer benchmark runner and driver preserve the timed Precog workload and record additional information on failed readbacks.
