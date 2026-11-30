# Latest Precog live-subscriber retest

Precog ran at `f024e985eccecd7ff447ebd70f5eb460fde8d9c7`, upstream `main` when this retest started. The retest uses the same benchmark binary and event bytes as the [original live campaign](../live-2026-11-29/README.md). It ran three fresh clusters at each of four stream counts, first with two live subscribers and then with zero. The same Precog executable served both workloads. The updated comparison retains the original external-broker measurements. [Precog commit](https://github.com/aperiodic-io/precog/commit/f024e985eccecd7ff447ebd70f5eb460fde8d9c7)

[Updated live broker comparison](comparison.md) · [Two-subscriber results](followers-2/summary.md) · [Zero-subscriber control](followers-0/summary.md)

## Throughput and latency

Each row reports the median of three runs. The subscriber column takes the worse p99 across the two readers per run.

| Streams | Previous live appends/s | Latest live appends/s | Latest zero-subscriber appends/s | Zero-subscriber appends/s per stream | Latest live ACK p99 (ms) | Latest zero-subscriber ACK p99 (ms) | Latest subscriber p99 (ms) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 100 | 13,195 | 12,856 | 18,858 | 188.58 | 21.00 | 13.52 | 40.52 |
| 1,000 | 11,320 | 11,676 | 17,215 | 17.22 | 39.02 | 26.64 | 47.46 |
| 10,000 | 10,352 | 10,608 | 15,064 | 1.51 | 50.46 | 33.13 | 59.74 |
| 50,000 | 8,063 | 8,177 | 12,025 | 0.24 | 65.28 | 48.94 | 78.98 |

Appends/s per stream is the rate each stream received. A busy real coding-agent session writes 0.2–0.3 events/s, so the 100-stream row, at roughly 600–900 times that rate, is a history-depth and saturation test, not 100 agents. Only the 50,000-stream row offers a realistic per-session rate. [Session capacity at measured timing](../../docs/workload.md#agent-paced-v1)

All 24 Precog runs passed the audit. At 50,000 streams the live median rose
1.4% compared with the previous build. With this same build, two subscribers
reduced measured append throughput by 30–32% across the four cardinalities.
At 50,000 streams, Precog placed fifth by throughput in the updated live
comparison, behind Redpanda, Pulsar, Artemis and JetStream.

## Per-node memory

Peak cgroup charge includes filesystem cache. For each run, the table takes the highest node, then reports the median across runs. The raw summaries also include steady cgroup charge and CPU use.

| Streams | Previous live peak (MiB) | Latest live peak (MiB) | Latest zero-subscriber peak (MiB) | Latest live steady anonymous (MiB) | Latest zero-subscriber steady anonymous (MiB) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 100 | 519 | 515 | 492 | 113 | 110 |
| 1,000 | 528 | 525 | 527 | 117 | 116 |
| 10,000 | 738 | 737 | 714 | 189 | 167 |
| 50,000 | 2,900 | 2,865 | 2,823 | 528 | 434 |

Each cluster had three nodes with two pinned logical CPUs, 8 GiB RAM and zero swap per node. Publisher acknowledgments required two stable copies with `flush_delay_ms=0`. Both readers had to complete priming before timed publishing in the live runs, then verify all timed deliveries. Minimum sampled free space was 30.73 GiB. The cohorts ran sequentially on one host. The matched comparison includes the cost of both server and subscriber client work.

The newer build includes changes to how a live feed finds the writer logs with new records and how the store finds a log by ID. The retest measures the combined build. [Live-feed lookup](https://github.com/aperiodic-io/precog/pull/255) · [Store log lookup](https://github.com/aperiodic-io/precog/pull/344)

## Reproduce

Use benchmark revision `0a6b548f07578e8af5afd8950e885d48bfbf70e1`, Go 1.26.2, Rust 1.97.0 and Linux with cgroup v2 and Docker.

```sh
mkdir -p bin
go build -trimpath -buildvcs=false -mod=readonly -o bin/agent-bench ./cmd/agent-bench
git clone https://github.com/aperiodic-io/precog.git ../precog-source
precog_rev=f024e985eccecd7ff447ebd70f5eb460fde8d9c7
git -C ../precog-source switch --detach "$precog_rev"
(cd ../precog-source && cargo build --release --locked -p precog-cluster --bin precog-node)
for followers in 2 0; do
  out="results/local/precog-f024e98-followers-$followers"
  python3 orchestration/matrix.py --out "$out" --brokers precog --repetitions 3 -- \
    --followers "$followers" --precog-binary ../precog-source/target/release/precog-node \
    --precog-revision "$precog_rev" --timeout 5400
  python3 orchestration/audit.py "$out"
done
```

Each results folder includes a plan, audit, summary, complete raw archive and its checksum. Verify with `sha256sum -c SHA256SUMS`, extract the archive into a new directory, then run `python3 orchestration/audit.py` on that directory from the benchmark checkout.
