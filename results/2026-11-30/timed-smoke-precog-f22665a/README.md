# Precog and Redpanda at measured agent timing (smoke run)

**Smoke run, not a publishable result.** Brokers were unpinned and shared four logical CPUs with the load generator on a cgroup v1 host, with a 4.5 GiB, two-CPU quota per node. The audit rejects these rows. They compare Precog with Redpanda on one host in one sitting; they are not comparable with the published matrix or with other smoke runs. The reference host has to run the timed matrix without `--smoke` for a published result.

Precog ran at `f22665a093d4b1b20c2ffad16fe88b4c804152e9`, upstream `main` when this retest started, which builds `precog-node` with mimalloc. Redpanda ran the pinned image `redpandadata/redpanda@sha256:9a47c1f8…`. Both brokers ran interleaved in the same matrix, three fresh clusters per cell, with 30 s warmup and 90 s measurement. Acknowledgment required stable storage on two of three nodes, as for every broker. [Precog commit](https://github.com/aperiodic-io/precog/commit/f22665a093d4b1b20c2ffad16fe88b4c804152e9)

[Paced summary](paced/summary.md) · [Burst summary](burst/summary.md) · [Deltas summary](deltas/summary.md) · [Profiles](../../docs/workload.md#measured-session-timing)

## Session capacity (`agent-paced-v1`)

Latency counts from each record's scheduled time. Each row is the median of three runs; all 24 runs passed with zero failed appends and driver lag p99 under 5 ms.

| Sessions | Events/s | Precog p50 / p99 ms | Redpanda p50 / p99 ms | Precog / Redpanda cluster µs per event | Precog / Redpanda max node MiB |
| ---: | ---: | --- | --- | --- | --- |
| 2,000 | 227 | 1.56 / 4.31 | 1.67 / 4.01 | 751 / 1,019 | 129 / 557 |
| 10,000 | 1,175 | 1.31 / 5.42 | 1.51 / 6.01 | 531 / 734 | 427 / 805 |
| 25,000 | 2,938 | 1.47 / 9.67 | 1.95 / 11.24 | 375 / 508 | 958 / 1,271 |
| 50,000 | 5,869 | 2.04 / 32.96 | 4.54 / 24.18 | 225 / 296 | 1,846 / 2,031 |

Both brokers served all 50,000 sessions within the 50 ms target, so the sweep did not find either one's capacity. Precog had the lower median at every size and the lower p99 at 10,000 and 25,000 sessions; Redpanda had the lower p99 at 50,000. Precog used 24–29% less cluster CPU per event and less memory at every size. At 50,000 sessions Precog's client used 0.79 cores against Redpanda's 0.56, which on shared CPUs takes time from the brokers.

## Burst and deltas

| Profile | Sessions | Precog p99 ms | Redpanda p99 ms | Precog records/append | Precog / Redpanda cluster µs per event |
| --- | ---: | ---: | ---: | ---: | --- |
| `agent-burst-v1` | 10,000 | 11.50 | 12.22 | 1.16 (native) | 483 / 745 |
| `agent-deltas-v1` (hypothetical) | 200 | 6.47 | 17.76 | 1.00 | 404 / 598 |

Redpanda has no native batch in this benchmark and wrote burst groups one record at a time. Precog's append p99 from the call was 3.71 ms against Redpanda's 5.19 ms in the burst profile.

## Compared with the 11-broker smoke campaign

The earlier campaign ran Precog `9c1e02c` once per cell on the same machine. Redpanda's p99 at 50,000 sessions fell from 77.9 ms there to 24.2 ms here with the same image, so host conditions differed between the two sittings and the earlier numbers should not be set beside these. Within this sitting, the brokers saw the same conditions.

## Reproduce

Use benchmark revision `c5abf3bb4f26936806479feb7441b8d015789139`, Go 1.26.2, Rust 1.97.0 and Docker. Drop `--smoke` on a host with cgroup v2 and enough CPUs to pin each node and the client.

```sh
git clone https://github.com/aperiodic-io/precog.git ../precog-source
precog_rev=f22665a093d4b1b20c2ffad16fe88b4c804152e9
git -C ../precog-source switch --detach "$precog_rev"
(cd ../precog-source && cargo build --release --locked -p precog-cluster --bin precog-node)
run="--smoke --warmup 30 --duration 90 --timeout 900 --precog-binary ../precog-source/target/release/precog-node --precog-revision $precog_rev"
out=results/local/timed-smoke-precog-f22665a
python3 orchestration/matrix.py --out $out/paced --repetitions 3 --profile agent-paced-v1 \
  --sessions 2000 10000 25000 50000 --brokers precog redpanda -- $run
python3 orchestration/matrix.py --out $out/burst --repetitions 3 --profile agent-burst-v1 \
  --sessions 10000 --brokers precog redpanda -- $run
python3 orchestration/matrix.py --out $out/deltas --repetitions 3 --profile agent-deltas-v1 \
  --sessions 200 --brokers precog redpanda -- $run
```

Each profile directory holds the summary, the plan and `raw-runs.tar.gz` with every run's JSON; `SHA256SUMS` covers the archive.
