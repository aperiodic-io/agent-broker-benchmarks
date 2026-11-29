# Three-node durable ingestion campaign

The campaign completed 132 attempts, with three fresh clusters per broker and
stream count. Precog plus nine external systems passed all 12 attempts each.
RobustMQ passed two attempts and failed ten endpoint readback checks. Its two
individual results remain in the evidence and are excluded from rankings.

[Latest comparison with Precog main](summary-current-precog.md) ·
[Original throughput, latency, CPU and memory table](summary.md) · [JSON medians and ranges](summary.json) ·
[Raw runs and logs](raw-runs.tar.gz) · [Audit findings](audit.json)

The reference server was Precog `f96ff205e40861819e073a52d857caa48842a544`,
the upstream `main` revision when the campaign started. The runner and driver
were built from benchmark revision `28d5497e1bc5d8e326ee98d0b801282ec5d39a78`.
The [latest Precog main refresh](precog-main-8723caa/README.md) repeats all
twelve reference cells at upstream revision
`8723caa370e5a27eef68a719ea519cbb79191b63`. The [previous refresh](precog-main/README.md)
and its [comparison](precog-main/comparison.md) preserve the results at
`d1c5957461ba419697adfc4cc5dd2418e974ea8c`.

## What the previous comparison showed

- With the refreshed reference, Precog led the measured setups at 100 and 1,000
  logical streams at 19,730 and 18,800 events/s. At 10,000, Precog and Redpanda had overlapping throughput
  ranges. Redpanda had lower p99 acknowledgment latency in that cell.
- At 50,000, Pulsar reached 16,054 events/s, Redpanda 14,131, Artemis 10,854,
  Precog 10,422 and JetStream 10,241. JetStream and Precog had overlapping
  throughput ranges. Their p99 ACK latency medians were 34.49 ms and 120.13 ms.
  Pulsar, Redpanda and Iggy share fixed physical partitions. Precog offers native
  per-stream reads, and JetStream can address each stream by subject.
- JetStream had the lowest 50,000-stream anonymous memory in the highest
  node per run at 176 MiB. At that size, the corresponding Precog value was
  369 MiB. Their charged-memory peaks were about 2.15 and 2.73 GiB respectively,
  including filesystem cache. Across all valid runs, the highest per-node
  peak was 5.57 GiB.

Every measured cluster was local to the same 16-CPU AMD EPYC-Rome VM.
Each broker node was pinned to two logical CPUs and capped at 8 GiB with swap
disabled. The runner recorded cgroup data per node. The minimum sampled free
space in valid runs was 15.30 GiB, and free space after each cleanup stayed
above 26.77 GiB. The maximum observed memory charge and disk figures come from
the raw runs. Local loopback and private Docker bridges are part of the respective
deployments. The workload uses saturated writes from one writer per stream and
zero live followers. Replication roles, storage barriers and API mappings differ.
[Methodology](../../docs/methodology.md) · [Broker qualification](../../docs/brokers.md)

## RobustMQ

The official image ran on three nodes with synchronous ext4 inodes, a minimum ISR
of two and Kafka `acks=all`. Ten attempts reached the readback check after timed
ingestion. The sum of the twelve log end offsets was higher than the expected number
of records by 1–250. At 50,000 streams the three observed excesses were 161, 206 and
250. An end offset by itself cannot distinguish unused offsets from extra records.
The raw files record each failed check and its broker logs.

A full 10,000-stream diagnostic replay subsequently found 22 duplicate records
and all 160,000 expected events. No offsets were unused. A separate attempt
with client replay disabled stopped on a producer error before completing the workload.
[Replay investigation](robustmq/README.md)

## Reproduce and audit

Check out benchmark revision `28d5497e1bc5d8e326ee98d0b801282ec5d39a78`.
Use the same broker ordering and three repetitions shown in the project README.
Build Precog at `f96ff205e40861819e073a52d857caa48842a544` from the
`precog-mesh` package and pass `--timeout 5400` to the runner. A new matrix directory
on a local Linux amd64 machine with Docker, cgroup v2 and ext4 data storage will
recreate all seeds and configs. Broker binaries and image digests are pinned.

```sh
results="$PWD/results/2026-11-29"
(cd "$results" && sha256sum -c SHA256SUMS)
raw=$(mktemp -d)
tar -xzf "$results/raw-runs.tar.gz" -C "$raw"
audit_status=0
python3 orchestration/audit.py "$raw" || audit_status=$?
rm -r -- "$raw"
test "$audit_status" -eq 1
```

The audit exits with status 1 for the ten RobustMQ findings. Its expected output
is checked into this directory.
