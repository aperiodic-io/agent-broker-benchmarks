# Methodology

## Durability contract

A counted event requires a client-observed successful acknowledgment after its bytes
are recoverable from stable storage on at least two of three broker nodes. Document each
provider's barrier and pin the server, client, and configuration. A process kill can
exercise restart and recovery, while a successful SIGKILL test alone cannot distinguish
stable storage from the OS page cache. A replicated, cached completion therefore requires
its own row outside this benchmark's durable matrix.

The local deployments share one physical host and backing device. The quorum contract
describes the broker's configured completion semantics. Real failure-domain independence
requires a multi-host replication of the experiment. A primary plus two Redis replicas
is a three-node replication group and should be described literally.

## Work unit

Each run provisions exactly the chosen logical cardinality, writes two priming records
to each stream, then records a fixed number of measured appends to **every** stream. A
stream is a stable key or subject on shared broker storage where that mapping is native,
or a dedicated object where needed for the supported contract. Report physical layout
and provisioning overhead separately. The 50k case has 50k valid stream histories with
one writer per stream. The driver multiplexes their writes with up to 128 requests in
flight. It does not create 50k sockets or claim 50k unacknowledged requests.

The primary workload is saturated closed-loop durable ingestion with zero subscribers.
The transport and storage systems can group commits across independent streams.
Payload compression is disabled where supported. The same seeded event bytes are sent
on every broker for the same cardinality, round count, and seed. The generator never
uses a broker's own wire-specific compression or context codec for this baseline.
A full episode uses 14 records. Complete episodes repeat until at least 100,000
records are measured, with one full episode minimum for every stream.

## Measurements

Report events/s and logical payload MiB/s over the full measurement window. A single
failed append invalidates the case. The Go driver records p50, p95, p99, p99.9 and max
ack latency. Latency begins when the producer calls the adapter after payload generation.
Throughput includes generation, normal client processing and draining requests.

Linux cgroup v2 sampling records per-node CPU, anonymous memory, file cache, charged
memory, kernel peak charged memory and OOM counts. Each node has a dedicated two-CPU
cpuset, a two-CPU quota, 8 GiB memory and no swap. Client CPUs are separate. Charged
memory includes page cache. Peak covers startup through the end of the timed phase.
The steady memory estimate uses the median of samples from the second half of the
timed phase. Publish elapsed time, event counts, payload sizes, CPU
and memory snapshots, runtime environment and all unsuccessful cells. Never use an
OOM-truncated or storage-budget-truncated result as throughput data.

The runner captures host CPU, I/O and memory pressure around each run. The broker
and client cpusets do not reserve those cores against unrelated host work. Use an
otherwise idle machine for comparisons and retain the pressure data with the results.

## Readback and scope

After timing, the driver verifies regenerated payload bytes. Precog replays all
events on evenly spaced sampled streams. JetStream checks total messages and the
first and last messages by sampled subject. Redis and Valkey check sampled stream
lengths and the first and last payload. Kafka, Redpanda, Iggy and Pulsar sample
partition tails. RobustMQ scans the full log and checks each stream's regenerated
payloads and sequence order. This distinguishes unused offsets from duplicate
or missing records. RabbitMQ checks total queue depth and samples queue heads.
Artemis samples queue heads on the source and both mirror targets. These checks
exercise the live API. They run outside the measured interval.
When timed ingestion finishes but readback fails, the result retains the observed
metrics and the verification error. The summaries exclude those rates.

Kafka, Redpanda, Iggy, RobustMQ and Pulsar share twelve physical partitions keyed
by the logical stream identifier. RabbitMQ and Artemis use twelve keyed queue
buckets. Those layouts model shared durable ingress. Redis and Valkey store one
stream key per session. JetStream provides per-subject lookup on one file-backed
stream. Precog provides native per-session replay. Keep these API differences
with the timing results when choosing a system for independent agent streams.
