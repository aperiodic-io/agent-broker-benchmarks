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
memory includes page cache. Publish elapsed time, event counts, payload sizes, CPU
and memory snapshots, runtime environment and all unsuccessful cells. Never use an
OOM-truncated or storage-budget-truncated result as throughput data.
