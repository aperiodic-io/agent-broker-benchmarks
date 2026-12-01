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
Payload compression is disabled where supported, except for Precog. The same seeded
event bytes are sent on every broker for the same cardinality, round count, and seed.
The generator never uses a broker's own context codec. Precog's client compresses each
batch with lz4 by default, so the benchmark keeps that default (`--precog-compression on`,
recorded as `precog_compression`) and can rerun Precog with `off` to report both. The
seeded payloads compress to about 38% of their size with lz4 one record at a time, so
compression moves Precog's network and storage bytes, not the number of records.
Results before December 2026 ran Precog uncompressed.
A full episode uses 14 records. Complete episodes repeat until at least 100,000
records are measured, with one full episode minimum for every stream.

## Session capacity at measured timing

The saturated closed loop says how fast a broker drains a backlog. It does not say how
many real sessions a cluster can serve within a latency target, which is the capacity
question an operator asks. The timed profiles (`agent-paced-v1`, `agent-burst-v1` and
the hypothetical `agent-deltas-v1`, see [workload](workload.md#agent-paced-v1)) answer
it with an open loop. The durability contract, the failure rule and readback are
unchanged.

**Open loop.** Every record has a scheduled send time. A stream keeps one writer, strict
order and at most one append in flight. If a record is due while the previous append
on its stream is still in flight, it waits. Up to `-workers` appends are in flight
across all streams (default 1,024 for timed profiles), each on its own adapter
publisher, and any free one may serve any stream.

**Latency.** Scheduled-to-ack latency runs from the record's scheduled time to the
acknowledgment of the append that carries it. Waiting behind a slow append on the same
stream therefore counts against the broker, which avoids coordinated omission.
Append-to-ack latency runs from the adapter call to its acknowledgment, as in the
fixed-work driver. Both include payload generation, tens of microseconds per record.
Quantiles use a log-linear histogram with under 0.8% relative error.

**Scheduling-lag guard.** Scheduling lag is the time from when an append could start
(its group's scheduled time or the previous acknowledgment on the stream, whichever is
later) to the adapter call. It covers timer lateness, payload generation and waiting
for a free in-flight slot (`lane_waits` counts those waits). A run whose p99 lag
exceeds `-max-lag` (default 5 ms) is client-limited: the driver exits non-zero, the
result keeps its evidence with an error, and neither summaries nor capacity use it.
The result also reports client CPU cores and microseconds per record, driver heap per
session and peak RSS. On a 4-CPU client, an in-memory publisher at 400,000 sessions
(46,700 records/s) measured p99 lag of 2 ms, 1.5 client cores and about 200 bytes of
driver heap per session.

**Window.** A cell is bounded by wall time, not by a record count: `-warmup` (default
60 s) unmeasured, then `-duration` (default 300 s) measured. Records scheduled inside
the window are measured. Every record scheduled before the window ends is sent and must
be acknowledged; records after it are never sent. The driver emits `measure` and `done`
phases at the window boundaries, so cgroup CPU and memory cover the same interval as
the records. Events/s is measured records divided by the window length, and events/s
per session divides it by the active sessions.

**Capacity.** Sweep active sessions (default 1,000, 10,000, 25,000, 50,000, 100,000 and
200,000). The headline is the largest swept session count at which every attempt is
valid, none is client-limited, and the median p99 scheduled-to-ack latency is at most
`-p99-target` (default 50 ms, a placeholder pending the owner's target), with the same
holding at every smaller swept count. Report the limiting reason and refine the sweep
around it. Summaries also report events/s, events/s per session, records per append,
cluster CPU microseconds per record and memory.

**Readback.** The driver tracks each stream's acknowledged record count, including
warm-up and drain. Streams are sparse because sessions churn onto fresh streams, and
episodes have different lengths. Readback samples 16 written streams evenly in
identifier order and checks each broker exactly as for the fixed-work profile, against
that stream's own count, and totals against all acknowledged records. The audit checks
coverage from `readback_streams` and `readback_sample_events` in the result, and that
repeats of a cell acknowledged the same records, which the deterministic schedule
requires.

## Two live subscribers

`--followers 2` keeps the same producer, payloads, durability barriers,
stream counts and CPU assignments. Two independent read positions cover
every logical stream. Both readers must receive each stream’s two priming
events before timed publishing starts. They continue reading throughout the
measurement and may finish draining after the last publisher ACK.

| Broker | Live layout for each subscriber |
| --- | --- |
| Precog | Native `SubscribeMany` feeds, up to 1,024 stream names per connection, with one replica node per subscriber |
| NATS JetStream | A separate ephemeral pull consumer with acknowledgments disabled |
| Kafka, Redpanda, RobustMQ | A separate direct-assignment fetch client across the 12 partitions |
| Pulsar | A separate reader on each of the 12 partitions |
| Iggy | A separate explicit offset per partition, with a 5 ms polling interval when caught up |
| Redis, Valkey | Blocking `XREAD`, with up to 256 stream keys per read loop and separate IDs per stream |
| RabbitMQ | A second set of three-member quorum queues. A direct exchange fans out to both sets and persistent publisher confirms cover both. |
| ActiveMQ Artemis | Two durable queues on each multicast address. Both sets are synchronously mirrored. |

Shared partitions and queue buckets carry many logical streams. Each
subscriber checks every stream independently for the exact sequence and a
digest of the published payload, including priming. Gaps, duplicates,
changed bytes or a failed drain invalidate the result. RabbitMQ's two
complete deliveries replace the offline queue-depth check. Artemis checks
the queue heads on both mirrors after the two primary readers finish.
The remaining adapters retain their ordinary readback checks.

Send-to-delivery latency begins immediately before the publisher calls the
adapter and ends when the subscriber's client receives the payload. Report
the worse subscriber p99 for each run. The effective live deliveries/s
uses both subscribers’ measured deliveries divided by publishing time plus
drain time. The publisher's events/s and p99 keep their original timing
boundaries.

## Measurements

Report events/s and logical payload MiB/s over the full measurement window. Also
report events/s per stream: a busy real coding-agent session writes 0.2–0.3 events/s.
At 100 streams the saturated loop offers each stream tens to hundreds of events/s, so
that cell tests history depth and contention rather than 100 agents. At 50,000 streams
the per-stream rate is close to a real session's. A single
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
lengths and the first and last payload. s2-lite checks each sampled stream's tail
and replays every record of it. PostgreSQL replays each sampled stream from the primary
and checks its row count on a standby. Kafka, Redpanda, Iggy and Pulsar sample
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
stream. Precog and s2-lite provide native per-session replay; PostgreSQL replays a session
through its (stream, seq) primary key. Keep these API differences
with the timing results when choosing a system for independent agent streams.
