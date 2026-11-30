# Design implications for Precog

The reference use case is one or two writers per agent session, a few live followers,
and more stored session streams than active writers. Keep append, per-stream replay,
and live delivery measurable independently. A broker may ingest a shared topic
quickly while imposing substantial filtering work on a follower of one session.

## Why the MQTT rates were higher in the survey

The earlier one-CPU survey used MQTT QoS 1 publish completion for MQTT rows. The
fast cases included single-node in-memory or asynchronously persisted profiles and
no live followers. The MQTT packet can be acknowledged after routing and accepting it
locally. The RobustMQ MQTT source explicitly requested one storage acknowledgment
on its publish path. In that setup PUBACK tells us about protocol acceptance, without
establishing two stable copies of an ordered event history. MQTT forwarding also
uses compact framing and interest-based routing, and the asynchronous survey driver
kept sockets busy with little per-event client scheduling. These mechanisms can keep
the cost of live fan-out low even when a separate component supplies durable history.
[RobustMQ MQTT storage call](https://github.com/robustmq/robustmq/blob/4ec73c006e4ff63e0f3a31da0e306a03bce858dd/src/mqtt-broker/src/storage/message.rs) ·
[MQTT QoS 1](https://docs.oasis-open.org/mqtt/mqtt/v5.0/mqtt-v5.0.html)

The survey also changed JetStream's sync policy while holding its driver and
replication setting fixed. The earlier configuration gave 8,507 events/s at default
sync and 651 events/s at sync always. That within-broker result isolates a storage
policy effect in the earlier version and workload. Current-version JetStream uses a
different pinned release and a larger agent payload mix in this project, so its
numbers require a fresh run. [JetStream sync settings](https://github.com/nats-io/nats.docs/blob/master/nats-concepts/jetstream/README.md#syncing-data-to-disk)

## Prioritize stream and follower state

1. **Keep the physical commit log shared and the logical lookup direct.** Precog
   already groups commits across streams. Preserve one write-ahead log per storage
   lane and put the session-specific work in its lookup index. Kafka and Iggy
   multiplex keys across partitions. NATS adds subject-level lookup over a shared
   file stream, useful for the broker-facing replay API. Measure first append,
   resident bytes per dormant stream, and catch-up latency independently at
   50,000 and one million streams. [Kafka unified log](https://github.com/apache/kafka/blob/4.1.0/storage/src/main/java/org/apache/kafka/storage/internals/log/UnifiedLog.java) ·
   [JetStream file store](https://github.com/nats-io/nats-server/blob/v2.15.4-RC.1/server/filestore.go)
2. **Share live read and encode work among followers of the same session.** A
   subscribed stream can have one upstream cursor and immutable serialized batches
   reused among authorized followers of the same representation. Bound outstanding
   bytes per follower. A lagging follower resumes from its own durable cursor.
   Test 1, 2 and 8 followers of one stream and 8 of different streams. Measure
   copies, wakeups, p99 delivery, and replay after disconnect. Preserve Precog's
   existing visibility and writer-epoch rules. [Centrifuge channel hub](https://github.com/centrifugal/centrifuge/blob/dab619fc4808c601a8fe91aadd56a6d227b70a50/hub.go)
3. **Make small durable writes cheap without delaying sparse sessions.** Measure
   appends per storage sync, bytes per sync, and writer queue time under mixed
   payloads. Precog can group overlapping sessions while preserving the two-copy
   barrier. Try a byte cap on each commit turn when a 96 KiB tool result delays
   small events. BookKeeper's journal separates write collection from force-write
   completion. Iggy separates control-plane consensus from per-partition work.
   [BookKeeper journal](https://github.com/apache/bookkeeper/blob/7b66b5d7631cecc9198c5d555d8b2d28d3b6525d/bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/Journal.java) ·
   [Iggy clustering](https://iggy.apache.org/blogs/2026/09/21/release-0.9.0/#clustering-with-vsr-consensus)
4. **Compact the common writer and stream index shape.** A live session with one
   writer and contiguous sequences needs little routing state. Profile Precog's
   dormant summaries and allocations before changing representations. An inline
   single-writer state can spill to the existing representation on concurrent
   writers, gaps, epochs or repair. If cold misses dominate, test an authoritative
   negative filter with checkpoint and recovery tests for false negatives.
   [Precog summary source](https://github.com/aperiodic-io/precog/blob/f96ff205e40861819e073a52d857caa48842a544/crates/mesh/src/summary.rs)
5. **Measure prefix reuse as a separate storage optimization.** The calibration
   corpus spends about 19.4 MB on 4,000 model requests. It deliberately repeats a
   session prefix around smaller turn-specific input. Run the same logical payloads
   through Precog's context extents, then compare stored and replicated bytes,
   compression CPU, and replay latency. Keep shared extents readable through
   retention, replica repair, and restart. [Precog session log plan](https://github.com/aperiodic-io/precog/blob/f96ff205e40861819e073a52d857caa48842a544/docs/SESSION-LOG.md) ·
   [Corpus calibration](workload.md#reproduce-the-calibration)

The ingestion matrix can test the storage effects of those ideas. It cannot
attribute an ingestion result to live fan-out, session churn, failover, or retention.
Those workloads need their own measurements.

On Precog `8723caa`, median throughput fell from 19,011 events/s at 100
streams to 12,003 at 50,000 streams, while p99 ACK latency rose from 13.68 ms
to 51.95 ms. At 50,000 streams, the previous refresh measured 10,422 events/s
and 120.13 ms p99. Split producer time into stream lookup, queue wait, local
sync and peer completion, then compare warm and recently created streams at
a fixed record count. This can distinguish cardinality cost from the different
history shapes and device wait in the measured cells.
[Current Precog table](../results/2026-11-29/precog-main-8723caa/summary.md)

## Batch within a stream or coalesce across streams

Precog spends about 110–125 µs of cluster CPU per append request but only about
1.5–2 µs per extra record in the same request. Real sessions send one record at a
time: replaying measured session timestamps with one append in flight per stream
gives 1.00–1.13 records per append, and co-written bursts add at most about 5–20%.
Cross-stream coalescing therefore matters far more than batching within a stream,
which pays off only if a logger writes streamed model deltas (10–40 records/s per
stream). `agent-paced-v1` measures session capacity at real timing,
`agent-burst-v1` prices a multi-record append, and the hypothetical
`agent-deltas-v1` covers the streamed-delta case.
[Measured session timing](workload.md#measured-session-timing)
