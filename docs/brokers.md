# Broker qualification

The requested five external products are RobustMQ, NATS JetStream, Redpanda, Apache Iggy
and Apache Kafka. The five additional external candidates are Redis Streams, RabbitMQ
quorum queues, Apache Pulsar, RocketMQ and ActiveMQ Artemis. Precog is the reference.
Additional candidates offer shared journals, key-addressed histories or replicated
ordered queues with close enough producer or storage behavior to compare explicitly.

| System | Required configuration | Evidence or qualification work |
|---|---|---|
| Precog | Three nodes, target copies 3, requested copies 2, flush delay 0 | Native SDK waits for two durable copies. |
| NATS JetStream | File stream RF3, all three servers use sync always | [JetStream sync](https://github.com/nats-io/nats.docs/blob/master/nats-concepts/jetstream/README.md#syncing-data-to-disk) |
| Redpanda | RF3, minimum ISR 2, write caching off, acks all | [Topic settings](https://docs.redpanda.com/streaming/26.2/develop/manage-topics/config-topics/#configure-write-caching) |
| Apache Kafka | RF3, minimum ISR 2, flush.messages=1, acks all | Verify the pinned leader and follower append paths use the synchronous flush threshold. [Kafka UnifiedLog](https://github.com/apache/kafka/blob/4.1.0/storage/src/main/java/org/apache/kafka/storage/internals/log/UnifiedLog.java) |
| Redis Streams | One primary, two replicas, AOF always; XADD followed on the same connection by WAITAOF 1 1 | Check both counts in the reply. [WAITAOF](https://redis.io/docs/latest/commands/waitaof/) |
| Apache Iggy | Three-node VSR, topic durability persisted | Requires a matching 0.9+ deployment and SDK. [Cluster durability](https://iggy.apache.org/docs/clustering/durability/) |
| RobustMQ | Cluster file segments and Kafka-compatible acks all | Verify stable-storage completion separately. The tagged segment writer calls buffered flush, and replica progress follows write completion. [Storage engine](https://robustmq.com/en/Architect/StorageEngine-Architecture) · [Segment writer](https://github.com/robustmq/robustmq/blob/4ec73c006e4ff63e0f3a31da0e306a03bce858dd/src/storage-engine/src/filesegment/file.rs) |
| RabbitMQ quorum queues | A three-member quorum queue and persistent publish with confirms | Queue semantics differ from replayable streams. Ordinary RabbitMQ Streams acknowledge replication without synchronous storage flush. [Stream data safety](https://www.rabbitmq.com/docs/streams#data-safety) |
| Apache Pulsar | Three brokers and three bookies, ledger ensemble/write/ack 3/3/2, journal sync on | Include co-located dependencies within each node's budget. [BookKeeper protocol](https://bookkeeper.apache.org/docs/development/protocol/) |
| RocketMQ | Three nodes and an audited local and remote stable-storage barrier | Synchronous send, SYNC_MASTER, SYNC_FLUSH and DLedger quorum have different guarantees. Audit replica progress before admission. [RocketMQ storage settings](https://rocketmq.apache.org/docs/best-practice-consumer/) |
| ActiveMQ Artemis | Three cluster members including a replicated pair, sync journal and durable sends | Verify replica-side journal completion under the pinned HA profile before publishing timings. [Artemis HA](https://activemq.apache.org/components/artemis/documentation/latest/ha.html) |
