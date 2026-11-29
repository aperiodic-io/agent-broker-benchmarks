# Broker qualification

The five requested external products are RobustMQ, NATS JetStream, Redpanda, Apache Iggy
and Apache Kafka. The five additional systems are Redis Streams, RabbitMQ quorum
queues, Apache Pulsar, ActiveMQ Artemis and Valkey Streams. Precog is the reference.
Additional candidates offer shared journals, key-addressed histories or replicated
ordered queues with close enough producer or storage behavior to compare explicitly.

| System | Required configuration | Evidence or qualification work |
|---|---|---|
| Precog | Three nodes, target copies 3, requested copies 2, flush delay 0 | Native SDK waits for two durable copies. |
| NATS JetStream | File stream RF3, all three servers use sync always | Pinned 2.15.4 release candidate includes directory and block creation sync on the always-sync path. [JetStream sync](https://github.com/nats-io/nats.docs/blob/master/nats-concepts/jetstream/README.md#syncing-data-to-disk) · [Release notes](https://github.com/nats-io/nats-server/releases/tag/v2.15.4-RC.1) |
| Redpanda | RF3, acks all, write caching off, fsync bypass off | Raft majority of 2 in this profile. Developer mode is disabled and `--unsafe-bypass-fsync=false` is explicit. Disable automatic partition moves and leadership transfers for the steady-state run. [Topic settings](https://docs.redpanda.com/streaming/26.2/develop/manage-topics/config-topics/#configure-write-caching) · [Developer mode](https://docs.redpanda.com/streaming/26.2/reference/rpk/rpk-redpanda/rpk-redpanda-mode/) |
| Apache Kafka | RF3, minimum ISR 2, flush.messages=1, acks all | Verify the pinned leader and follower append paths use the synchronous flush threshold. [Kafka UnifiedLog](https://github.com/apache/kafka/blob/4.1.0/storage/src/main/java/org/apache/kafka/storage/internals/log/UnifiedLog.java) |
| Redis Streams | One primary, two replicas, AOF always; XADD followed on the same connection by WAITAOF 1 1 | Check both counts in the reply. [WAITAOF](https://redis.io/docs/latest/commands/waitaof/) |
| Apache Iggy | Three-node VSR, topic durability persisted | Both SDK and server are 0.9.0. The adapter reads back the topic option and requires a commit confirmation for each append. [0.9 release](https://iggy.apache.org/blogs/2026/09/21/release-0.9.0/) · [Cluster durability](https://iggy.apache.org/docs/clustering/durability/) |
| RobustMQ | Three storage nodes, file segments, Kafka acks all, minimum ISR 2, ext4 synchronous inodes | An isolated filesystem profile using the official image. The stock segment writer performs a buffered flush. ext4 synchronous inodes make the writes that feed that flush synchronous on both leader and followers. The runner verifies data inode flags on each node and checks direct-leader routing and unchanged leader epochs with `DescribeTopicPartitions`. [Storage engine](https://robustmq.com/en/Architect/StorageEngine-Architecture) · [Segment writer](https://github.com/robustmq/robustmq/blob/4ec73c006e4ff63e0f3a31da0e306a03bce858dd/src/storage-engine/src/filesegment/file.rs) · [ext4 inode flags](https://github.com/torvalds/linux/blob/v6.8/fs/ext4/ext4.h) |
| RabbitMQ quorum queues | Twelve three-member quorum queues and persistent publish with confirms | Connected peers and queue type are checked before publishing. This profile measures durable queues. Ordinary RabbitMQ Streams acknowledge replication without synchronous storage flush. [Quorum queues](https://www.rabbitmq.com/docs/quorum-queues) · [Stream data safety](https://www.rabbitmq.com/docs/streams#data-safety) |
| Apache Pulsar | Three brokers and three bookies, ledger ensemble/write/ack 3/3/2, journal sync on | One broker, one bookie and one ZooKeeper process share each node's CPU and memory budget. The adapter reads back the live namespace quorum values and uses a persistent topic. [BookKeeper protocol](https://bookkeeper.apache.org/docs/development/protocol/) |
| ActiveMQ Artemis | One source, two synchronous AMQP mirrors, persistent queues and sync journals on all three nodes | An unsettled durable send must return AMQP Accepted. The mirror target routes transactionally and responds on storage completion. This profile waits on both remote nodes. [Mirror configuration](https://artemis.apache.org/components/artemis/documentation/previous/2.42.0/amqp-broker-connections.html#mirroring) · [Mirror target](https://github.com/apache/activemq-artemis/blob/2.42.0/artemis-protocols/artemis-amqp-protocol/src/main/java/org/apache/activemq/artemis/protocol/amqp/connect/mirror/AMQPMirrorControllerTarget.java) |
| Valkey Streams | One primary and two replicas, AOF always, XADD followed on the same connection by WAITAOF 1 1 | The profile checks both reply counts and disables automatic AOF rewrites. Valkey provides another per-key replay API. Its synchronous AOF path exits on fdatasync failure. [WAITAOF](https://valkey.io/commands/waitaof/) · [Valkey 8.1.3 AOF](https://github.com/valkey-io/valkey/blob/8.1.3/src/aof.c#L1235-L1247) |

RocketMQ was reviewed for the additional group. Its HA acknowledgment tracks follower
commit-log progress and the leader can use `SYNC_FLUSH`. The reviewed profile had no
verified follower-side stable-storage condition for a successful publish. Valkey has a
configurable local and replica AOF barrier and replaces RocketMQ in the matrix.
[RocketMQ storage](https://github.com/apache/rocketmq/blob/develop/docs/en/Design_Store.md) ·
[RocketMQ HA follower](https://github.com/apache/rocketmq/blob/develop/store/src/main/java/org/apache/rocketmq/store/ha/autoswitch/AutoSwitchHAClient.java)

The current RobustMQ adapter disables franz-go producer idempotence and record
and request retries. With idempotence enabled, franz-go can resend a batch
that received no definitive response despite a zero record-retry setting.
The no-replay setup keeps the same server durability and full replay checks.
[franz-go producer retry option](https://github.com/twmb/franz-go/blob/v1.20.4/pkg/kgo/config.go#L1157-L1174) ·
[RobustMQ replay investigation](../results/2026-11-29/robustmq/README.md)
