// Package adapters implements the write completion contracts admitted by the benchmark.
package adapters

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strings"
	"sync"
	"time"

	precog "github.com/aperiodic-io/precog-client/go"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/aperiodic-io/agent-broker-benchmarks/internal/bench"
	"github.com/aperiodic-io/agent-broker-benchmarks/internal/workload"
)

type Target struct {
	Writer   func(int) bench.Publisher
	Close    func()
	Evidence map[string]any
	Verify   func(context.Context, bench.Expect) (int, error)
	Follow   bench.OpenFollower
}

type writer func(context.Context, string, workload.Event) error

func (f writer) Append(ctx context.Context, name string, event workload.Event) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	return f(ctx, name, event)
}

// batchWriter adds a native multi-record append whose one acknowledgment
// covers every record under the same durability barrier as Append.
type batchWriter struct {
	writer
	batch func(context.Context, string, []workload.Event) error
}

func (w batchWriter) AppendBatch(ctx context.Context, name string, events []workload.Event) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	return w.batch(ctx, name, events)
}

// Options are adapter settings that change what a broker is asked to do.
type Options struct {
	// PrecogCompression keeps the Precog client's default lz4 batch compression.
	PrecogCompression bool
}

func Open(ctx context.Context, broker string, nodes []string, namespace, token string, workers int, live bool,
	opts Options) (Target, error) {
	if len(nodes) != 3 && (broker != "precog" || len(nodes) != 6) {
		return Target{}, errors.New("three broker endpoints are required (three or six for Precog)")
	}
	switch broker {
	case "nats":
		return openNATS(ctx, nodes, namespace)
	case "redis", "valkey":
		return openRedis(ctx, nodes, workers)
	case "redpanda", "kafka", "robustmq":
		return openKafka(ctx, broker, nodes, namespace)
	case "precog":
		return openPrecog(nodes, token, opts.PrecogCompression)
	case "iggy":
		return openIggy(ctx, nodes, namespace, token, workers)
	case "rabbitmq":
		return openRabbitMQ(ctx, nodes, namespace, token, workers, live)
	case "pulsar":
		return openPulsar(ctx, nodes, namespace)
	case "artemis":
		return openArtemis(ctx, nodes, live)
	case "postgres":
		if live {
			return Target{}, errors.New("Postgres live subscribers are not qualified")
		}
		return openPostgres(ctx, nodes, token, workers)
	case "s2lite":
		if live {
			return Target{}, errors.New("s2-lite live subscribers are not qualified")
		}
		return openS2Lite(ctx, nodes, workers)
	default:
		return Target{}, fmt.Errorf("%s has no qualified adapter", broker)
	}
}

func openNATS(ctx context.Context, nodes []string, namespace string) (Target, error) {
	conn, err := nats.Connect(strings.Join(nodes, ","), nats.NoReconnect(), nats.Timeout(3*time.Second))
	if err != nil {
		return Target{}, err
	}
	js, err := jetstream.New(conn)
	if err != nil {
		conn.Close()
		return Target{}, err
	}
	stream, err := js.CreateStream(ctx, jetstream.StreamConfig{
		Name: "agent_" + namespace, Subjects: []string{"agent." + namespace + ".>"},
		Storage: jetstream.FileStorage, Replicas: 3, Discard: jetstream.DiscardNew,
	})
	if err != nil {
		conn.Close()
		return Target{}, err
	}
	info, err := stream.Info(ctx)
	if err != nil {
		conn.Close()
		return Target{}, err
	}
	if info.Config.Replicas != 3 || info.Config.Storage != jetstream.FileStorage ||
		info.Cluster == nil || len(info.Cluster.Replicas) != 2 {
		conn.Close()
		return Target{}, errors.New("expected a three-member file stream")
	}
	return Target{
		Writer: func(_ int) bench.Publisher {
			return writer(func(ctx context.Context, name string, ev workload.Event) error {
				ack, err := js.Publish(ctx, name, ev.Payload, jetstream.WithRetryAttempts(0))
				if err == nil && (ack.Duplicate || ack.Stream != info.Config.Name || ack.Sequence == 0) {
					return fmt.Errorf("unexpected JetStream ack %+v", ack)
				}
				return err
			})
		},
		Close:  conn.Close,
		Follow: natsFollowers(stream),
		Verify: func(ctx context.Context, exp bench.Expect) (int, error) {
			return verifyNATS(ctx, stream, exp)
		},
		Evidence: map[string]any{"api": "JetStream publish ack", "stream": info.Config.Name,
			"storage": "file", "replicas": info.Config.Replicas, "required_server_setting": "sync_interval=always"},
	}, nil
}

func openRedis(ctx context.Context, nodes []string, workers int) (Target, error) {
	clients := make([]*redis.Client, len(nodes))
	for i, addr := range nodes {
		clients[i] = redis.NewClient(&redis.Options{Addr: addr, MaxRetries: -1, PoolSize: workers + 4,
			ContextTimeoutEnabled: true, ReadTimeout: 30 * time.Second})
	}
	conns := make([]*redis.Conn, workers)
	closeAll := func() {
		for _, c := range conns {
			if c != nil {
				_ = c.Close()
			}
		}
		for _, c := range clients {
			_ = c.Close()
		}
	}
	for i, cl := range clients {
		values, err := cl.ConfigGet(ctx, "append*").Result()
		if err != nil || values["appendonly"] != "yes" || values["appendfsync"] != "always" {
			closeAll()
			return Target{}, fmt.Errorf("Redis node %d requires appendonly yes and appendfsync always: %v %w", i, values, err)
		}
		values, err = cl.ConfigGet(ctx, "no-appendfsync-on-rewrite").Result()
		if err != nil || values["no-appendfsync-on-rewrite"] != "no" {
			closeAll()
			return Target{}, fmt.Errorf("AOF node %d can bypass fsync during rewrite: %v %w", i, values, err)
		}
		info, err := cl.Info(ctx, "replication").Result()
		if err != nil || (i == 0 && !strings.Contains(info, "connected_slaves:2\r\n")) ||
			(i != 0 && !strings.Contains(info, "master_link_status:up\r\n")) {
			closeAll()
			return Target{}, fmt.Errorf("Redis node %d replication not ready: %w", i, err)
		}
	}
	for i := range conns {
		conns[i] = clients[0].Conn()
	}
	return Target{
		Writer: func(i int) bench.Publisher {
			// Every command must run on the same connection outside MULTI. WAITAOF
			// covers all earlier writes of the connection, so one barrier after
			// several XADDs proves each of them. A timeout can return a valid but
			// insufficient count, which is a failed append.
			batch := func(ctx context.Context, name string, events []workload.Event) error {
				var barrier *redis.Cmd
				_, err := conns[i].Pipelined(ctx, func(pipe redis.Pipeliner) error {
					for _, ev := range events {
						pipe.XAdd(ctx, &redis.XAddArgs{Stream: name, Values: []any{"event", ev.Payload}})
					}
					barrier = pipe.Do(ctx, "WAITAOF", 1, 1, 10000)
					return nil
				})
				if err != nil {
					return err
				}
				copies, err := barrier.Int64Slice()
				if err != nil || len(copies) != 2 || copies[0] < 1 || copies[1] < 1 {
					return fmt.Errorf("WAITAOF did not prove primary plus replica: %v %w", copies, err)
				}
				return nil
			}
			return batchWriter{writer: func(ctx context.Context, name string, ev workload.Event) error {
				return batch(ctx, name, []workload.Event{ev})
			}, batch: batch}
		},
		Close:  closeAll,
		Follow: redisFollowers(nodes[0]),
		Verify: func(ctx context.Context, exp bench.Expect) (int, error) {
			return verifyRedis(ctx, clients[0], exp)
		},
		Evidence: map[string]any{"api": "XADD then WAITAOF on the same connection", "local_fsync": 1,
			"replica_fsync": 1, "servers": 3, "appendfsync": "always"},
	}, nil
}

func openKafka(ctx context.Context, broker string, nodes []string, namespace string) (Target, error) {
	opts := []kgo.Opt{kgo.SeedBrokers(nodes...), kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerBatchCompression(kgo.NoCompression()), kgo.ProducerLinger(0), kgo.RecordRetries(0)}
	if broker == "robustmq" {
		// With idempotence enabled, franz-go can resend a batch whose first
		// transmission received no definitive reply even with RecordRetries(0).
		opts = append(opts, kgo.DisableIdempotentWrite(), kgo.RequestRetries(0))
	}
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return Target{}, err
	}
	admin := kadm.NewClient(cl)
	topic := "agent-" + namespace
	cfg := map[string]*string{"retention.ms": stringPtr("-1")}
	switch broker {
	case "redpanda":
		cfg["write.caching"] = stringPtr("false")
	case "kafka":
		cfg["min.insync.replicas"] = stringPtr("2")
		cfg["flush.messages"] = stringPtr("1")
	case "robustmq":
		cfg["min.insync.replicas"] = stringPtr("2")
	}
	// A broker may open its listener before the metadata quorum elects a controller.
	if _, err := waitKafkaCluster(ctx, admin, ""); err != nil {
		cl.Close()
		return Target{}, err
	}
	if _, err := admin.CreateTopic(ctx, 12, 3, cfg, topic); err != nil {
		cl.Close()
		return Target{}, err
	}
	live, err := admin.DescribeTopicConfigs(ctx, topic)
	if err != nil || len(live) != 1 || live[0].Err != nil {
		cl.Close()
		return Target{}, fmt.Errorf("describe %s topic config: %v %w", broker, live, err)
	}
	values := map[string]string{}
	for _, item := range live[0].Configs {
		if item.Value != nil {
			values[item.Key] = *item.Value
		}
	}
	for key, value := range cfg {
		if values[key] != *value {
			cl.Close()
			return Target{}, fmt.Errorf("%s topic %s=%q, expected %q", broker, key, values[key], *value)
		}
	}
	initialLeaders, err := waitKafkaCluster(ctx, admin, topic)
	if err != nil {
		cl.Close()
		return Target{}, err
	}
	if broker == "robustmq" {
		observed, err := robustLeaderSnapshot(ctx, cl, topic)
		if err != nil {
			cl.Close()
			return Target{}, err
		}
		for partition, leader := range observed {
			if initialLeaders[partition].Broker != leader.Broker {
				cl.Close()
				return Target{}, fmt.Errorf("RobustMQ Metadata routes to the wrong leader for partition %d", partition)
			}
		}
		initialLeaders = observed
	}
	evidence := map[string]any{"acks": "all", "partitions": 12, "replicas": 3,
		"minimum_stable_copies": 2, "topic": topic, "topic_config": cfg, "partition_leaders": initialLeaders}
	if broker == "robustmq" {
		evidence["required_storage"] = "ext4 synchronous inodes"
		evidence["producer_idempotence"] = false
		evidence["producer_record_retries"] = 0
		evidence["request_retries"] = 0
	}
	return Target{
		Writer: func(_ int) bench.Publisher {
			return writer(func(ctx context.Context, name string, ev workload.Event) error {
				return cl.ProduceSync(ctx, &kgo.Record{Topic: topic, Key: []byte(name), Value: ev.Payload}).FirstErr()
			})
		},
		Close:  cl.Close,
		Follow: kafkaFollowers(nodes, topic, 12),
		Verify: func(ctx context.Context, exp bench.Expect) (int, error) {
			if broker == "robustmq" {
				observed, err := robustLeaderSnapshot(ctx, cl, topic)
				if err != nil {
					return 0, err
				}
				if !maps.Equal(initialLeaders, observed) {
					return 0, errors.New("RobustMQ partition leadership changed; its forwarding path weakens acks=all")
				}
				evidence["partition_leaders_after"] = observed
				return verifyRobustLog(ctx, admin, nodes, topic, exp, evidence)
			}
			return verifyKafka(ctx, admin, nodes, topic, exp)
		},
		Evidence: evidence,
	}, nil
}

type partitionLeader struct {
	Broker int32 `json:"broker"`
	Epoch  int32 `json:"epoch"`
}

func waitKafkaCluster(ctx context.Context, admin *kadm.Client, topic string) (map[int32]partitionLeader, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	tick := time.NewTicker(200 * time.Millisecond)
	defer tick.Stop()
	for {
		if topic == "" {
			brokers, err := admin.ListBrokers(ctx)
			if err == nil && len(brokers) == 3 {
				return nil, nil
			}
		} else {
			details, err := admin.ListTopics(ctx, topic)
			if err == nil && len(details[topic].Partitions) == 12 {
				leaders := map[int32]partitionLeader{}
				for id, part := range details[topic].Partitions {
					if len(part.Replicas) == 3 && len(part.ISR) == 3 && part.Err == nil && part.Leader >= 0 {
						leaders[id] = partitionLeader{Broker: part.Leader, Epoch: part.LeaderEpoch}
					}
				}
				if len(leaders) == 12 {
					return leaders, nil
				}
			}
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("Kafka protocol cluster lacks three live replicas for %q: %w", topic, ctx.Err())
		case <-tick.C:
		}
	}
}

func precogCompression(on bool) string {
	if on {
		return "lz4 per batch (client default)"
	}
	return "none"
}

func stringPtr(s string) *string { return &s }

func openPrecog(nodes []string, token string, compress bool) (Target, error) {
	if token == "" {
		return Target{}, errors.New("Precog token is required")
	}
	addresses := make([]string, len(nodes))
	for i, node := range nodes {
		addresses[i] = "tcp://" + node
	}
	cl, err := precog.Connect(addresses, token)
	if err != nil {
		return Target{}, err
	}
	// One producer (writer log) per stream, shared by every writer. A stream
	// never has two appends in flight, so a producer is never used concurrently.
	var mu sync.Mutex
	producers := map[string]*precog.Producer{}
	producer := func(name string) *precog.Producer {
		mu.Lock()
		defer mu.Unlock()
		p := producers[name]
		if p == nil {
			p = cl.Producer(name, "agent")
			p.SetCompression(compress)
			producers[name] = p
		}
		return p
	}
	// Put buffers records and Sync sends them as one batch in one append request,
	// acknowledged once durable on two nodes.
	batch := func(ctx context.Context, name string, events []workload.Event) error {
		p := producer(name)
		for _, ev := range events {
			p.Put(ev.Sequence, nil, ev.Payload)
			if p.IsFull() { // Over the client's batch limit: a second request.
				if err := p.Flush(ctx); err != nil {
					return err
				}
			}
		}
		return p.Sync(ctx)
	}
	return Target{
		Writer: func(_ int) bench.Publisher {
			return batchWriter{writer: func(ctx context.Context, name string, ev workload.Event) error {
				return batch(ctx, name, []workload.Event{ev})
			}, batch: batch}
		},
		Close:  func() { _ = cl.Close() },
		Follow: precogFollowers(nodes, token),
		Verify: func(ctx context.Context, exp bench.Expect) (int, error) {
			return verifyPrecog(ctx, cl, exp)
		},
		Evidence: map[string]any{"api": "Producer.Sync", "stable_copies": 2, "storage_nodes": len(nodes),
			"required_server_setting": "flush_delay_ms=0", "compression": precogCompression(compress)},
	}, nil
}
