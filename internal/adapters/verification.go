package adapters

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/aperiodic-io/agent-broker-benchmarks/internal/bench"
	"github.com/aperiodic-io/agent-broker-benchmarks/internal/workload"
	precog "github.com/aperiodic-io/precog-client/go"
)

func expectedEvents(cfg bench.Config) int {
	return cfg.Rounds + bench.PrimingEvents
}

func sampledStreams(cfg bench.Config) []uint32 {
	ids := make([]uint32, min(16, cfg.Streams))
	for i := range ids {
		ids[i] = uint32(i * (cfg.Streams - 1) / max(1, len(ids)-1))
	}
	return ids
}

func verifyReadback(cfg bench.Config, key string, payload []byte) error {
	id, seq, err := payloadIdentity(payload)
	if err != nil {
		return fmt.Errorf("invalid event at %s: %w", key, err)
	}
	if id >= uint32(cfg.Streams) || seq >= uint64(expectedEvents(cfg)) ||
		key != workload.Name(cfg.Namespace, id) ||
		!bytes.Equal(payload, workload.New(cfg.Seed).Event(id, seq).Payload) {
		return fmt.Errorf("readback mismatch for %s at sequence %d", key, seq)
	}
	return nil
}

func payloadIdentity(payload []byte) (uint32, uint64, error) {
	var id struct {
		Stream uint32 `json:"stream"`
		Seq    uint64 `json:"seq"`
	}
	err := json.Unmarshal(payload, &id)
	return id.Stream, id.Seq, err
}

func verifyNATS(ctx context.Context, stream jetstream.Stream, cfg bench.Config) (int, error) {
	info, err := stream.Info(ctx)
	if err != nil {
		return 0, err
	}
	want := cfg.Streams * expectedEvents(cfg)
	if info.State.Msgs != uint64(want) {
		return 0, fmt.Errorf("JetStream stored %d messages, expected %d", info.State.Msgs, want)
	}
	g := workload.New(cfg.Seed)
	count := 0
	for _, id := range sampledStreams(cfg) {
		key := workload.Name(cfg.Namespace, id)
		first, err := stream.GetMsg(ctx, 1, jetstream.WithGetMsgSubject(key))
		if err != nil {
			return count, err
		}
		last, err := stream.GetLastMsgForSubject(ctx, key)
		if err != nil {
			return count, err
		}
		if first.Subject != key || last.Subject != key || !bytes.Equal(first.Data, g.Event(id, 0).Payload) ||
			!bytes.Equal(last.Data, g.Event(id, uint64(expectedEvents(cfg)-1)).Payload) {
			return count, fmt.Errorf("JetStream first or last payload mismatch for %s", key)
		}
		count += 2
	}
	return count, nil
}

func verifyRedis(ctx context.Context, client *redis.Client, cfg bench.Config) (int, error) {
	count := 0
	g := workload.New(cfg.Seed)
	for _, id := range sampledStreams(cfg) {
		key := workload.Name(cfg.Namespace, id)
		num, err := client.XLen(ctx, key).Result()
		if err != nil || num != int64(expectedEvents(cfg)) {
			return count, fmt.Errorf("AOF readback length %s: got %d, expected %d: %w", key, num, expectedEvents(cfg), err)
		}
		first, err := client.XRangeN(ctx, key, "-", "+", 1).Result()
		if err != nil {
			return count, err
		}
		last, err := client.XRevRangeN(ctx, key, "+", "-", 1).Result()
		if err != nil {
			return count, err
		}
		if len(first) != 1 || len(last) != 1 || first[0].Values["event"] != string(g.Event(id, 0).Payload) ||
			last[0].Values["event"] != string(g.Event(id, uint64(expectedEvents(cfg)-1)).Payload) {
			return count, fmt.Errorf("AOF first or last payload mismatch for %s", key)
		}
		count += 2
	}
	return count, nil
}

func verifyPrecog(ctx context.Context, client *precog.Client, cfg bench.Config) (int, error) {
	g := workload.New(cfg.Seed)
	count := 0
	for _, id := range sampledStreams(cfg) {
		key := workload.Name(cfg.Namespace, id)
		reader, err := client.Consumer(ctx, key, "", precog.Beginning())
		if err != nil {
			return count, err
		}
		seq := 0
		for {
			events, err := reader.Poll(ctx, 256<<10)
			if err != nil {
				return count, err
			}
			if len(events) == 0 {
				break
			}
			for _, event := range events {
				if seq >= expectedEvents(cfg) || event.Stream != key || event.Seq != uint64(seq) ||
					!bytes.Equal(event.Payload, g.Event(id, uint64(seq)).Payload) {
					return count, fmt.Errorf("Precog payload mismatch for %s at sequence %d", key, seq)
				}
				seq++
				count++
			}
		}
		if seq != expectedEvents(cfg) {
			return count, fmt.Errorf("Precog %s has %d visible events, expected %d", key, seq, expectedEvents(cfg))
		}
	}
	return count, nil
}

func verifyKafka(ctx context.Context, admin *kadm.Client, nodes []string, topic string, cfg bench.Config) (int, error) {
	listed, err := admin.ListEndOffsets(ctx, topic)
	if err != nil {
		return 0, err
	}
	offsets := map[int32]kgo.Offset{}
	want := map[int32]int64{}
	var total int64
	for partition, end := range listed[topic] {
		if end.Err != nil || end.Offset < 0 {
			return 0, fmt.Errorf("invalid end offset for Kafka wire partition %d: %+v", partition, end)
		}
		total += end.Offset
		if end.Offset > 0 {
			want[partition] = end.Offset - 1
			offsets[partition] = kgo.NewOffset().At(end.Offset - 1)
		}
	}
	if total != int64(cfg.Streams*expectedEvents(cfg)) || len(listed[topic]) != 12 {
		return 0, fmt.Errorf("Kafka wire log has %d events across %d partitions, expected %d across 12",
			total, len(listed[topic]), cfg.Streams*expectedEvents(cfg))
	}
	client, err := kgo.NewClient(kgo.SeedBrokers(nodes...), kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
		topic: offsets,
	}))
	if err != nil {
		return 0, err
	}
	defer client.Close()
	count := 0
	for len(want) > 0 {
		fetches := client.PollRecords(ctx, len(want))
		if err := fetches.Err(); err != nil {
			return count, err
		}
		for _, record := range fetches.Records() {
			offset, ok := want[record.Partition]
			if record.Topic != topic || !ok || offset != record.Offset {
				return count, fmt.Errorf("unexpected Kafka wire readback location %s[%d]@%d", record.Topic,
					record.Partition, record.Offset)
			}
			if err := verifyReadback(cfg, string(record.Key), record.Value); err != nil {
				return count, err
			}
			delete(want, record.Partition)
			count++
		}
	}
	return count, nil
}
