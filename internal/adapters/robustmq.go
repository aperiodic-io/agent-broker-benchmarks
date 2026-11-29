package adapters

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/aperiodic-io/agent-broker-benchmarks/internal/bench"
	"github.com/aperiodic-io/agent-broker-benchmarks/internal/workload"
)

func robustLeaders(response *kmsg.DescribeTopicPartitionsResponse, name string) (map[int32]partitionLeader, error) {
	if len(response.Topics) != 1 || response.NextCursor != nil {
		return nil, fmt.Errorf("expected an unpaginated RobustMQ topic %s", name)
	}
	topic := response.Topics[0]
	if topic.Topic == nil || *topic.Topic != name || topic.ErrorCode != 0 {
		return nil, fmt.Errorf("unexpected RobustMQ topic response for %s", name)
	}
	leaders := make(map[int32]partitionLeader, len(topic.Partitions))
	for _, p := range topic.Partitions {
		if p.ErrorCode != 0 || p.LeaderID < 1 || p.LeaderEpoch < 0 || len(p.Replicas) != 3 || len(p.ISR) != 3 {
			return nil, fmt.Errorf("RobustMQ partition %d has no observable leader epoch or three live replicas", p.Partition)
		}
		leaders[p.Partition] = partitionLeader{Broker: p.LeaderID, Epoch: p.LeaderEpoch}
	}
	if len(leaders) != 12 {
		return nil, fmt.Errorf("expected twelve RobustMQ partitions, got %d", len(leaders))
	}
	return leaders, nil
}

func robustLeaderSnapshot(ctx context.Context, cl *kgo.Client, topic string) (map[int32]partitionLeader, error) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	// Stock Metadata omits leader epochs. Query every configured broker using
	// DescribeTopicPartitions, which exposes the real segment leader epochs.
	req := kmsg.NewPtrDescribeTopicPartitionsRequest()
	req.Topics = []kmsg.DescribeTopicPartitionsRequestTopic{{Topic: topic}}
	req.ResponsePartitionLimit = 12
	var first map[int32]partitionLeader
	for id := int32(1); id <= 3; id++ {
		resp, err := cl.Broker(int(id)).Request(ctx, req)
		if err != nil {
			return nil, err
		}
		typed, ok := resp.(*kmsg.DescribeTopicPartitionsResponse)
		if !ok {
			return nil, fmt.Errorf("unexpected RobustMQ node %d response %T", id, resp)
		}
		state, err := robustLeaders(typed, topic)
		if err != nil {
			return nil, err
		}
		if id == 1 {
			first = state
		} else if !maps.Equal(first, state) {
			return nil, fmt.Errorf("RobustMQ node %d disagrees on partition leadership", id)
		}
	}
	return first, nil
}

type robustReadback struct {
	cfg        bench.Config
	generator  workload.Generator
	next       []uint64
	count      int
	unique     int
	duplicates int
	outOfOrder int
	seen       []uint64
}

func newRobustReadback(cfg bench.Config) *robustReadback {
	return &robustReadback{cfg: cfg, generator: workload.New(cfg.Seed), next: make([]uint64, cfg.Streams),
		seen: make([]uint64, (cfg.Streams*expectedEvents(cfg)+63)/64)}
}

func (r *robustReadback) add(record *kgo.Record) error {
	id, seq, err := payloadIdentity(record.Value)
	if err != nil {
		return err
	}
	perStream := expectedEvents(r.cfg)
	if id >= uint32(r.cfg.Streams) || seq >= uint64(perStream) ||
		string(record.Key) != workload.Name(r.cfg.Namespace, id) ||
		!bytes.Equal(record.Value, r.generator.Event(id, seq).Payload) {
		return fmt.Errorf("unexpected payload at partition %d offset %d", record.Partition, record.Offset)
	}
	r.count++
	index := int(id)*perStream + int(seq)
	bit := uint64(1) << (index % 64)
	if r.seen[index/64]&bit != 0 {
		r.duplicates++
		return nil
	}
	r.seen[index/64] |= bit
	r.unique++
	if seq != r.next[id] {
		r.outOfOrder++
	}
	r.next[id] = max(r.next[id], seq+1)
	return nil
}

func (r *robustReadback) complete() error {
	expected := r.cfg.Streams * expectedEvents(r.cfg)
	if expected == r.unique && r.duplicates == 0 && r.outOfOrder == 0 {
		return nil
	}
	return fmt.Errorf("RobustMQ fetch returned %d records, %d unique, %d duplicate, %d missing, %d out of order",
		r.count, r.unique, r.duplicates, expected-r.unique, r.outOfOrder)
}

func verifyRobustLog(ctx context.Context, admin *kadm.Client, nodes []string, topic string, cfg bench.Config,
	evidence map[string]any) (int, error) {
	listed, err := admin.ListEndOffsets(ctx, topic)
	if err != nil {
		return 0, err
	}
	if len(listed[topic]) != 12 {
		return 0, fmt.Errorf("expected 12 RobustMQ partition end offsets, got %d", len(listed[topic]))
	}
	endings, offsets := map[int32]int64{}, map[int32]kgo.Offset{}
	var offsetCount int64
	for part, end := range listed[topic] {
		if end.Err != nil || end.Offset < 0 {
			return 0, fmt.Errorf("invalid RobustMQ end offset for partition %d: %+v", part, end)
		}
		offsetCount += end.Offset
		if end.Offset > 0 {
			endings[part] = end.Offset
			offsets[part] = kgo.NewOffset().AtStart()
		}
	}
	reader, err := kgo.NewClient(kgo.SeedBrokers(nodes...), kgo.FetchMaxBytes(4<<20),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: offsets}))
	if err != nil {
		return 0, err
	}
	defer reader.Close()
	readback := newRobustReadback(cfg)
	for len(endings) > 0 {
		fetches := reader.PollRecords(ctx, 1024)
		if err := fetches.Err(); err != nil {
			return readback.count, err
		}
		for _, record := range fetches.Records() {
			end, pending := endings[record.Partition]
			if !pending || record.Topic != topic || record.Offset >= end {
				return readback.count, fmt.Errorf("unexpected RobustMQ readback at partition %d offset %d",
					record.Partition, record.Offset)
			}
			if err := readback.add(record); err != nil {
				return readback.count, err
			}
			if record.Offset == end-1 {
				delete(endings, record.Partition)
			}
		}
	}
	evidence["readback_mode"] = "complete_payload_scan"
	evidence["log_end_offsets_sum"] = offsetCount
	evidence["unused_offsets"] = offsetCount - int64(readback.count)
	return readback.count, readback.complete()
}
