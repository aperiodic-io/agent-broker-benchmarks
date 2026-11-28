package adapters

import (
	"context"
	"fmt"
	"maps"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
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
