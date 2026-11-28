package adapters

import (
	"testing"

	"github.com/twmb/franz-go/pkg/kmsg"
)

func TestRobustMQRequiresObservableLeadershipEpochs(t *testing.T) {
	name := "agent-bench"
	topic := kmsg.DescribeTopicPartitionsResponseTopic{Topic: &name}
	for i := 0; i < 12; i++ {
		topic.Partitions = append(topic.Partitions, kmsg.DescribeTopicPartitionsResponseTopicPartition{
			Partition: int32(i), LeaderID: 1, LeaderEpoch: 1,
			Replicas: []int32{1, 2, 3}, ISR: []int32{1, 2, 3},
		})
	}
	response := &kmsg.DescribeTopicPartitionsResponse{Topics: []kmsg.DescribeTopicPartitionsResponseTopic{topic}}
	if got, err := robustLeaders(response, name); err != nil || len(got) != 12 {
		t.Fatalf("expected complete leader snapshot, got %v %v", got, err)
	}
	topic.Partitions[0].LeaderEpoch = -1
	if _, err := robustLeaders(response, name); err == nil {
		t.Fatal("missing leader epoch was accepted")
	}
}
