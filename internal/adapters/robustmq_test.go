package adapters

import (
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/aperiodic-io/agent-broker-benchmarks/internal/bench"
	"github.com/aperiodic-io/agent-broker-benchmarks/internal/workload"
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

func TestRobustMQReadbackDistinguishesHolesFromDuplicateEvents(t *testing.T) {
	cfg := bench.Config{Namespace: "bench", Seed: 1, Streams: 1, Rounds: 1}
	g := workload.New(cfg.Seed)
	readback := newRobustReadback(cfg.Expect())
	for sequence := uint64(0); sequence < 3; sequence++ {
		record := &kgo.Record{Key: []byte(workload.Name(cfg.Namespace, 0)),
			Value: g.Event(0, sequence).Payload, Offset: int64(sequence) * 2}
		if err := readback.add(record); err != nil {
			t.Fatal(err)
		}
	}
	if err := readback.complete(); err != nil {
		t.Fatalf("valid records with unused offsets: %v", err)
	}
	if err := readback.add(&kgo.Record{Key: []byte(workload.Name(cfg.Namespace, 0)),
		Value: g.Event(0, 1).Payload, Offset: 6}); err != nil {
		t.Fatal(err)
	}
	if readback.count != 4 || readback.duplicates != 1 || readback.complete() == nil {
		t.Fatalf("expected one duplicate among four records: %+v", readback)
	}
}

func TestRobustMQReadbackCoversSparseVariableLengthStreams(t *testing.T) {
	exp := bench.NewExpect("bench", 9, map[uint32]int{4: 2, 1004: 3})
	g := workload.New(exp.Seed)
	readback := newRobustReadback(exp)
	for _, id := range exp.IDs() {
		for seq := 0; seq < exp.Events(id); seq++ {
			record := &kgo.Record{Key: []byte(workload.Name("bench", id)), Value: g.Event(id, uint64(seq)).Payload}
			if err := readback.add(record); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := readback.complete(); err != nil {
		t.Fatal(err)
	}
	extra := &kgo.Record{Key: []byte(workload.Name("bench", 4)), Value: g.Event(4, 2).Payload}
	if readback.add(extra) == nil {
		t.Fatal("record beyond the acknowledged count was accepted")
	}
}
