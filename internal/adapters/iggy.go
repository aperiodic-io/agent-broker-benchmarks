package adapters

import (
	"context"
	"errors"
	"fmt"

	iggyclient "github.com/apache/iggy/foreign/go/client"
	"github.com/apache/iggy/foreign/go/client/tcp"
	iggy "github.com/apache/iggy/foreign/go/contracts"

	"github.com/aperiodic-io/agent-broker-benchmarks/internal/bench"
	"github.com/aperiodic-io/agent-broker-benchmarks/internal/workload"
)

const iggyPartitions = 12

func validateIggyTopic(topic *iggy.TopicDetails) error {
	if topic == nil || topic.PartitionsCount != iggyPartitions ||
		topic.Options["durability"].Kind != iggy.String ||
		string(topic.Options["durability"].Value) != string(iggy.DurabilityPersisted) {
		return errors.New("Iggy requires 12 partitions and persisted message completion")
	}
	return nil
}

func openIggy(ctx context.Context, nodes []string, namespace, token string, workers int) (Target, error) {
	if token == "" {
		return Target{}, errors.New("Iggy root password is required")
	}
	clients := make([]iggy.Client, 0, workers)
	closeAll := func() {
		for _, cl := range clients {
			_ = cl.Close()
		}
	}
	connect := func(ctx context.Context, i int) (iggy.Client, error) {
		cl, err := iggyclient.NewIggyClient(iggyclient.WithTcp(
			tcp.WithServerAddress(nodes[i%len(nodes)]),
			tcp.WithAutoLogin(tcp.NewUsernamePasswordCredentials("agentbench", token)),
		))
		if err != nil {
			return nil, err
		}
		if err := cl.Connect(ctx); err != nil {
			_ = cl.Close()
			return nil, err
		}
		return cl, nil
	}
	for i := 0; i < workers; i++ {
		cl, err := connect(ctx, i)
		if err != nil {
			closeAll()
			return Target{}, err
		}
		clients = append(clients, cl)
	}
	admin := clients[0]
	meta, err := admin.GetClusterMetadata(ctx)
	if err != nil || meta == nil || len(meta.Nodes) != 3 {
		closeAll()
		return Target{}, fmt.Errorf("expected a three-member Iggy cluster: %w", err)
	}
	stream, err := admin.CreateStream(ctx, "agent-"+namespace)
	if err != nil {
		closeAll()
		return Target{}, err
	}
	streamID, _ := iggy.NewIdentifier(stream.Id)
	topic, err := admin.CreateTopic(ctx, streamID, "events", iggyPartitions,
		iggy.CompressionAlgorithmNone, 0, 0, iggy.DurabilityOption(iggy.DurabilityPersisted),
		iggy.PreallocateSegmentsOption(false), iggy.SegmentSizeOption(64<<20))
	if err != nil {
		closeAll()
		return Target{}, err
	}
	topicID, _ := iggy.NewIdentifier(topic.Id)
	live, err := admin.GetTopic(ctx, streamID, topicID)
	if err != nil {
		closeAll()
		return Target{}, err
	}
	if err := validateIggyTopic(live); err != nil {
		closeAll()
		return Target{}, err
	}
	partitions := make([]uint32, len(live.Partitions))
	for i, part := range live.Partitions {
		partitions[i] = part.Id
	}
	return Target{
		Writer: func(i int) bench.Publisher {
			return writer(func(ctx context.Context, name string, ev workload.Event) error {
				key, err := iggy.EntityIdString(name)
				if err != nil {
					return err
				}
				msg, err := iggy.NewIggyMessage(ev.Payload)
				if err != nil {
					return err
				}
				ack, err := clients[i].SendMessages(ctx, streamID, topicID, key, []iggy.IggyMessage{msg})
				if err == nil && (ack == nil || len(ack.Confirmations) != 1 ||
					ack.Confirmations[0].StreamId != stream.Id || ack.Confirmations[0].TopicId != topic.Id) {
					return fmt.Errorf("unexpected Iggy confirmation %+v", ack)
				}
				return err
			})
		},
		Close:  closeAll,
		Follow: iggyFollowers(connect, streamID, topicID, partitions),
		Verify: func(ctx context.Context, exp bench.Expect) (int, error) {
			return verifyIggy(ctx, admin, streamID, topicID, exp)
		},
		Evidence: map[string]any{"api": "Iggy TCP SendMessages", "durability": "persisted",
			"members": meta.Nodes, "partitions": live.PartitionsCount, "stable_copies": 2},
	}, nil
}

func verifyIggy(ctx context.Context, client iggy.Client, stream, topic iggy.Identifier, exp bench.Expect) (int, error) {
	info, err := client.GetTopic(ctx, stream, topic)
	if err != nil {
		return 0, err
	}
	count := 0
	for _, part := range info.Partitions {
		id := part.Id
		got, err := client.PollMessages(ctx, stream, topic, iggy.DefaultConsumer(),
			iggy.LastPollingStrategy(), 1, false, &id)
		if err != nil {
			return count, err
		}
		if len(got.Messages) == 0 {
			continue
		}
		if len(got.Messages) != 1 || got.PartitionId != id {
			return count, fmt.Errorf("unexpected Iggy partition readback %d", got.PartitionId)
		}
		payload := got.Messages[0].Payload
		key, _, err := payloadIdentity(payload)
		if err != nil {
			return count, err
		}
		if err := verifyReadback(exp, workload.Name(exp.Namespace, key), payload); err != nil {
			return count, err
		}
		count++
	}
	if count == 0 {
		return count, errors.New("Iggy readback found no published messages")
	}
	return count, nil
}
