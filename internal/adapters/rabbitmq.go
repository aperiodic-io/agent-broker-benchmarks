package adapters

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"net/url"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/aperiodic-io/agent-broker-benchmarks/internal/bench"
	"github.com/aperiodic-io/agent-broker-benchmarks/internal/workload"
)

func openRabbitMQ(ctx context.Context, nodes []string, namespace, token string, workers int) (Target, error) {
	if token == "" {
		return Target{}, errors.New("RabbitMQ password is required")
	}
	var connections []*amqp.Connection
	closeAll := func() {
		for _, conn := range connections {
			_ = conn.Close()
		}
	}
	for _, node := range nodes {
		address := url.URL{Scheme: "amqp", Host: node, Path: "/", User: url.UserPassword("agentbench", token)}
		conn, err := dialRabbitMQ(ctx, address.String())
		if err != nil {
			closeAll()
			return Target{}, err
		}
		connections = append(connections, conn)
	}
	var queues [12]string
	setup, err := connections[0].Channel()
	if err != nil {
		closeAll()
		return Target{}, err
	}
	for i := range queues {
		name := fmt.Sprintf("agent-%s-%02d", namespace, i)
		_, err := setup.QueueDeclare(name, true, false, false, false, amqp.Table{
			"x-queue-type": "quorum", "x-quorum-initial-group-size": int32(3),
			"x-queue-leader-locator": "balanced",
		})
		if err != nil {
			closeAll()
			return Target{}, err
		}
		queues[i] = name
	}
	_ = setup.Close()
	channels := make([]*amqp.Channel, workers)
	returns := make([]chan amqp.Return, workers)
	for i := range channels {
		ch, err := connections[i%len(connections)].Channel()
		if err == nil {
			err = ch.Confirm(false)
		}
		if err != nil {
			closeAll()
			return Target{}, err
		}
		channels[i] = ch
		returns[i] = ch.NotifyReturn(make(chan amqp.Return, 1))
	}
	return Target{
		Writer: func(i int) bench.Publisher {
			return writer(func(ctx context.Context, name string, ev workload.Event) error {
				hash := fnv.New32a()
				_, _ = hash.Write([]byte(name))
				queue := queues[int(hash.Sum32()%uint32(len(queues)))]
				ack, err := channels[i].PublishWithDeferredConfirmWithContext(ctx, "", queue, true, false,
					amqp.Publishing{DeliveryMode: amqp.Persistent, Body: ev.Payload})
				if err != nil {
					return err
				}
				ok, err := ack.WaitContext(ctx)
				if err != nil || !ok {
					return fmt.Errorf("RabbitMQ publish failed confirmation: %w", err)
				}
				select {
				case returned := <-returns[i]:
					return fmt.Errorf("RabbitMQ returned publish: %s", returned.ReplyText)
				default:
					return nil
				}
			})
		},
		Close: closeAll,
		Evidence: map[string]any{"api": "AMQP 0-9-1 persistent publish and confirm",
			"quorum_queues": len(queues), "members_per_queue": 3, "stable_copies": 2},
	}, nil
}

func dialRabbitMQ(ctx context.Context, address string) (*amqp.Connection, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	for {
		conn, err := amqp.DialConfig(address, amqp.Config{Dial: amqp.DefaultDial(2 * time.Second)})
		if err == nil {
			return conn, nil
		}
		select {
		case <-ctx.Done():
			return nil, err
		case <-time.After(200 * time.Millisecond):
		}
	}
}
