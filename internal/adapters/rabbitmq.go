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

func openRabbitMQ(ctx context.Context, nodes []string, namespace, token string, workers int, live bool) (Target, error) {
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
	exchange := ""
	copies := 1
	if live {
		exchange = "agent-live"
		copies = bench.LiveCopies
		if err := setup.ExchangeDeclare(exchange, "direct", true, false, false, false, nil); err != nil {
			closeAll()
			return Target{}, err
		}
	}
	for i := range queues {
		name := fmt.Sprintf("agent-%s-%02d", namespace, i)
		for copy := range copies {
			queue := rabbitLiveQueue(name, copy)
			_, err := setup.QueueDeclare(queue, true, false, false, false, amqp.Table{
				"x-queue-type": "quorum", "x-quorum-initial-group-size": int32(3),
				"x-queue-leader-locator": "balanced",
			})
			if err == nil && live {
				err = setup.QueueBind(queue, name, exchange, false, nil)
			}
			if err != nil {
				closeAll()
				return Target{}, err
			}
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
	target := Target{
		Writer: func(i int) bench.Publisher {
			return writer(func(ctx context.Context, name string, ev workload.Event) error {
				queue := queues[queueIndex(name, len(queues))]
				ack, err := channels[i].PublishWithDeferredConfirmWithContext(ctx, exchange, queue, true, false,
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
		Verify: func(ctx context.Context, cfg bench.Config) (int, error) {
			channel, err := connections[0].Channel()
			if err != nil {
				return 0, err
			}
			defer channel.Close()
			var total, count int
			for i, queue := range queues {
				if err := ctx.Err(); err != nil {
					return count, err
				}
				info, err := channel.QueueInspect(queue)
				if err != nil {
					return count, err
				}
				total += info.Messages
				delivery, ok, err := channel.Get(queue, false)
				if err != nil {
					return count, err
				}
				if !ok && info.Messages == 0 {
					continue
				}
				if !ok {
					return count, fmt.Errorf("RabbitMQ queue %s had no readable messages", queue)
				}
				if err := verifyQueuePayload(cfg, i, len(queues), delivery.Body); err != nil {
					return count, err
				}
				count++
			}
			if total != cfg.Streams*expectedEvents(cfg) {
				return count, fmt.Errorf("RabbitMQ queues hold %d messages, expected %d",
					total, cfg.Streams*expectedEvents(cfg))
			}
			return count, nil
		},
		Evidence: map[string]any{"api": "AMQP 0-9-1 persistent publish and confirm",
			"quorum_queues": len(queues) * copies, "members_per_queue": 3, "stable_copies": 2},
	}
	if live {
		target.Verify = nil // Both complete queue deliveries are the live readback.
		target.Follow = rabbitFollowers(connections, queues[:])
	}
	return target, nil
}

func rabbitLiveQueue(name string, copy int) string {
	if copy == 0 {
		return name
	}
	return name + "-b"
}

func rabbitFollowers(connections []*amqp.Connection, queues []string) bench.OpenFollower {
	return func(ctx context.Context, _ bench.Config, copy int, receive bench.Delivery) (func() error, error) {
		var channels []*amqp.Channel
		closeAll := func() {
			for _, ch := range channels {
				_ = ch.Close()
			}
		}
		var tasks []func(context.Context) error
		for i, name := range queues {
			ch, err := connections[(i+copy)%len(connections)].Channel()
			if err != nil {
				closeAll()
				return nil, err
			}
			channels = append(channels, ch)
			if err := ch.Qos(256, 0, false); err != nil {
				closeAll()
				return nil, err
			}
			messages, err := ch.ConsumeWithContext(ctx, rabbitLiveQueue(name, copy), "", false, false, false, false, nil)
			if err != nil {
				closeAll()
				return nil, err
			}
			tasks = append(tasks, func(ctx context.Context) error {
				for {
					select {
					case <-ctx.Done():
						return ctx.Err()
					case m, ok := <-messages:
						if !ok {
							return fmt.Errorf("RabbitMQ consumer closed for %s", name)
						}
						if err := receive("", m.Body); err != nil {
							return err
						}
						if err := m.Ack(false); err != nil {
							return err
						}
					}
				}
			})
		}
		return func() error {
			defer closeAll()
			return parallelFeeds(ctx, tasks)()
		}, nil
	}
}

func queueIndex(name string, count int) int {
	hash := fnv.New32a()
	_, _ = hash.Write([]byte(name))
	return int(hash.Sum32() % uint32(count))
}

func verifyQueuePayload(cfg bench.Config, index, queues int, payload []byte) error {
	stream, seq, err := payloadIdentity(payload)
	if err != nil {
		return err
	}
	name := workload.Name(cfg.Namespace, stream)
	if queueIndex(name, queues) != index || seq != 0 {
		return fmt.Errorf("unexpected queue %d head for %s at sequence %d", index, name, seq)
	}
	return verifyReadback(cfg, name, payload)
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
