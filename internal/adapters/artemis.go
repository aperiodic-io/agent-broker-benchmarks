package adapters

import (
	"bytes"
	"context"
	"fmt"
	"time"

	amqp "github.com/Azure/go-amqp"

	"github.com/aperiodic-io/agent-broker-benchmarks/internal/bench"
	"github.com/aperiodic-io/agent-broker-benchmarks/internal/workload"
)

func openArtemis(ctx context.Context, nodes []string, live bool) (Target, error) {
	setup, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	conn, err := amqp.Dial(setup, "amqp://"+nodes[0], &amqp.ConnOptions{SASLType: amqp.SASLTypeAnonymous()})
	if err != nil {
		return Target{}, err
	}
	session, err := conn.NewSession(setup, nil)
	if err != nil {
		_ = conn.Close()
		return Target{}, err
	}
	settlement := amqp.SenderSettleModeUnsettled
	options := &amqp.SenderOptions{SettlementMode: &settlement}
	check, err := session.NewSender(setup, "agent-check", options)
	probe := []byte("synchronous mirror readiness check")
	if err == nil {
		err = settledArtemisSend(setup, check, probe)
	}
	if err != nil {
		_ = conn.Close()
		return Target{}, err
	}
	_ = check.Close(setup)
	for _, node := range nodes[1:] {
		if err := readArtemisProbe(setup, node, probe); err != nil {
			_ = conn.Close()
			return Target{}, fmt.Errorf("verify Artemis mirror %s: %w", node, err)
		}
	}
	var senders [12]*amqp.Sender
	for i := range senders {
		link, err := session.NewSender(setup, fmt.Sprintf("agent-%02d", i), options)
		if err != nil {
			_ = conn.Close()
			return Target{}, err
		}
		senders[i] = link
	}
	return Target{
		Writer: func(_ int) bench.Publisher {
			return writer(func(ctx context.Context, name string, ev workload.Event) error {
				return settledArtemisSend(ctx, senders[queueIndex(name, len(senders))], ev.Payload)
			})
		},
		Close: func() { _ = conn.Close() },
		Verify: func(ctx context.Context, cfg bench.Config) (int, error) {
			targets := nodes
			if live {
				targets = nodes[1:] // The primary's two queues were drained by the live subscribers.
			}
			return verifyArtemis(ctx, cfg, targets, len(senders), live)
		},
		Follow: artemisFollowers(conn, len(senders)),
		Evidence: map[string]any{"api": "AMQP 1.0 Accepted for an unsettled durable send",
			"stable_copies": 3, "synchronous_mirrors": 2, "mirrors_read_back": 2, "queues": len(senders)},
	}, nil
}

func verifyArtemis(ctx context.Context, cfg bench.Config, nodes []string, queues int, live bool) (int, error) {
	// Every addressed bucket has received at least one event if a stream hash
	// maps to it. Check the queue head directly on each node.
	used := make([]bool, queues)
	for i := range cfg.Streams {
		used[queueIndex(workload.Name(cfg.Namespace, uint32(i)), queues)] = true
	}
	count := 0
	for _, node := range nodes {
		n, err := verifyArtemisNode(ctx, cfg, node, used, live)
		count += n
		if err != nil {
			return count, err
		}
	}
	return count, nil
}

func verifyArtemisNode(ctx context.Context, cfg bench.Config, node string, used []bool, live bool) (int, error) {
	conn, err := amqp.Dial(ctx, "amqp://"+node, &amqp.ConnOptions{SASLType: amqp.SASLTypeAnonymous()})
	if err != nil {
		return 0, err
	}
	defer conn.Close()
	session, err := conn.NewSession(ctx, nil)
	if err != nil {
		return 0, err
	}
	count := 0
	for i, populated := range used {
		if !populated {
			continue
		}
		address := fmt.Sprintf("agent-%02d", i)
		if live {
			address = artemisQueue(i, 0)
		}
		receiver, err := session.NewReceiver(ctx, address, &amqp.ReceiverOptions{Credit: 1})
		if err != nil {
			return count, err
		}
		got, err := receiver.Receive(ctx, nil)
		if err != nil {
			return count, err
		}
		if err := verifyQueuePayload(cfg, i, len(used), got.GetData()); err != nil {
			return count, err
		}
		count++
	}
	return count, nil
}

func artemisQueue(index, copy int) string {
	address := fmt.Sprintf("agent-%02d", index)
	queue := address
	if copy == 1 {
		queue += "-b"
	}
	return address + "::" + queue
}

func artemisFollowers(conn *amqp.Conn, queues int) bench.OpenFollower {
	return func(ctx context.Context, _ bench.Config, copy int, receive bench.Delivery) (func() error, error) {
		session, err := conn.NewSession(ctx, nil)
		if err != nil {
			return nil, err
		}
		closeSession := func() {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			_ = session.Close(ctx)
		}
		var tasks []func(context.Context) error
		for i := range queues {
			r, err := session.NewReceiver(ctx, artemisQueue(i, copy), &amqp.ReceiverOptions{Credit: 256})
			if err != nil {
				closeSession()
				return nil, err
			}
			tasks = append(tasks, func(ctx context.Context) error {
				for {
					m, err := r.Receive(ctx, nil)
					if err != nil {
						return err
					}
					if err := receive("", m.GetData()); err != nil {
						return err
					}
					if err := r.AcceptMessage(ctx, m); err != nil {
						return err
					}
				}
			})
		}
		return func() error {
			defer closeSession()
			return parallelFeeds(ctx, tasks)()
		}, nil
	}
}

func settledArtemisSend(ctx context.Context, sender *amqp.Sender, payload []byte) error {
	msg := amqp.NewMessage(payload)
	msg.Header = &amqp.MessageHeader{Durable: true}
	receipt, err := sender.SendWithReceipt(ctx, msg, nil)
	if err != nil {
		return err
	}
	state, err := receipt.Wait(ctx)
	if err != nil {
		return err
	}
	if _, ok := state.(*amqp.StateAccepted); !ok {
		return fmt.Errorf("Artemis delivery did not settle as Accepted: %v", state)
	}
	return nil
}

func readArtemisProbe(ctx context.Context, node string, expected []byte) error {
	conn, err := amqp.Dial(ctx, "amqp://"+node, &amqp.ConnOptions{SASLType: amqp.SASLTypeAnonymous()})
	if err != nil {
		return err
	}
	defer conn.Close()
	session, err := conn.NewSession(ctx, nil)
	if err != nil {
		return err
	}
	receiver, err := session.NewReceiver(ctx, "agent-check", nil)
	if err != nil {
		return err
	}
	got, err := receiver.Receive(ctx, nil)
	if err != nil {
		return err
	}
	if !bytes.Equal(got.GetData(), expected) {
		return fmt.Errorf("Artemis mirror byte mismatch: got %d bytes", len(got.GetData()))
	}
	return receiver.AcceptMessage(ctx, got)
}
