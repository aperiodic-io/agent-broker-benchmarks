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

func openArtemis(ctx context.Context, nodes []string) (Target, error) {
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
			return verifyArtemis(ctx, cfg, nodes, len(senders))
		},
		Evidence: map[string]any{"api": "AMQP 1.0 Accepted for an unsettled durable send",
			"stable_copies": 3, "synchronous_mirrors": 2, "mirrors_read_back": 2, "queues": len(senders)},
	}, nil
}

func verifyArtemis(ctx context.Context, cfg bench.Config, nodes []string, queues int) (int, error) {
	// Every addressed bucket has received at least one event if a stream hash
	// maps to it. Check the queue head directly on each node.
	used := make([]bool, queues)
	for i := range cfg.Streams {
		used[queueIndex(workload.Name(cfg.Namespace, uint32(i)), queues)] = true
	}
	count := 0
	for _, node := range nodes {
		n, err := verifyArtemisNode(ctx, cfg, node, used)
		count += n
		if err != nil {
			return count, err
		}
	}
	return count, nil
}

func verifyArtemisNode(ctx context.Context, cfg bench.Config, node string, used []bool) (int, error) {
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
		receiver, err := session.NewReceiver(ctx, fmt.Sprintf("agent-%02d", i), &amqp.ReceiverOptions{Credit: 1})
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
