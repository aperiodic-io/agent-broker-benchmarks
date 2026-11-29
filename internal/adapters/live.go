package adapters

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	iggy "github.com/apache/iggy/foreign/go/contracts"
	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/aperiodic-io/agent-broker-benchmarks/internal/bench"
	"github.com/aperiodic-io/agent-broker-benchmarks/internal/workload"
)

func parallelFeeds(ctx context.Context, tasks []func(context.Context) error) func() error {
	return func() error {
		ctx, cancel := context.WithCancelCause(ctx)
		defer cancel(nil)
		var wg sync.WaitGroup
		for _, task := range tasks {
			wg.Go(func() {
				if err := task(ctx); err != nil && ctx.Err() == nil {
					cancel(err)
				}
			})
		}
		wg.Wait()
		return context.Cause(ctx)
	}
}

func natsFollowers(stream jetstream.Stream) bench.OpenFollower {
	return func(ctx context.Context, _ bench.Config, _ int, receive bench.Delivery) (func() error, error) {
		c, err := stream.CreateConsumer(ctx, jetstream.ConsumerConfig{
			DeliverPolicy: jetstream.DeliverAllPolicy, AckPolicy: jetstream.AckNonePolicy,
			MemoryStorage: true, InactiveThreshold: 5 * time.Minute,
		})
		if err != nil {
			return nil, err
		}
		messages, err := c.Messages(jetstream.PullMaxMessages(256))
		if err != nil {
			return nil, err
		}
		return func() error {
			defer messages.Stop()
			for {
				m, err := messages.Next(jetstream.NextContext(ctx))
				if err != nil {
					return err
				}
				if err := receive(m.Subject(), m.Data()); err != nil {
					return err
				}
			}
		}, nil
	}
}

func kafkaFollowers(nodes []string, topic string, partitions int) bench.OpenFollower {
	return func(ctx context.Context, _ bench.Config, _ int, receive bench.Delivery) (func() error, error) {
		offsets := make(map[int32]kgo.Offset, partitions)
		for p := range partitions {
			offsets[int32(p)] = kgo.NewOffset().AtStart()
		}
		c, err := kgo.NewClient(kgo.SeedBrokers(nodes...), kgo.FetchMaxWait(50*time.Millisecond),
			kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: offsets}))
		if err != nil {
			return nil, err
		}
		return func() error {
			defer c.Close()
			for ctx.Err() == nil {
				fetches := c.PollFetches(ctx)
				if errs := fetches.Errors(); len(errs) > 0 {
					return errs[0].Err
				}
				iter := fetches.RecordIter()
				for !iter.Done() {
					r := iter.Next()
					if err := receive(string(r.Key), r.Value); err != nil {
						return err
					}
				}
			}
			return ctx.Err()
		}, nil
	}
}

func redisFollowers(address string) bench.OpenFollower {
	return func(ctx context.Context, cfg bench.Config, _ int, receive bench.Delivery) (func() error, error) {
		const chunk = 256
		groups := (cfg.Streams + chunk - 1) / chunk
		c := redis.NewClient(&redis.Options{Addr: address, MaxRetries: -1, PoolSize: groups + 4,
			ContextTimeoutEnabled: true, ReadTimeout: 30 * time.Second})
		tasks := make([]func(context.Context) error, 0, groups)
		for first := 0; first < cfg.Streams; first += chunk {
			n := min(chunk, cfg.Streams-first)
			args := make([]string, 2*n)
			ix := make(map[string]int, n)
			for i := range n {
				name := workload.Name(cfg.Namespace, uint32(first+i))
				args[i], args[n+i], ix[name] = name, "0-0", n+i
			}
			tasks = append(tasks, func(ctx context.Context) error {
				for ctx.Err() == nil {
					data, err := c.XRead(ctx, &redis.XReadArgs{Streams: args, Count: 128, Block: 100 * time.Millisecond}).Result()
					if errors.Is(err, redis.Nil) {
						continue
					}
					if err != nil {
						return err
					}
					for _, stream := range data {
						i, present := ix[stream.Stream]
						if !present {
							return fmt.Errorf("unexpected Redis stream %q", stream.Stream)
						}
						for _, msg := range stream.Messages {
							event, ok := msg.Values["event"].(string)
							if !ok {
								return errors.New("Redis live event missing payload")
							}
							if err := receive(stream.Stream, []byte(event)); err != nil {
								return err
							}
							args[i] = msg.ID
						}
					}
				}
				return ctx.Err()
			})
		}
		return func() error {
			defer c.Close()
			return parallelFeeds(ctx, tasks)()
		}, nil
	}
}

func pulsarFollowers(client pulsar.Client, topic string, partitions int) bench.OpenFollower {
	return func(ctx context.Context, _ bench.Config, _ int, receive bench.Delivery) (func() error, error) {
		readers := make([]pulsar.Reader, 0, partitions)
		closeAll := func() {
			for _, r := range readers {
				r.Close()
			}
		}
		tasks := make([]func(context.Context) error, 0, partitions)
		for p := range partitions {
			r, err := client.CreateReader(pulsar.ReaderOptions{
				Topic: fmt.Sprintf("%s-partition-%d", topic, p), StartMessageID: pulsar.EarliestMessageID(),
				ReceiverQueueSize: 256,
			})
			if err != nil {
				closeAll()
				return nil, err
			}
			readers = append(readers, r)
			tasks = append(tasks, func(ctx context.Context) error {
				for {
					m, err := r.Next(ctx)
					if err != nil {
						return err
					}
					if err := receive(m.Key(), m.Payload()); err != nil {
						return err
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

func iggyFollowers(connect func(context.Context, int) (iggy.Client, error), stream, topic iggy.Identifier,
	partitions []uint32) bench.OpenFollower {
	return func(ctx context.Context, _ bench.Config, copy int, receive bench.Delivery) (func() error, error) {
		clients := make([]iggy.Client, 0, len(partitions))
		closeAll := func() {
			for _, client := range clients {
				_ = client.Close()
			}
		}
		var tasks []func(context.Context) error
		for i, part := range partitions {
			client, err := connect(ctx, i+copy)
			if err != nil {
				closeAll()
				return nil, err
			}
			clients = append(clients, client)
			tasks = append(tasks, func(ctx context.Context) error {
				offset := uint64(0)
				ticker := time.NewTicker(5 * time.Millisecond)
				defer ticker.Stop()
				for ctx.Err() == nil {
					got, err := client.PollMessages(ctx, stream, topic, iggy.DefaultConsumer(),
						iggy.OffsetPollingStrategy(offset), 128, false, &part)
					if err != nil {
						return err
					}
					if len(got.Messages) == 0 {
						select {
						case <-ctx.Done():
							return ctx.Err()
						case <-ticker.C:
							continue
						}
					}
					for _, m := range got.Messages {
						if m.Header.Offset != offset {
							return fmt.Errorf("Iggy partition %d read offset %d, expected %d", part, m.Header.Offset, offset)
						}
						if err := receive("", m.Payload); err != nil {
							return err
						}
						offset++
					}
				}
				return ctx.Err()
			})
		}
		return func() error {
			defer closeAll()
			return parallelFeeds(ctx, tasks)()
		}, nil
	}
}
