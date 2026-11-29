package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/aperiodic-io/agent-broker-benchmarks/internal/adapters"
	"github.com/aperiodic-io/agent-broker-benchmarks/internal/bench"
	"github.com/aperiodic-io/agent-broker-benchmarks/internal/workload"
)

func run() error {
	broker := flag.String("broker", "", "broker adapter")
	endpoints := flag.String("endpoints", "", "three comma-separated broker endpoints")
	corpus := flag.Bool("corpus", false, "emit generated JSON records instead of connecting")
	cfg := bench.Config{}
	flag.StringVar(&cfg.Namespace, "namespace", "run", "fresh name prefix")
	flag.IntVar(&cfg.Streams, "streams", 100, "simultaneous logical streams")
	flag.IntVar(&cfg.Workers, "workers", 128, "maximum appends in flight across all streams")
	flag.IntVar(&cfg.Rounds, "rounds", 14, "measured appends per stream")
	flag.Uint64Var(&cfg.Seed, "seed", 20261128, "payload generator seed")
	timeout := flag.Duration("timeout", 20*time.Minute, "overall deadline including provisioning and priming")
	flag.Parse()
	if err := cfg.Validate(); err != nil {
		return err
	}
	enc := json.NewEncoder(os.Stdout)
	if *corpus {
		g := workload.New(cfg.Seed)
		for seq := 0; seq < cfg.Rounds+bench.PrimingEvents; seq++ {
			for i := 0; i < cfg.Streams; i++ {
				if err := enc.Encode(json.RawMessage(g.Event(uint32(i), uint64(seq)).Payload)); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if *broker == "" || *endpoints == "" || *timeout <= 0 {
		return errors.New("a broker, endpoints, and a positive deadline are required")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	target, err := adapters.Open(ctx, *broker, strings.Split(*endpoints, ","), cfg.Namespace,
		os.Getenv("AGENT_BENCH_TOKEN"), min(cfg.Streams, cfg.Workers))
	if err != nil {
		return err
	}
	defer target.Close()
	var encodeErr error
	measured, err := bench.Run(ctx, cfg, target.Writer, func(name string) {
		if encodeErr == nil {
			encodeErr = enc.Encode(map[string]string{"type": "phase", "phase": name})
			if encodeErr != nil {
				cancel()
			}
		}
	})
	if encodeErr != nil {
		return encodeErr
	}
	if err != nil {
		return err
	}
	output := map[string]any{"type": "result", "broker": *broker, "evidence": target.Evidence,
		"verified_payloads": nil, "result": measured}
	if target.Verify != nil {
		if err := enc.Encode(map[string]string{"type": "phase", "phase": "verify"}); err != nil {
			return err
		}
		verifyTimeout := 60 * time.Second
		if *broker == "robustmq" {
			verifyTimeout = 10 * time.Minute
		}
		verify, done := context.WithTimeout(ctx, verifyTimeout)
		defer done()
		count, err := target.Verify(verify, cfg)
		output["verified_payloads"] = count
		if err != nil {
			failure := fmt.Errorf("untimed readback after %d inspected events: %w", count, err)
			output["verification_error"] = failure.Error()
			if encodeErr := enc.Encode(output); encodeErr != nil {
				return errors.Join(failure, encodeErr)
			}
			return failure
		}
	}
	return enc.Encode(output)
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
