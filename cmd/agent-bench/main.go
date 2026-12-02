package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"runtime/debug"
	"runtime/pprof"
	"strings"
	"syscall"
	"time"

	"github.com/aperiodic-io/agent-broker-benchmarks/internal/adapters"
	"github.com/aperiodic-io/agent-broker-benchmarks/internal/bench"
	"github.com/aperiodic-io/agent-broker-benchmarks/internal/workload"
)

func run() error {
	broker := flag.String("broker", "", "broker adapter")
	endpoints := flag.String("endpoints", "", "comma-separated broker endpoints: three, or three or six for Precog")
	corpus := flag.Bool("corpus", false, "emit generated JSON records instead of connecting")
	followers := flag.Int("followers", 0, "independent live subscribers per stream (0 or 2)")
	cfg := bench.Config{}
	flag.StringVar(&cfg.Namespace, "namespace", "run", "fresh name prefix")
	flag.IntVar(&cfg.Streams, "streams", 100, "simultaneous logical streams")
	flag.IntVar(&cfg.Workers, "workers", 128, "maximum appends in flight across all streams")
	flag.IntVar(&cfg.Rounds, "rounds", 14, "measured appends per stream")
	flag.Uint64Var(&cfg.Seed, "seed", 20261128, "payload generator seed")
	timeout := flag.Duration("timeout", 20*time.Minute, "overall deadline including provisioning and priming")
	profile := flag.String("profile", workload.Version, "workload profile: "+workload.Version+", "+
		workload.PacedVersion+", "+workload.BurstVersion+" or "+workload.DeltasVersion+" (hypothetical)")
	paced := bench.PacedConfig{}
	flag.IntVar(&paced.Sessions, "sessions", 1000, "timed profiles: concurrently active sessions")
	flag.DurationVar(&paced.Warmup, "warmup", time.Minute, "timed profiles: unmeasured warm-up")
	flag.DurationVar(&paced.Duration, "duration", 5*time.Minute, "timed profiles: measurement window")
	flag.DurationVar(&paced.Stagger, "stagger", 0, "timed profiles: uniform spread of session starts (0: stationary equilibrium start)")
	flag.DurationVar(&paced.GapCap, "gap-cap", 900*time.Second, "timed profiles: longest gap drawn")
	flag.DurationVar(&paced.Window, "burst-window", 10*time.Millisecond, "batched profiles: co-written gap")
	flag.DurationVar(&paced.Linger, "linger", 0, "batched profiles: merge records due within this of a group's first")
	flag.DurationVar(&paced.Target, "p99-target", 50*time.Millisecond, "timed profiles: p99 scheduled-to-ack target")
	flag.DurationVar(&paced.MaxLag, "max-lag", 5*time.Millisecond, "timed profiles: p99 scheduling lag limit")
	flag.BoolVar(&adapterOptions.PrecogCompression, "precog-compression", true,
		"Precog: keep the client's default lz4 batch compression (false sends uncompressed batches)")
	flag.Parse()
	// The driver's live heap is small and its allocation rate high, so the
	// default GC target spends a large share of client CPU on marking. A
	// larger target trades memory for that CPU, the same for every broker.
	if os.Getenv("GOGC") == "" {
		debug.SetGCPercent(400)
	}
	// A CPU profile for tuning the driver; set only by hand, never by the runner.
	if path := os.Getenv("AGENT_BENCH_CPUPROFILE"); path != "" {
		f, err := os.Create(path)
		if err != nil {
			return err
		}
		if err := pprof.StartCPUProfile(f); err != nil {
			return err
		}
		defer pprof.StopCPUProfile()
	}
	if workload.Timed(*profile) {
		return runTimed(*profile, paced, cfg, *broker, *endpoints, *corpus, *followers, *timeout)
	}
	if *profile != workload.Version {
		return fmt.Errorf("unknown profile %q", *profile)
	}
	if err := cfg.Validate(); err != nil {
		return err
	}
	if *followers != 0 && (*followers != bench.LiveCopies || cfg.Streams*(cfg.Rounds+bench.PrimingEvents) > 2_000_000) {
		return errors.New("live workload requires two subscribers and at most two million events per copy")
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
		os.Getenv("AGENT_BENCH_TOKEN"), min(cfg.Streams, cfg.Workers), *followers != 0, adapterOptions)
	if err != nil {
		return err
	}
	defer target.Close()
	var live *bench.Live
	if *followers != 0 {
		live = bench.NewLive(cfg)
		liveCtx, closeFollowers, err := live.Open(ctx, target.Follow)
		if err != nil {
			return err
		}
		defer closeFollowers()
		ctx = liveCtx
	}
	var encodeErr error
	measured, err := bench.RunLive(ctx, cfg, target.Writer, func(name string) {
		if encodeErr == nil {
			encodeErr = enc.Encode(map[string]string{"type": "phase", "phase": name})
			if encodeErr != nil {
				cancel()
			}
		}
	}, live)
	if encodeErr != nil {
		return encodeErr
	}
	if err != nil {
		return err
	}
	output := map[string]any{"type": "result", "broker": *broker, "evidence": target.Evidence,
		"verified_payloads": nil, "result": measured}
	if live != nil {
		if err := enc.Encode(map[string]string{"type": "phase", "phase": "drain"}); err != nil {
			return err
		}
		start := time.Now()
		drain, done := context.WithTimeout(ctx, 2*time.Minute)
		err := live.Wait(drain, cfg.Rounds+bench.PrimingEvents)
		done()
		elapsed := time.Since(start).Seconds()
		report := live.Report()
		report.DrainSeconds = elapsed
		output["live"] = report
		if err != nil {
			output["verification_error"] = err.Error()
			return errors.Join(err, enc.Encode(output))
		}
	}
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
		count, err := target.Verify(verify, cfg.Expect())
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

// adapterOptions holds broker-specific settings named by flags.
var adapterOptions adapters.Options

func runTimed(profile string, cfg bench.PacedConfig, fixed bench.Config, broker, endpoints string,
	corpus bool, followers int, timeout time.Duration) error {
	cfg.Profile, cfg.Namespace, cfg.Seed = profile, fixed.Namespace, fixed.Seed
	cfg.Lanes = fixed.Workers
	explicit := false
	flag.Visit(func(f *flag.Flag) { explicit = explicit || f.Name == "workers" })
	if !explicit {
		cfg.Lanes = 1024
	}
	if err := cfg.Validate(); err != nil {
		return err
	}
	if followers != 0 {
		return errors.New("live subscribers are only defined for " + workload.Version)
	}
	enc := json.NewEncoder(os.Stdout)
	if corpus {
		return timedCorpus(enc, cfg)
	}
	if broker == "" || endpoints == "" || timeout <= 0 {
		return errors.New("a broker, endpoints, and a positive deadline are required")
	}
	if timeout < cfg.Warmup+cfg.Duration+time.Minute {
		return errors.New("the deadline must cover warm-up, measurement and a minute for drain and readback")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	target, err := adapters.Open(ctx, broker, strings.Split(endpoints, ","), cfg.Namespace,
		os.Getenv("AGENT_BENCH_TOKEN"), cfg.Lanes, false, adapterOptions)
	if err != nil {
		return err
	}
	defer target.Close()
	var encodeErr error
	measured, exp, err := bench.RunPaced(ctx, cfg, target.Writer, func(name string) {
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
	output := map[string]any{"type": "result", "broker": broker, "evidence": target.Evidence,
		"verified_payloads": nil, "result": measured}
	if errors.Is(err, bench.ErrClientLimited) {
		// Keep the evidence; the runner never publishes a client-limited row.
		output["client_error"] = err.Error()
		return errors.Join(err, enc.Encode(output))
	}
	if err != nil {
		return err
	}
	if target.Verify != nil {
		if err := enc.Encode(map[string]string{"type": "phase", "phase": "verify"}); err != nil {
			return err
		}
		verifyTimeout := 60 * time.Second
		if broker == "robustmq" {
			verifyTimeout = 10 * time.Minute
		}
		verify, done := context.WithTimeout(ctx, verifyTimeout)
		defer done()
		count, err := target.Verify(verify, exp)
		output["verified_payloads"] = count
		sample := exp.Sample(16)
		sampled := 0
		for _, id := range sample {
			sampled += exp.Events(id)
		}
		// The audit checks readback coverage against these.
		output["readback_streams"], output["readback_sample_events"] = len(sample), sampled
		if err != nil {
			failure := fmt.Errorf("untimed readback after %d inspected events: %w", count, err)
			output["verification_error"] = failure.Error()
			return errors.Join(failure, enc.Encode(output))
		}
	}
	return enc.Encode(output)
}

// timedCorpus emits the schedule without payload bytes: one line per record
// scheduled before the end of the measurement window.
func timedCorpus(enc *json.Encoder, cfg bench.PacedConfig) error {
	g := workload.New(cfg.Seed)
	end := cfg.Warmup + cfg.Duration
	for slot := 0; slot < cfg.Sessions; slot++ {
		c := cfg.Start(uint32(slot))
		group := 0
		left := 0
		for c.At < end {
			if left == 0 {
				_, left = cfg.GroupEnd(c, bench.MaxGroup)
				group++
			}
			left--
			e := g.Event(c.Stream, c.Seq)
			if err := enc.Encode(map[string]any{"slot": slot, "stream": c.Stream, "seq": c.Seq,
				"scheduled_ms": float64(c.At) / float64(time.Millisecond), "group": group,
				"kind": e.Kind, "bytes": len(e.Payload)}); err != nil {
				return err
			}
			if err := cfg.Advance(&c); err != nil {
				return err
			}
		}
	}
	return nil
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
