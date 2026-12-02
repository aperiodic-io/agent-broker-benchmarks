// Package bench runs a fixed-work workload through a broker's durability barrier.
package bench

import (
	"context"
	"errors"
	"fmt"
	"math"
	"regexp"
	"slices"
	"sync"
	"time"

	"github.com/aperiodic-io/agent-broker-benchmarks/internal/workload"
)

const PrimingEvents = 2

var namespace = regexp.MustCompile("^[a-z][a-z0-9]{0,23}$")

type Publisher interface {
	// Success means the adapter has observed its configured stable-storage barrier.
	Append(context.Context, string, workload.Event) error
}

type Config struct {
	Namespace string `json:"namespace"`
	Streams   int    `json:"streams"`
	Workers   int    `json:"workers"`
	Rounds    int    `json:"rounds"`
	Seed      uint64 `json:"seed"`
}

func (c Config) Validate() error {
	if !namespace.MatchString(c.Namespace) {
		return errors.New("namespace must start with a lowercase letter followed by at most 23 lowercase alphanumerics")
	}
	if c.Streams <= 0 || c.Streams > 50000 || c.Workers <= 0 || c.Workers > 2048 || c.Rounds <= 0 || c.Rounds > 10000 {
		return errors.New("invalid stream, worker, or round count")
	}
	return nil
}

type Count struct {
	Events uint64 `json:"events"`
	Bytes  uint64 `json:"bytes"`
}

type Result struct {
	Config
	Workload     string             `json:"workload"`
	Primed       uint64             `json:"primed"`
	PrimeSeconds float64            `json:"prime_seconds"`
	Events       uint64             `json:"events"`
	PayloadBytes uint64             `json:"payload_bytes"`
	Seconds      float64            `json:"seconds"`
	EventsPerSec float64            `json:"events_per_second"`
	MiBPerSec    float64            `json:"payload_mib_per_second"`
	LatencyMS    map[string]float64 `json:"ack_latency_ms"`
	EventKinds   map[string]Count   `json:"event_kinds"`
}

type stage struct {
	kinds   map[string]Count
	samples []time.Duration
}

func Run(ctx context.Context, cfg Config, newPublisher func(int) Publisher, phase func(string)) (Result, error) {
	return RunLive(ctx, cfg, newPublisher, phase, nil)
}

func RunLive(ctx context.Context, cfg Config, newPublisher func(int) Publisher, phase func(string), live *Live) (Result, error) {
	if err := cfg.Validate(); err != nil {
		return Result{}, err
	}
	n := min(cfg.Workers, cfg.Streams)
	publishers := make([]Publisher, n)
	for i := range publishers {
		publishers[i] = newPublisher(i)
	}
	g := workload.New(cfg.Seed)
	do := func(first, rounds int, measured bool) ([]stage, error) {
		ctx, cancel := context.WithCancelCause(ctx)
		defer cancel(nil)
		out := make([]stage, n)
		var wg sync.WaitGroup
		for worker, publisher := range publishers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				result := stage{kinds: make(map[string]Count)}
				out[worker] = result
				var buffer []byte // reused: an append is done with its payload once it returns
				for seq := first; seq < first+rounds; seq++ {
					for i := worker; i < cfg.Streams; i += n {
						if ctx.Err() != nil {
							return
						}
						name := workload.Name(cfg.Namespace, uint32(i))
						event := g.AppendEvent(buffer[:0], uint32(i), uint64(seq))
						if cap(event.Payload) <= 256<<10 { // Never hold the rare huge buffer.
							buffer = event.Payload
						}
						if live != nil {
							live.Before(event)
						}
						begin := time.Now()
						err := publisher.Append(ctx, name, event)
						elapsed := time.Since(begin)
						if err != nil {
							cancel(fmt.Errorf("%s event %d: %w", name, seq, err))
							return
						}
						if measured {
							count := result.kinds[event.Kind]
							count.Events++
							count.Bytes += uint64(len(event.Payload))
							result.kinds[event.Kind] = count
							result.samples = append(result.samples, elapsed)
						}
					}
				}
				out[worker] = result
			}()
		}
		wg.Wait()
		return out, context.Cause(ctx)
	}
	if phase != nil {
		phase("prime")
	}
	start := time.Now()
	if _, err := do(0, PrimingEvents, false); err != nil {
		return Result{}, err
	}
	primeSeconds := time.Since(start).Seconds()
	if live != nil {
		ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
		err := live.Wait(ctx, PrimingEvents)
		cancel()
		if err != nil {
			return Result{}, fmt.Errorf("prime both subscribers: %w", err)
		}
	}
	if phase != nil {
		phase("measure")
	}
	start = time.Now()
	stages, err := do(PrimingEvents, cfg.Rounds, true)
	seconds := time.Since(start).Seconds()
	if err != nil {
		return Result{}, err
	}
	if phase != nil {
		phase("done")
	}
	out := Result{Config: cfg, Workload: workload.Version, Primed: uint64(cfg.Streams * PrimingEvents),
		PrimeSeconds: primeSeconds, Seconds: seconds, EventKinds: make(map[string]Count)}
	var samples []time.Duration
	for _, value := range stages {
		samples = append(samples, value.samples...)
		for kind, count := range value.kinds {
			total := out.EventKinds[kind]
			total.Events += count.Events
			total.Bytes += count.Bytes
			out.EventKinds[kind] = total
			out.Events += count.Events
			out.PayloadBytes += count.Bytes
		}
	}
	if out.Events != uint64(cfg.Streams)*uint64(cfg.Rounds) {
		return Result{}, fmt.Errorf("acknowledged %d events, expected %d", out.Events, cfg.Streams*cfg.Rounds)
	}
	slices.Sort(samples)
	out.LatencyMS = map[string]float64{}
	for label, p := range map[string]float64{"p50": .5, "p95": .95, "p99": .99, "p999": .999, "max": 1} {
		out.LatencyMS[label] = float64(samples[int(math.Ceil(float64(len(samples))*p))-1]) / float64(time.Millisecond)
	}
	out.EventsPerSec = float64(out.Events) / seconds
	out.MiBPerSec = float64(out.PayloadBytes) / seconds / (1024 * 1024)
	return out, nil
}
