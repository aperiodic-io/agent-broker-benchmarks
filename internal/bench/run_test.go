package bench

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/aperiodic-io/agent-broker-benchmarks/internal/workload"
)

type fake struct {
	mu   sync.Mutex
	next map[string]uint64
	fail bool
}

func (f *fake) Append(_ context.Context, name string, event workload.Event) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fail && event.Sequence >= 2 {
		return errors.New("stable-storage barrier failed")
	}
	if event.Sequence != f.next[name] {
		return errors.New("stream reordered")
	}
	f.next[name]++
	return nil
}

func TestEveryStreamIsPrimedAndMeasured(t *testing.T) {
	f := &fake{next: make(map[string]uint64)}
	cfg := Config{Namespace: "test", Streams: 100, Workers: 11, Rounds: 14, Seed: 42}
	result, err := Run(context.Background(), cfg, func(int) Publisher { return f }, nil)
	if err != nil {
		t.Fatal(err)
	}
	if result.Events != 1400 || result.Streams != 100 || result.Primed != 200 || result.PayloadBytes == 0 {
		t.Fatalf("incorrect counters: %+v", result)
	}
	for stream, next := range f.next {
		if next != 16 {
			t.Fatalf("%s: only %d appends", stream, next)
		}
	}
}

func TestFailedDurabilityCannotProduceASuccessfulRow(t *testing.T) {
	f := &fake{next: make(map[string]uint64), fail: true}
	result, err := Run(context.Background(), Config{Namespace: "test", Streams: 100, Workers: 11, Rounds: 14},
		func(int) Publisher { return f }, nil)
	if err == nil || result.Events != 0 {
		t.Fatalf("failed write was accepted: %+v %v", result, err)
	}
}
