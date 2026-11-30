package bench

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"sync"
	"testing"
	"time"

	"github.com/aperiodic-io/agent-broker-benchmarks/internal/workload"
)

type slowStore struct {
	mu       sync.Mutex
	delay    time.Duration
	next     map[string]uint64
	busy     map[string]bool
	requests int
	failAt   int
}

func newSlowStore(delay time.Duration) *slowStore {
	return &slowStore{delay: delay, next: map[string]uint64{}, busy: map[string]bool{}}
}

func (f *slowStore) write(name string, events []workload.Event) error {
	f.mu.Lock()
	if f.busy[name] {
		f.mu.Unlock()
		return errors.New("two appends in flight on one stream")
	}
	f.busy[name] = true
	f.requests++
	fail := f.failAt > 0 && f.requests >= f.failAt
	f.mu.Unlock()
	time.Sleep(f.delay)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.busy[name] = false
	if fail {
		return errors.New("stable-storage barrier failed")
	}
	for _, e := range events {
		if e.Sequence != f.next[name] || name != workload.Name("test", e.Stream) ||
			string(e.Payload) != string(workload.New(5).Event(e.Stream, e.Sequence).Payload) {
			return fmt.Errorf("%s: record %d out of order or changed", name, e.Sequence)
		}
		f.next[name]++
	}
	return nil
}

type single struct{ *slowStore }

func (p single) Append(_ context.Context, name string, e workload.Event) error {
	return p.write(name, []workload.Event{e})
}

type batching struct{ single }

func (p batching) AppendBatch(_ context.Context, name string, events []workload.Event) error {
	return p.write(name, events)
}

func pacedConfig(profile string, sessions int) PacedConfig {
	return PacedConfig{
		Schedule: workload.Schedule{Profile: profile, Seed: 5, Sessions: sessions, Stagger: 500 * time.Millisecond,
			GapCap: 900 * time.Second, Window: 10 * time.Millisecond},
		Namespace: "test", Lanes: 4096, Warmup: 500 * time.Millisecond, Duration: time.Second,
		// The production guard is 5 ms; a shared test machine needs headroom.
		Target: 50 * time.Millisecond, MaxLag: 25 * time.Millisecond,
	}
}

func TestPacedRunSendsEveryScheduledRecordInOrder(t *testing.T) {
	store := newSlowStore(time.Millisecond)
	cfg := pacedConfig(workload.PacedVersion, 3000)
	var phases []string
	result, exp, err := RunPaced(context.Background(), cfg, func(int) Publisher { return single{store} },
		func(p string) { phases = append(phases, p) })
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(phases) != "[warmup measure done drain]" {
		t.Fatalf("phases %v", phases)
	}
	// Every record scheduled before the window closed, and nothing else, was acknowledged.
	want := map[uint32]int{}
	for slot := uint32(0); slot < 3000; slot++ {
		c := cfg.Start(slot)
		for c.At < cfg.Warmup+cfg.Duration {
			want[c.Stream]++
			if err := cfg.Advance(&c); err != nil {
				t.Fatal(err)
			}
		}
	}
	got := map[uint32]int{}
	for _, id := range exp.IDs() {
		got[id] = exp.Events(id)
		if store.next[workload.Name("test", id)] != uint64(exp.Events(id)) {
			t.Fatalf("stream %d: stored %d, expected %d", id, store.next[workload.Name("test", id)], exp.Events(id))
		}
	}
	if !maps.Equal(got, want) || result.TotalEvents != uint64(exp.Total()) || result.StoredStreams != len(want) {
		t.Fatalf("acknowledged %d records on %d streams, scheduled %d streams", result.TotalEvents, len(got), len(want))
	}
	if result.Events == 0 || result.Events >= result.TotalEvents || result.Appends != result.Events ||
		result.RecordsPerAppend != 1 || result.BatchAPI != "" || result.ClientLimited {
		t.Fatalf("unexpected counters: %+v", result)
	}
	if rate := result.EventsPerStream; rate <= 0 || rate != result.EventsPerSec/3000 {
		t.Fatalf("per-session rate %v", rate)
	}
}

func TestQueueingBehindASlowAppendCountsFromTheScheduledTime(t *testing.T) {
	store := newSlowStore(40 * time.Millisecond)
	result, _, err := RunPaced(context.Background(), pacedConfig(workload.PacedVersion, 2000),
		func(int) Publisher { return single{store} }, nil)
	if err != nil {
		t.Fatal(err)
	}
	// Co-written records (gaps under 40 ms) wait for the previous append on
	// their stream. That wait is broker latency, not driver lag.
	sched, appendMS, lag := result.ScheduledMS, result.AppendMS, result.LagMS
	if appendMS["p50"] < 40 || appendMS["p99"] > 150 || sched["p99"] < appendMS["p99"]+20 ||
		sched["max"] < 75 || lag["p99"] > 25 || result.MeetsTarget {
		t.Fatalf("scheduled %v append %v lag %v", sched, appendMS, lag)
	}
}

func TestBatchedProfileFallsBackOrUsesTheNativeBatch(t *testing.T) {
	cfg := pacedConfig(workload.BurstVersion, 3000)
	shared := newSlowStore(time.Millisecond)
	fallback, exp, err := RunPaced(context.Background(), cfg, func(int) Publisher { return single{shared} }, nil)
	if err != nil {
		t.Fatal(err)
	}
	if fallback.BatchAPI != "sequential" || fallback.Appends != fallback.Events {
		t.Fatalf("fallback: %+v", fallback)
	}
	store := newSlowStore(time.Millisecond)
	native, again, err := RunPaced(context.Background(), cfg, func(int) Publisher { return batching{single{store}} }, nil)
	if err != nil {
		t.Fatal(err, native.LagMS, native.LaneWaits)
	}
	if native.BatchAPI != "native" || native.Appends >= native.Events || native.RecordsPerAppend < 1.05 ||
		native.RecordsPerAppend > 1.5 || native.Events != fallback.Events {
		t.Fatalf("native: %d records in %d appends", native.Events, native.Appends)
	}
	// The same records are written whatever the grouping and timing.
	if exp.Total() != again.Total() || fmt.Sprint(exp.IDs()) != fmt.Sprint(again.IDs()) {
		t.Fatal("schedule depends on the run")
	}
}

func TestPacedFailuresInvalidateTheRun(t *testing.T) {
	store := newSlowStore(0)
	store.failAt = 50
	if _, _, err := RunPaced(context.Background(), pacedConfig(workload.PacedVersion, 3000),
		func(int) Publisher { return single{store} }, nil); err == nil {
		t.Fatal("failed append was accepted")
	}
	// One lane for thousands of sessions cannot keep the schedule.
	cfg := pacedConfig(workload.PacedVersion, 1000)
	cfg.Lanes = 1
	starved := newSlowStore(2 * time.Millisecond)
	result, _, err := RunPaced(context.Background(), cfg, func(int) Publisher { return single{starved} }, nil)
	if !errors.Is(err, ErrClientLimited) || !result.ClientLimited || result.MeetsTarget || result.LaneWaits == 0 {
		t.Fatalf("lane-starved run was accepted: %v %+v", err, result.LagMS)
	}
}

func TestHistogramQuantilesStayWithinOnePercent(t *testing.T) {
	var h histogram
	for i := 1; i <= 100000; i++ {
		h.add(time.Duration(i) * time.Microsecond)
	}
	for _, p := range []float64{.5, .99, .999} {
		want := p * 100000 * float64(time.Microsecond)
		if got := float64(h.quantile(p)); got < want*0.99 || got > want*1.01 {
			t.Fatalf("p%g: %v", p*100, time.Duration(got))
		}
	}
	if h.quantile(1) != 100*time.Millisecond {
		t.Fatal("max must be exact")
	}
}
