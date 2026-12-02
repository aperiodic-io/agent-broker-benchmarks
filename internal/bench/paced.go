package bench

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"syscall"
	"time"

	"github.com/aperiodic-io/agent-broker-benchmarks/internal/workload"
)

// BatchPublisher is implemented by adapters with a native multi-record append
// whose single acknowledgment covers every record under the same barrier.
type BatchPublisher interface {
	AppendBatch(context.Context, string, []workload.Event) error
}

// MaxGroup bounds the records handed to one append in the batched profiles.
const MaxGroup = 64

// MaxLanes bounds the appends in flight across all streams in a timed run.
const MaxLanes = 16384

// ErrClientLimited marks a timed run whose driver could not keep its schedule.
var ErrClientLimited = errors.New("driver scheduling lag exceeded its limit; the client, not the broker, limited this run")

// PacedConfig is an open-loop run at measured session timing. Records keep
// the agent-episode-v1 bytes; only the send times and grouping differ.
type PacedConfig struct {
	workload.Schedule
	Namespace string
	Lanes     int // maximum appends in flight across all streams
	Warmup    time.Duration
	Duration  time.Duration
	Target    time.Duration // p99 scheduled-to-ack target for the capacity metric
	MaxLag    time.Duration // p99 scheduling lag above which the run is client-limited
}

func (c PacedConfig) Validate() error {
	if !namespace.MatchString(c.Namespace) {
		return errors.New("namespace must start with a lowercase letter followed by at most 23 lowercase alphanumerics")
	}
	if err := c.Schedule.Validate(); err != nil {
		return err
	}
	if c.Lanes <= 0 || c.Lanes > MaxLanes || c.Warmup < 0 || c.Duration < time.Second ||
		c.Target <= 0 || c.MaxLag <= 0 {
		return fmt.Errorf("lanes must be 1–%d, the duration at least 1s, and target and lag limits positive", MaxLanes)
	}
	return nil
}

type PacedResult struct {
	Workload        string  `json:"workload"`
	RecordSchema    string  `json:"record_schema"`
	Namespace       string  `json:"namespace"`
	Seed            uint64  `json:"seed"`
	Sessions        int     `json:"sessions"`
	Lanes           int     `json:"lanes"`
	WarmupSeconds   float64 `json:"warmup_seconds"`
	DurationSeconds float64 `json:"duration_seconds"`
	StaggerSeconds  float64 `json:"stagger_seconds"`
	GapCapSeconds   float64 `json:"gap_cap_seconds"`
	BurstWindowMS   float64 `json:"burst_window_ms"`
	LingerMS        float64 `json:"linger_ms"`
	TargetP99MS     float64 `json:"p99_target_ms"`
	MaxLagP99MS     float64 `json:"max_lag_p99_ms"`

	// Records scheduled inside the measurement window, all acknowledged.
	Events           uint64             `json:"events"`
	Appends          uint64             `json:"appends"`
	PayloadBytes     uint64             `json:"payload_bytes"`
	Seconds          float64            `json:"seconds"`
	EventsPerSec     float64            `json:"events_per_second"`
	EventsPerStream  float64            `json:"events_per_second_per_session"`
	AppendsPerSec    float64            `json:"appends_per_second"`
	RecordsPerAppend float64            `json:"records_per_append"`
	MiBPerSec        float64            `json:"payload_mib_per_second"`
	ScheduledMS      map[string]float64 `json:"scheduled_to_ack_ms"`
	AppendMS         map[string]float64 `json:"append_to_ack_ms"`
	LagMS            map[string]float64 `json:"scheduling_lag_ms"`
	EventKinds       map[string]Count   `json:"event_kinds"`
	MeetsTarget      bool               `json:"meets_target"`
	ClientLimited    bool               `json:"client_limited"`
	BatchAPI         string             `json:"batch_api,omitempty"`
	LaneWaits        uint64             `json:"lane_waits"`

	// Every acknowledged record, including warm-up and drain, for readback.
	TotalEvents   uint64 `json:"total_events"`
	StoredStreams int    `json:"stored_streams"`

	ClientCPUSeconds        float64 `json:"client_cpu_seconds"`
	ClientCPUCores          float64 `json:"client_cpu_cores"`
	ClientCPUMicrosPerEvent float64 `json:"client_cpu_us_per_event"`
	DriverHeapBytes         uint64  `json:"driver_heap_bytes"`
	DriverHeapPerSession    float64 `json:"driver_heap_bytes_per_session"`
	DriverMaxRSSBytes       int64   `json:"driver_max_rss_bytes"`
}

type pacedJob struct {
	shard   *pacedShard
	slot    int32
	first   workload.Cursor
	next    workload.Cursor
	ready   time.Time
	events  []workload.Event
	start   time.Time
	acks    []time.Time
	appends int
	err     error
}

type due struct {
	at   time.Time
	slot int32
}

type pacedShard struct {
	cfg      PacedConfig
	t0       time.Time
	cursors  []workload.Cursor
	acked    []uint32 // records acknowledged on each slot's current stream
	finished map[uint32]int
	heap     []due
	done     chan *pacedJob
	inflight int

	events, appends, bytes, total uint64
	kinds                         map[string]Count
	scheduled, append, lag        histogram
	waits                         uint64
}

func (s *pacedShard) push(d due) {
	s.heap = append(s.heap, d)
	for i := len(s.heap) - 1; i > 0; {
		parent := (i - 1) / 2
		if !s.heap[i].at.Before(s.heap[parent].at) {
			break
		}
		s.heap[i], s.heap[parent] = s.heap[parent], s.heap[i]
		i = parent
	}
}

func (s *pacedShard) pop() due {
	top := s.heap[0]
	last := len(s.heap) - 1
	s.heap[0] = s.heap[last]
	s.heap = s.heap[:last]
	for i := 0; ; {
		l, r, m := 2*i+1, 2*i+2, i
		if l < len(s.heap) && s.heap[l].at.Before(s.heap[m].at) {
			m = l
		}
		if r < len(s.heap) && s.heap[r].at.Before(s.heap[m].at) {
			m = r
		}
		if m == i {
			return top
		}
		s.heap[i], s.heap[m] = s.heap[m], s.heap[i]
		i = m
	}
}

func (s *pacedShard) end() time.Duration { return s.cfg.Warmup + s.cfg.Duration }

// schedule queues a slot for its next group if that group starts in the window.
func (s *pacedShard) schedule(slot int32, notBefore time.Time) {
	c := s.cursors[slot]
	if c.At >= s.end() {
		return
	}
	last, _ := s.cfg.GroupEnd(c, MaxGroup)
	at := s.t0.Add(min(last, s.end()))
	if at.Before(notBefore) {
		at = notBefore
	}
	s.push(due{at, slot})
}

// build takes the window group plus any backlog that is already due, never
// crossing a session or the end of the window.
func (s *pacedShard) build(slot int32, ready time.Time) (*pacedJob, error) {
	c := s.cursors[slot]
	job := &pacedJob{shard: s, slot: slot, first: c, ready: ready}
	_, group := s.cfg.GroupEnd(c, MaxGroup)
	now := time.Since(s.t0)
	for {
		job.events = append(job.events, workload.Event{Stream: c.Stream, Sequence: c.Seq})
		last := c.LastInSession()
		if err := s.cfg.Advance(&c); err != nil {
			return nil, err
		}
		n := len(job.events)
		if last || n >= MaxGroup || c.At >= s.end() || !workload.Batched(s.cfg.Profile) ||
			(n >= group && c.At > now) {
			break
		}
	}
	// Payloads are generated by the lane, off the scheduler goroutine.
	job.next = c
	return job, nil
}

func (s *pacedShard) complete(job *pacedJob) {
	s.inflight--
	s.cursors[job.slot] = job.next
	s.acked[job.slot] += uint32(len(job.events))
	s.total += uint64(len(job.events))
	if job.next.Stream != job.first.Stream {
		s.finished[job.first.Stream] = int(s.acked[job.slot])
		s.acked[job.slot] = 0
	}
	c := job.first
	measured := 0
	for i, event := range job.events {
		if c.At >= s.cfg.Warmup && c.At < s.end() {
			measured++
			s.events++
			s.bytes += uint64(len(event.Payload))
			count := s.kinds[event.Kind]
			count.Events++
			count.Bytes += uint64(len(event.Payload))
			s.kinds[event.Kind] = count
			s.scheduled.add(job.acks[i].Sub(s.t0.Add(c.At)))
		}
		_ = s.cfg.Advance(&c) // Already advanced once without error in build.
	}
	if measured > 0 {
		if job.appends == len(job.events) { // One request per record.
			s.appends += uint64(measured)
		} else {
			s.appends++
		}
		s.append.add(job.acks[len(job.acks)-1].Sub(job.start))
		s.lag.add(job.start.Sub(job.ready))
	}
	s.schedule(job.slot, job.acks[len(job.acks)-1])
}

func (s *pacedShard) run(ctx context.Context, jobs chan<- *pacedJob) error {
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	for len(s.heap) > 0 || s.inflight > 0 {
		var wake <-chan time.Time
		var send chan<- *pacedJob
		var job *pacedJob
		if len(s.heap) > 0 {
			if wait := time.Until(s.heap[0].at); wait > 0 {
				timer.Reset(wait)
				wake = timer.C
			} else {
				next := s.pop()
				var err error
				if job, err = s.build(next.slot, next.at); err != nil {
					return err
				}
				send = jobs
			}
		}
		if send != nil {
			select {
			case send <- job:
				s.inflight++
				continue
			default:
				s.waits++ // Every lane is busy; the wait counts as scheduling lag.
			}
		}
		select {
		case send <- job:
			s.inflight++
		case done := <-s.done:
			if done.err != nil {
				return done.err
			}
			if job != nil { // Not sent: put it back at its original ready time.
				s.push(due{job.ready, job.slot})
			}
			s.complete(done)
		case <-wake:
		case <-ctx.Done():
			return context.Cause(ctx)
		}
		if wake != nil && !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
	}
	return nil
}

func lane(ctx context.Context, publisher Publisher, seed uint64, ns string, jobs <-chan *pacedJob) {
	g := workload.New(seed)
	batch, native := publisher.(BatchPublisher)
	// Payload buffers, reused job after job: an adapter is done with a payload
	// once its append returns, and the scheduler reads only lengths and kinds.
	var buffers [MaxGroup][]byte
	for job := range jobs {
		for i, e := range job.events {
			job.events[i] = g.AppendEvent(buffers[i][:0], e.Stream, e.Sequence)
			if cap(job.events[i].Payload) <= 256<<10 { // Never hold the rare huge buffer.
				buffers[i] = job.events[i].Payload
			}
		}
		name := workload.Name(ns, job.first.Stream)
		job.start = time.Now()
		job.acks = make([]time.Time, len(job.events))
		if native && len(job.events) > 1 {
			job.err = batch.AppendBatch(ctx, name, job.events)
			job.appends = 1
			ack := time.Now()
			for i := range job.acks {
				job.acks[i] = ack
			}
		} else {
			for i, event := range job.events {
				if job.err = publisher.Append(ctx, name, event); job.err != nil {
					break
				}
				job.appends++
				job.acks[i] = time.Now()
			}
		}
		if job.err != nil {
			buffers = [MaxGroup][]byte{} // A failed append may still hold them.
			job.err = fmt.Errorf("%s records %d–%d: %w", name, job.first.Seq,
				job.first.Seq+uint64(len(job.events))-1, job.err)
		}
		job.shard.done <- job
	}
}

func cpuTime() time.Duration {
	var usage syscall.Rusage
	if syscall.Getrusage(syscall.RUSAGE_SELF, &usage) != nil {
		return 0
	}
	return time.Duration(usage.Utime.Nano() + usage.Stime.Nano())
}

func maxRSS() int64 {
	var usage syscall.Rusage
	if syscall.Getrusage(syscall.RUSAGE_SELF, &usage) != nil {
		return 0
	}
	return usage.Maxrss * 1024
}

// RunPaced drives every session slot open loop: each record is due at its
// scheduled time, a stream never has two appends in flight, and latency counts
// from the scheduled time so queueing behind a slow append counts against the
// broker. Records scheduled in [Warmup, Warmup+Duration) are measured. Every
// record scheduled before the window ends is sent and must be acknowledged.
func RunPaced(ctx context.Context, cfg PacedConfig, newPublisher func(int) Publisher,
	phase func(string)) (PacedResult, Expect, error) {
	if err := cfg.Validate(); err != nil {
		return PacedResult{}, Expect{}, err
	}
	if phase == nil {
		phase = func(string) {}
	}
	shards := make([]*pacedShard, min(runtime.GOMAXPROCS(0), cfg.Sessions))
	for i := range shards {
		slots := (cfg.Sessions - i + len(shards) - 1) / len(shards)
		shards[i] = &pacedShard{cfg: cfg, cursors: make([]workload.Cursor, slots), acked: make([]uint32, slots),
			finished: map[uint32]int{}, kinds: map[string]Count{}, heap: make([]due, 0, slots),
			done: make(chan *pacedJob, min(slots, cfg.Lanes)+1)}
	}
	for slot := 0; slot < cfg.Sessions; slot++ {
		shards[slot%len(shards)].cursors[slot/len(shards)] = cfg.Start(uint32(slot))
	}
	var batchAPI string
	publishers := make([]Publisher, cfg.Lanes)
	for i := range publishers {
		publishers[i] = newPublisher(i)
	}
	if workload.Batched(cfg.Profile) {
		batchAPI = "sequential"
		if _, ok := publishers[0].(BatchPublisher); ok {
			batchAPI = "native"
		}
	}
	runtime.GC()
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	heapBefore := mem.HeapInuse

	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	jobs := make(chan *pacedJob)
	var lanes sync.WaitGroup
	for _, p := range publishers {
		lanes.Add(1)
		go func() {
			defer lanes.Done()
			lane(ctx, p, cfg.Seed, cfg.Namespace, jobs)
		}()
	}
	phase("warmup")
	t0 := time.Now()
	var wg sync.WaitGroup
	for _, s := range shards {
		s.t0 = t0
		for slot := range s.cursors {
			s.schedule(int32(slot), t0)
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := s.run(ctx, jobs); err != nil {
				cancel(err)
			}
		}()
	}
	finished := make(chan struct{})
	go func() {
		wg.Wait()
		close(finished)
	}()
	wait := func(at time.Time) bool {
		select {
		case <-time.After(time.Until(at)):
			return true
		case <-ctx.Done():
			return false
		}
	}
	var cpuStart, cpuEnd time.Duration
	var heap uint64
	if wait(t0.Add(cfg.Warmup)) {
		phase("measure")
		cpuStart = cpuTime()
		if wait(t0.Add(cfg.Warmup + cfg.Duration)) {
			cpuEnd = cpuTime()
			runtime.ReadMemStats(&mem)
			heap = mem.HeapInuse
			phase("done")
		}
	}
	<-finished
	close(jobs)
	lanes.Wait()
	if err := context.Cause(ctx); err != nil {
		return PacedResult{}, Expect{}, err
	}
	if cpuEnd == 0 {
		return PacedResult{}, Expect{}, errors.New("timed window ended before its boundaries were observed")
	}
	phase("drain")

	seconds := cfg.Duration.Seconds()
	out := PacedResult{Workload: cfg.Profile, RecordSchema: workload.Version, Namespace: cfg.Namespace,
		Seed: cfg.Seed, Sessions: cfg.Sessions, Lanes: cfg.Lanes, WarmupSeconds: cfg.Warmup.Seconds(),
		DurationSeconds: seconds, StaggerSeconds: cfg.Stagger.Seconds(), GapCapSeconds: cfg.GapCap.Seconds(),
		BurstWindowMS: ms(cfg.Window), LingerMS: ms(cfg.Linger), TargetP99MS: ms(cfg.Target),
		MaxLagP99MS: ms(cfg.MaxLag), Seconds: seconds, EventKinds: map[string]Count{}, BatchAPI: batchAPI}
	var scheduled, appendLatency, lag histogram
	counts := map[uint32]int{}
	for _, s := range shards {
		out.Events += s.events
		out.Appends += s.appends
		out.PayloadBytes += s.bytes
		out.TotalEvents += s.total
		out.LaneWaits += s.waits
		scheduled.merge(&s.scheduled)
		appendLatency.merge(&s.append)
		lag.merge(&s.lag)
		for kind, c := range s.kinds {
			total := out.EventKinds[kind]
			total.Events += c.Events
			total.Bytes += c.Bytes
			out.EventKinds[kind] = total
		}
		for stream, n := range s.finished {
			counts[stream] = n
		}
		for slot, n := range s.acked {
			if n > 0 {
				counts[s.cursors[slot].Stream] = int(n)
			}
		}
	}
	if out.Events == 0 {
		return out, Expect{}, errors.New("no records were scheduled inside the measurement window")
	}
	exp := NewExpect(cfg.Namespace, cfg.Seed, counts)
	if exp.Total() != int(out.TotalEvents) {
		return out, exp, fmt.Errorf("acknowledged %d records but tracked %d", out.TotalEvents, exp.Total())
	}
	out.StoredStreams = len(exp.IDs())
	out.EventsPerSec = float64(out.Events) / seconds
	out.EventsPerStream = out.EventsPerSec / float64(cfg.Sessions)
	out.AppendsPerSec = float64(out.Appends) / seconds
	out.RecordsPerAppend = float64(out.Events) / float64(out.Appends)
	out.MiBPerSec = float64(out.PayloadBytes) / seconds / (1024 * 1024)
	out.ScheduledMS = scheduled.milliseconds()
	out.AppendMS = appendLatency.milliseconds()
	out.LagMS = lag.milliseconds()
	out.ClientCPUSeconds = (cpuEnd - cpuStart).Seconds()
	out.ClientCPUCores = out.ClientCPUSeconds / seconds
	out.ClientCPUMicrosPerEvent = out.ClientCPUSeconds * 1e6 / float64(out.Events)
	out.DriverHeapBytes = heap
	out.DriverHeapPerSession = float64(max(heap, heapBefore)) / float64(cfg.Sessions)
	out.DriverMaxRSSBytes = maxRSS()
	out.ClientLimited = lag.quantile(.99) > cfg.MaxLag
	out.MeetsTarget = !out.ClientLimited && scheduled.quantile(.99) <= cfg.Target
	if out.ClientLimited {
		return out, exp, ErrClientLimited
	}
	return out, exp, nil
}

func ms(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }
