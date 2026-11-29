package bench

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"hash/maphash"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aperiodic-io/agent-broker-benchmarks/internal/workload"
)

const LiveCopies = 2

type Delivery func(stream string, payload []byte) error
type OpenFollower func(context.Context, Config, int, Delivery) (func() error, error)

type liveCopy struct {
	sync.Mutex
	next []uint32
	LiveCopy
	samples []time.Duration
}

type LiveCopy struct {
	Events    uint64             `json:"events"`
	Primed    uint64             `json:"primed"`
	Bytes     uint64             `json:"payload_bytes"`
	LatencyMS map[string]float64 `json:"send_to_delivery_ms"`
}

type LiveReport struct {
	Copies       []LiveCopy `json:"copies"`
	DrainSeconds float64    `json:"drain_seconds"`
}

type publication struct {
	start atomic.Int64
	hash  uint64
}

type Live struct {
	cfg     Config
	start   time.Time
	seed    maphash.Seed
	sent    []publication
	copies  [LiveCopies]liveCopy
	changed chan struct{}
}

func NewLive(cfg Config) *Live {
	live := &Live{cfg: cfg, start: time.Now(), seed: maphash.MakeSeed(),
		sent: make([]publication, cfg.Streams*(cfg.Rounds+PrimingEvents)), changed: make(chan struct{}, 1)}
	for i := range live.copies {
		live.copies[i].next = make([]uint32, cfg.Streams)
		live.copies[i].samples = make([]time.Duration, 0, cfg.Streams*cfg.Rounds)
	}
	return live
}

func (l *Live) Open(ctx context.Context, open OpenFollower) (context.Context, context.CancelFunc, error) {
	if open == nil {
		return nil, nil, errors.New("broker lacks live followers")
	}
	ctx, cancel := context.WithCancelCause(ctx)
	stop := func() { cancel(context.Canceled) }
	for i := range l.copies {
		run, err := open(ctx, l.cfg, i, func(name string, payload []byte) error {
			return l.Receive(i, name, payload)
		})
		if err != nil {
			stop()
			return nil, nil, fmt.Errorf("open subscriber %d: %w", i, err)
		}
		go func() {
			err := run()
			if ctx.Err() == nil {
				if err == nil {
					err = errors.New("live feed ended")
				}
				cancel(fmt.Errorf("subscriber %d: %w", i, err))
			}
		}()
	}
	return ctx, stop, nil
}

func (l *Live) Before(event workload.Event) {
	p := &l.sent[int(event.Sequence)*l.cfg.Streams+int(event.Stream)]
	p.hash = maphash.Bytes(l.seed, event.Payload)
	p.start.Store(time.Since(l.start).Nanoseconds() + 1)
}

func (l *Live) Receive(copy int, name string, payload []byte) error {
	received := time.Since(l.start)
	prefix := "{\"schema\":\"" + workload.Version + "\",\"stream\":"
	body, ok := bytes.CutPrefix(payload, []byte(prefix))
	stream, body, found := bytes.Cut(body, []byte(",\"seq\":"))
	seq, _, ended := bytes.Cut(body, []byte(","))
	id, idErr := strconv.ParseUint(string(stream), 10, 32)
	seqID, seqErr := strconv.ParseUint(string(seq), 10, 32)
	if !ok || !found || !ended || idErr != nil || seqErr != nil ||
		id >= uint64(l.cfg.Streams) || seqID >= uint64(l.cfg.Rounds+PrimingEvents) {
		return errors.New("unexpected live event identity")
	}
	if name != "" && name != workload.Name(l.cfg.Namespace, uint32(id)) {
		return fmt.Errorf("live event %d arrived under %q", id, name)
	}
	sent := &l.sent[int(seqID)*l.cfg.Streams+int(id)]
	at := sent.start.Load()
	if at == 0 || maphash.Bytes(l.seed, payload) != sent.hash {
		return fmt.Errorf("unpublished or mismatched live event %d/%d", id, seqID)
	}
	f := &l.copies[copy]
	f.Lock()
	defer f.Unlock()
	if seqID != uint64(f.next[id]) {
		return fmt.Errorf("stream %d live sequence %d, expected %d", id, seqID, f.next[id])
	}
	f.next[id]++
	if seqID < PrimingEvents {
		f.Primed++
	} else {
		f.Events++
		f.Bytes += uint64(len(payload))
		f.samples = append(f.samples, received-time.Duration(at-1))
	}
	if f.Primed+f.Events == uint64(PrimingEvents*l.cfg.Streams) ||
		f.Primed+f.Events == uint64((l.cfg.Rounds+PrimingEvents)*l.cfg.Streams) {
		select {
		case l.changed <- struct{}{}:
		default:
		}
	}
	return nil
}

// Wait covers the two priming rounds or all rounds, including priming.
func (l *Live) Wait(ctx context.Context, rounds int) error {
	want := uint64(rounds * l.cfg.Streams)
	for {
		var counts [LiveCopies]uint64
		complete := true
		for i := range l.copies {
			f := &l.copies[i]
			f.Lock()
			counts[i] = f.Events + f.Primed
			f.Unlock()
			complete = complete && counts[i] >= want
		}
		if complete {
			return context.Cause(ctx)
		}
		select {
		case <-l.changed:
		case <-ctx.Done():
			return fmt.Errorf("subscriber delivery counts %v, expected %d each: %w", counts, want, context.Cause(ctx))
		}
	}
}

func (l *Live) Report() LiveReport {
	r := LiveReport{Copies: make([]LiveCopy, LiveCopies)}
	for i := range l.copies {
		f := &l.copies[i]
		f.Lock()
		r.Copies[i] = f.LiveCopy
		samples := f.samples
		slices.Sort(samples)
		if len(samples) > 0 {
			r.Copies[i].LatencyMS = map[string]float64{
				"p50": float64(samples[(len(samples)*50+99)/100-1]) / float64(time.Millisecond),
				"p99": float64(samples[(len(samples)*99+99)/100-1]) / float64(time.Millisecond),
				"max": float64(samples[len(samples)-1]) / float64(time.Millisecond),
			}
		}
		f.Unlock()
	}
	return r
}
