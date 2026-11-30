package bench

import "slices"

// Expect describes every acknowledged record of a completed run for untimed
// readback: stream identifiers, each stream's record count and the payload seed.
// Record seq of stream id is workload.New(Seed).Event(id, seq) for 0 <= seq < Events(id).
type Expect struct {
	Namespace string
	Seed      uint64
	ids       []uint32 // ascending, each with at least one record
	counts    map[uint32]int
	uniform   int // records per stream for ids 0..len(ids)-1 when counts is nil
	base      map[uint32]int
}

// Expect is the fixed shape of an agent-episode-v1 run: every stream holds the
// priming records and all measured rounds.
func (c Config) Expect() Expect {
	ids := make([]uint32, c.Streams)
	for i := range ids {
		ids[i] = uint32(i)
	}
	return Expect{Namespace: c.Namespace, Seed: c.Seed, ids: ids, uniform: c.Rounds + PrimingEvents}
}

// NewExpect builds the readback description of a run with per-stream counts.
func NewExpect(namespace string, seed uint64, counts map[uint32]int) Expect {
	e := Expect{Namespace: namespace, Seed: seed, counts: map[uint32]int{}}
	for id, n := range counts {
		if n > 0 {
			e.ids = append(e.ids, id)
			e.counts[id] = n
		}
	}
	slices.Sort(e.ids)
	return e
}

// IDs lists the written streams in ascending order.
func (e Expect) IDs() []uint32 { return e.ids }

// Events is the number of records acknowledged on a stream (0 if never written).
func (e Expect) Events(id uint32) int {
	if e.counts == nil {
		if int(id) < len(e.ids) {
			return e.uniform
		}
		return 0
	}
	return e.counts[id]
}

// Total is the number of acknowledged records across all streams.
func (e Expect) Total() int {
	if e.counts == nil {
		return e.uniform * len(e.ids)
	}
	total := 0
	for _, n := range e.counts {
		total += n
	}
	return total
}

// Sample picks up to n evenly spaced written streams, always including the
// first and last.
func (e Expect) Sample(n int) []uint32 {
	out := make([]uint32, min(n, len(e.ids)))
	for i := range out {
		out[i] = e.ids[i*(len(e.ids)-1)/max(1, len(out)-1)]
	}
	return out
}

// Index maps (stream, seq) to a dense position in [0, Total()), for bitmaps.
func (e *Expect) Index(id uint32, seq int) int {
	if e.counts == nil {
		return int(id)*e.uniform + seq
	}
	if e.base == nil {
		e.base = make(map[uint32]int, len(e.ids))
		next := 0
		for _, stream := range e.ids {
			e.base[stream] = next
			next += e.counts[stream]
		}
	}
	return e.base[id] + seq
}
