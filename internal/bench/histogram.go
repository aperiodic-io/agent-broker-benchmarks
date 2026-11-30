package bench

import (
	"math/bits"
	"time"
)

// histogram is a log-linear latency histogram with under 0.8% relative error.
// Long timed runs record millions of samples; buckets keep memory fixed.
type histogram struct {
	counts [256 + 56*128]uint64
	n      uint64
	max    time.Duration
}

func bucket(d time.Duration) int {
	v := uint64(max(d, 0))
	if v < 256 {
		return int(v)
	}
	e := bits.Len64(v) - 8
	return min(256+(e-1)*128+int(v>>e-128), len(histogram{}.counts)-1)
}

func bucketValue(i int) time.Duration {
	if i < 256 {
		return time.Duration(i)
	}
	e := (i-256)/128 + 1
	m := uint64((i-256)%128 + 128)
	return time.Duration(m<<e + (uint64(1)<<e)/2)
}

func (h *histogram) add(d time.Duration) {
	h.counts[bucket(d)]++
	h.n++
	h.max = max(h.max, d)
}

func (h *histogram) merge(o *histogram) {
	for i, c := range o.counts {
		h.counts[i] += c
	}
	h.n += o.n
	h.max = max(h.max, o.max)
}

// quantile uses the same nearest-rank rule as the fixed-work driver.
func (h *histogram) quantile(p float64) time.Duration {
	if h.n == 0 {
		return 0
	}
	if p >= 1 {
		return h.max
	}
	rank := uint64(float64(h.n)*p + 0.999999999)
	var seen uint64
	for i, c := range h.counts {
		seen += c
		if seen >= max(rank, 1) {
			return min(bucketValue(i), h.max)
		}
	}
	return h.max
}

func (h *histogram) milliseconds() map[string]float64 {
	out := map[string]float64{}
	for label, p := range map[string]float64{"p50": .5, "p95": .95, "p99": .99, "p999": .999, "max": 1} {
		out[label] = float64(h.quantile(p)) / float64(time.Millisecond)
	}
	return out
}
