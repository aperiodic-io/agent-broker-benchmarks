package workload

import "testing"

func BenchmarkEvent(b *testing.B) {
	g := New(20261128)
	var bytes int
	for i := 0; i < b.N; i++ {
		e := g.Event(uint32(i%5000), uint64(i%300))
		bytes += len(e.Payload)
	}
	b.ReportMetric(float64(bytes)/float64(b.N), "B/event")
}
