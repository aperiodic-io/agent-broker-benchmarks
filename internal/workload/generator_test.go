package workload

import (
	"bytes"
	"encoding/json"
	"testing"
)

func TestEpisodeContainsOrderedAgentEvents(t *testing.T) {
	g := New(41)
	var types = []string{"session.start", "user.message", "model.request", "model.delta", "tool.call", "tool.result", "model.request"}
	for i, kind := range types {
		event := g.Event(12, uint64(i))
		if event.Kind != kind || event.Sequence != uint64(i) || event.Stream != 12 {
			t.Fatalf("step %d: %+v", i, event)
		}
		if !json.Valid(event.Payload) || event.Payload[0] != '{' {
			t.Fatalf("step %d did not encode an object", i)
		}
	}
	first, second := g.Event(12, 2), g.Event(12, 6)
	if !bytes.Contains(second.Payload, []byte("source_context")) || bytes.Equal(first.Payload, second.Payload) {
		t.Fatal("model context must be identifiable and evolve across steps")
	}
}

func TestGeneratorIsReproducibleAndSeparatesStreams(t *testing.T) {
	a := New(721)
	b := New(721)
	p := a.Event(50000, 7).Payload
	if !bytes.Equal(p, b.Event(50000, 7).Payload) || bytes.Equal(p, a.Event(49999, 7).Payload) ||
		bytes.Equal(p, New(722).Event(50000, 7).Payload) {
		t.Fatalf("identity or seed does not affect deterministic bytes")
	}
}

func TestNamesMatchAllRunsAndAreGloballyDistinct(t *testing.T) {
	seen := make(map[string]bool)
	for i := uint32(0); i < 50000; i++ {
		name := Name("calibration", i)
		if seen[name] || len(name) > 40 {
			t.Fatalf("invalid name or collision %q", name)
		}
		seen[name] = true
	}
}
