package adapters

import (
	"testing"

	"github.com/aperiodic-io/agent-broker-benchmarks/internal/bench"
	"github.com/aperiodic-io/agent-broker-benchmarks/internal/workload"
)

func TestReadbackRejectsWrongStreamSequenceAndBytes(t *testing.T) {
	cfg := bench.Config{Namespace: "bench", Streams: 100, Rounds: 14, Seed: 1}
	exp := cfg.Expect()
	event := workload.New(cfg.Seed).Event(2, 15)
	key := workload.Name(cfg.Namespace, event.Stream)
	if err := verifyReadback(exp, key, event.Payload); err != nil {
		t.Fatal(err)
	}
	if verifyReadback(exp, workload.Name(cfg.Namespace, 3), event.Payload) == nil {
		t.Fatal("wrong stored key was accepted")
	}
	if verifyReadback(exp, key, workload.New(cfg.Seed).Event(2, 16).Payload) == nil {
		t.Fatal("unexpected sequence was accepted")
	}
	if verifyReadback(exp, key, append(event.Payload, ' ')) == nil {
		t.Fatal("byte mismatch was accepted")
	}
}

func TestPacedReadbackUsesEachStreamsAcknowledgedCount(t *testing.T) {
	exp := bench.NewExpect("bench", 1, map[uint32]int{7: 3, 70007: 1, 9: 0})
	g := workload.New(1)
	if err := verifyReadback(exp, workload.Name("bench", 7), g.Event(7, 2).Payload); err != nil {
		t.Fatal(err)
	}
	if verifyReadback(exp, workload.Name("bench", 7), g.Event(7, 3).Payload) == nil ||
		verifyReadback(exp, workload.Name("bench", 9), g.Event(9, 0).Payload) == nil {
		t.Fatal("unacknowledged record was accepted")
	}
	if got := sampledStreams(exp); len(got) != 2 || got[0] != 7 || got[1] != 70007 || exp.Total() != 4 {
		t.Fatalf("sampled %v of %d", got, exp.Total())
	}
	v1 := bench.Config{Namespace: "bench", Streams: 50000, Rounds: 14}.Expect()
	if s := sampledStreams(v1); len(s) != 16 || s[0] != 0 || s[15] != 49999 || s[1] != 3333 || v1.Total() != 800000 {
		t.Fatalf("v1 samples changed: %v", s)
	}
}
