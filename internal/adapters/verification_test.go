package adapters

import (
	"testing"

	"github.com/aperiodic-io/agent-broker-benchmarks/internal/bench"
	"github.com/aperiodic-io/agent-broker-benchmarks/internal/workload"
)

func TestReadbackRejectsWrongStreamSequenceAndBytes(t *testing.T) {
	cfg := bench.Config{Namespace: "bench", Streams: 100, Rounds: 14, Seed: 1}
	event := workload.New(cfg.Seed).Event(2, 15)
	key := workload.Name(cfg.Namespace, event.Stream)
	if err := verifyReadback(cfg, key, event.Payload); err != nil {
		t.Fatal(err)
	}
	if verifyReadback(cfg, workload.Name(cfg.Namespace, 3), event.Payload) == nil {
		t.Fatal("wrong stored key was accepted")
	}
	if verifyReadback(cfg, key, workload.New(cfg.Seed).Event(2, 16).Payload) == nil {
		t.Fatal("unexpected sequence was accepted")
	}
	if verifyReadback(cfg, key, append(event.Payload, ' ')) == nil {
		t.Fatal("byte mismatch was accepted")
	}
}
