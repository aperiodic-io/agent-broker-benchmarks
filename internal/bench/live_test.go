package bench

import (
	"context"
	"testing"
	"time"

	"github.com/aperiodic-io/agent-broker-benchmarks/internal/workload"
)

func TestLiveRequiresTwoIndependentCopiesWithMatchingBytes(t *testing.T) {
	cfg := Config{Namespace: "test", Streams: 2, Rounds: 1}
	live := NewLive(cfg)
	first := workload.New(3).Event(0, 0)
	live.Before(first)
	if err := live.Receive(0, "", first.Payload); err != nil {
		t.Fatal(err)
	}
	if err := live.Receive(0, "", first.Payload); err == nil {
		t.Fatal("duplicate delivery counted")
	}
	corrupt := append([]byte(nil), first.Payload...)
	corrupt[len(corrupt)-2] ^= 1
	if err := live.Receive(1, "", corrupt); err == nil {
		t.Fatal("mismatched bytes counted")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
	defer cancel()
	if err := live.Wait(ctx, PrimingEvents); err == nil {
		t.Fatal("partial delivery completed the barrier")
	}
	for stream := range cfg.Streams {
		for seq := range cfg.Rounds + PrimingEvents {
			event := workload.New(3).Event(uint32(stream), uint64(seq))
			live.Before(event)
			for i := range LiveCopies {
				if i == 0 && stream == 0 && seq == 0 {
					continue
				}
				if err := live.Receive(i, workload.Name(cfg.Namespace, uint32(stream)), event.Payload); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	if err := live.Wait(context.Background(), cfg.Rounds+PrimingEvents); err != nil {
		t.Fatal(err)
	}
	for _, count := range live.Report().Copies {
		if count.Events != uint64(cfg.Streams*cfg.Rounds) || count.Primed != uint64(cfg.Streams*PrimingEvents) {
			t.Fatal(count)
		}
	}
}
