// Package workload generates reproducible, synthetic coding-agent telemetry.
package workload

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
)

const Version = "agent-episode-v1"

type Generator struct {
	seed uint64
}

type Event struct {
	Stream   uint32
	Sequence uint64
	Kind     string
	Payload  []byte
}

func New(seed uint64) Generator { return Generator{seed: seed} }

func Name(run string, stream uint32) string {
	return "agent." + run + "." + strconv.FormatUint(uint64(stream), 10)
}

// mix is SplitMix64's output function. No shared random state makes concurrent
// generation and replay independent of worker scheduling.
func mix(n uint64) uint64 {
	n = (n ^ n>>30) * 0xbf58476d1ce4e5b9
	n = (n ^ n>>27) * 0x94d049bb133111eb
	return n ^ n>>31
}

var cycle = [...]string{"model.request", "model.delta", "tool.call", "tool.result",
	"model.request", "model.delta", "checkpoint", "model.request", "model.delta", "tool.call",
	"tool.result", "model.request", "model.delta", "assistant.message"}

var components = [...]string{"parser", "router", "cache", "storage", "transport", "scheduler", "index", "worker"}
var actions = [...]string{"inspect", "compare", "validate", "update", "reproduce", "measure", "resolve"}
var paths = [...]string{"src", "internal", "crates", "tests", "docs", "bench", "clients"}
var notes = [...]string{
	"The retry must reuse its original identifier and retain the cursor after the commit.",
	"The trace points to a stale index after reopening the last segment.",
	"Record the baseline, exercise the corner case, and compare the output byte for byte.",
	"The slow follower should resume from its cursor without holding the producer.",
	"Check the effective configuration before attributing the timing to the hot path.",
	"The fixture needs a second writer so the test can distinguish delivery order from append order.",
	"The last checkpoint predates the change. Verify both the reopened log and the live tail.",
	"Keep the original test and add the missing assertion at the boundary.",
}

func text(size int, seed uint64, format string) string {
	var out strings.Builder
	out.Grow(size + 256)
	for line := 0; out.Len() < size; line++ {
		n := mix(seed + uint64(line)*0x9e3779b97f4a7c15)
		component := components[n%uint64(len(components))]
		note := notes[n>>16%uint64(len(notes))]
		switch format {
		case "tool":
			fmt.Fprintf(&out, "%s/%s_%02x.rs:%d: %s; checked=%d digest=%08x\n",
				paths[n>>8%uint64(len(paths))], component, n>>32&255, n>>27%2200+1, note, n>>24%17, uint32(n))
		default:
			fmt.Fprintf(&out, "%s the %s. %s\n", actions[n%uint64(len(actions))], component, note)
		}
	}
	return out.String()[:size]
}

func (g Generator) Event(stream uint32, seq uint64) Event {
	session := mix(g.seed ^ (uint64(stream)+1)*0x9e3779b97f4a7c15)
	random := mix(session ^ (seq+1)*0xd1b54a32d192ed03)
	component := components[session%uint64(len(components))]
	kind := "session.start"
	var body any
	switch seq {
	case 0:
		body = struct {
			Agent string `json:"agent"`
			Task  string `json:"task"`
		}{"coding-agent", "investigate a reproducible regression in the " + component}
	case 1:
		kind = "user.message"
		body = map[string]string{"role": "user", "content": text(180+int(random%860), random, "text")}
	default:
		step := (seq - 2) % uint64(len(cycle))
		turn := (seq - 2) / uint64(len(cycle))
		kind = cycle[step]
		switch kind {
		case "model.request":
			// Preserve a stable prefix with a smaller turn-specific suffix. The
			// inline context budget is capped by this telemetry profile.
			body = map[string]any{
				"model": "coding-model", "turn": turn, "step": step,
				"source_context": text(1200+int(session%5300), session, "tool"),
				"input_delta":    text(140+int(random%1450), random, "text"),
			}
		case "model.delta":
			body = map[string]any{"turn": turn, "index": step, "text": text(64+int(random%950), random, "text")}
		case "tool.call":
			tool := [...]string{"read_file", "search", "run_tests", "apply_patch"}
			body = map[string]any{"call": seq, "name": tool[random%4], "path": "src/" + component + ".rs", "line": random%2000 + 1}
		case "tool.result":
			n := 256 + int(random%3000)
			switch random % 32 {
			case 0:
				n += 96 * 1024
			case 1, 2, 3:
				n += 12 * 1024
			}
			body = map[string]any{"call": seq - 1, "exit_code": random % 23 / 22, "output": text(n, random, "tool")}
		case "checkpoint":
			body = map[string]any{"after": seq - 1, "state": text(350+int(random%3800), random, "text")}
		case "assistant.message":
			body = map[string]string{"role": "assistant", "content": text(240+int(random%2800), random, "text")}
		}
	}
	record := struct {
		Schema   string `json:"schema"`
		Stream   uint32 `json:"stream"`
		Sequence uint64 `json:"seq"`
		Kind     string `json:"kind"`
		Body     any    `json:"body"`
	}{Version, stream, seq, kind, body}
	payload, err := json.Marshal(record)
	if err != nil {
		panic(err) // All event fields are JSON primitives.
	}
	return Event{stream, seq, kind, payload}
}
