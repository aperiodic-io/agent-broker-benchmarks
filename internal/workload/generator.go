// Package workload generates reproducible, synthetic coding-agent telemetry.
package workload

import (
	"encoding/json"
	"strconv"
	"sync"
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

// appendText appends size bytes of seeded prose or tool output as the body
// of a JSON string: each newline is written escaped, and every other byte the
// word lists contain needs no escaping (TestWordsNeedNoEscaping). The text is
// what the original fmt-based generator wrote (generator_reference_test.go).
func appendText(dst []byte, size int, seed uint64, tool bool) []byte {
	raw := 0 // unescaped bytes written
	for line := 0; raw < size; line++ {
		mark := len(dst)
		n := mix(seed + uint64(line)*0x9e3779b97f4a7c15)
		component := components[n%uint64(len(components))]
		note := notes[n>>16%uint64(len(notes))]
		if tool {
			dst = append(dst, paths[n>>8%uint64(len(paths))]...)
			dst = append(dst, '/')
			dst = append(dst, component...)
			dst = append(dst, '_')
			dst = appendHex(dst, n>>32&255, 2)
			dst = append(dst, ".rs:"...)
			dst = strconv.AppendUint(dst, n>>27%2200+1, 10)
			dst = append(dst, ": "...)
			dst = append(dst, note...)
			dst = append(dst, "; checked="...)
			dst = strconv.AppendUint(dst, n>>24%17, 10)
			dst = append(dst, " digest="...)
			dst = appendHex(dst, uint64(uint32(n)), 8)
		} else {
			dst = append(dst, actions[n%uint64(len(actions))]...)
			dst = append(dst, " the "...)
			dst = append(dst, component...)
			dst = append(dst, ". "...)
			dst = append(dst, note...)
		}
		dst = append(dst, '\\', 'n')
		raw += len(dst) - mark - 1
	}
	if excess := raw - size; excess > 0 {
		// The cut falls inside the last line: drop its escaped newline (one
		// raw byte, two written) and the rest of the excess.
		dst = dst[:len(dst)-excess-1]
	}
	return dst
}

// appendHex appends v in lowercase hex, zero-padded to width digits.
func appendHex(dst []byte, v uint64, width int) []byte {
	const digits = "0123456789abcdef"
	var buf [16]byte
	i := len(buf)
	for v > 0 || len(buf)-i < width {
		i--
		buf[i] = digits[v&15]
		v >>= 4
	}
	return append(dst, buf[i:]...)
}

// appendString appends s as a JSON string exactly as encoding/json does,
// HTML escaping included. Every generated string is ASCII; anything else
// takes encoding/json's own path.
func appendString(dst []byte, s []byte) []byte {
	const hex = "0123456789abcdef"
	dst = append(dst, '"')
	from := 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 0x80 {
			quoted, _ := json.Marshal(string(s))
			return append(dst[:len(dst)-1], quoted...)
		}
		if c >= 0x20 && c != '"' && c != '\\' && c != '<' && c != '>' && c != '&' {
			continue
		}
		dst = append(dst, s[from:i]...)
		switch c {
		case '"', '\\':
			dst = append(dst, '\\', c)
		case '\n':
			dst = append(dst, '\\', 'n')
		case '\r':
			dst = append(dst, '\\', 'r')
		case '\t':
			dst = append(dst, '\\', 't')
		default:
			dst = append(dst, '\\', 'u', '0', '0', hex[c>>4], hex[c&15])
		}
		from = i + 1
	}
	dst = append(dst, s[from:]...)
	return append(dst, '"')
}

var scratch = sync.Pool{New: func() any { b := make([]byte, 0, 16<<10); return &b }}

// Event returns the record for a stream and sequence. Its bytes are a pure
// function of the seed, stream and sequence, and equal what encoding/json
// produced for the original struct-and-map form: struct fields in order, map
// keys sorted.
func (g Generator) Event(stream uint32, seq uint64) Event {
	b := scratch.Get().(*[]byte)
	e := g.AppendEvent((*b)[:0], stream, seq)
	out := e.Payload
	e.Payload = append([]byte(nil), out...)
	if cap(out) <= 256<<10 { // Keep the pool from holding the rare huge buffer.
		*b = out
		scratch.Put(b)
	}
	return e
}

// AppendEvent is Event with the payload written over dst, which the caller
// may reuse once nothing reads the payload.
func (g Generator) AppendEvent(dst []byte, stream uint32, seq uint64) Event {
	session := mix(g.seed ^ (uint64(stream)+1)*0x9e3779b97f4a7c15)
	random := mix(session ^ (seq+1)*0xd1b54a32d192ed03)
	component := components[session%uint64(len(components))]
	out := append(dst, `{"schema":"`+Version+`","stream":`...)
	out = strconv.AppendUint(out, uint64(stream), 10)
	out = append(out, `,"seq":`...)
	out = strconv.AppendUint(out, seq, 10)
	key := func(name string) { out = append(out, name...) }
	str := func(s []byte) { out = appendString(out, s) }
	num := func(v uint64) { out = strconv.AppendUint(out, v, 10) }
	text := func(size int, seed uint64, tool bool) {
		out = append(out, '"')
		out = appendText(out, size, seed, tool)
		out = append(out, '"')
	}
	kind := "session.start"
	switch seq {
	case 0:
		key(`,"kind":"session.start","body":{"agent":"coding-agent","task":`)
		str([]byte("investigate a reproducible regression in the " + component))
	case 1:
		kind = "user.message"
		key(`,"kind":"user.message","body":{"content":`)
		text(180+int(random%860), random, false)
		key(`,"role":"user"`)
	default:
		step := (seq - 2) % uint64(len(cycle))
		turn := (seq - 2) / uint64(len(cycle))
		kind = cycle[step]
		key(`,"kind":"` + kind + `","body":{`)
		switch kind {
		case "model.request":
			// A stable prefix with a smaller turn-specific suffix; the inline
			// context budget is capped by this telemetry profile.
			key(`"input_delta":`)
			text(140+int(random%1450), random, false)
			key(`,"model":"coding-model","source_context":`)
			text(1200+int(session%5300), session, true)
			key(`,"step":`)
			num(step)
			key(`,"turn":`)
			num(turn)
		case "model.delta":
			key(`"index":`)
			num(step)
			key(`,"text":`)
			text(64+int(random%950), random, false)
			key(`,"turn":`)
			num(turn)
		case "tool.call":
			tool := [...]string{"read_file", "search", "run_tests", "apply_patch"}
			key(`"call":`)
			num(seq)
			key(`,"line":`)
			num(random%2000 + 1)
			key(`,"name":"` + tool[random%4] + `","path":"src/` + component + `.rs"`)
		case "tool.result":
			n := 256 + int(random%3000)
			switch random % 32 {
			case 0:
				n += 96 * 1024
			case 1, 2, 3:
				n += 12 * 1024
			}
			key(`"call":`)
			num(seq - 1)
			key(`,"exit_code":`)
			num(random % 23 / 22)
			key(`,"output":`)
			text(n, random, true)
		case "checkpoint":
			key(`"after":`)
			num(seq - 1)
			key(`,"state":`)
			text(350+int(random%3800), random, false)
		case "assistant.message":
			key(`"content":`)
			text(240+int(random%2800), random, false)
			key(`,"role":"assistant"`)
		}
	}
	out = append(out, '}', '}')
	return Event{stream, seq, kind, out}
}
