package workload

import (
	"errors"
	"fmt"
	"math"
	"sort"
	"sync"
	"time"
)

// Timed profiles. Each sends agent-episode-v1 records, byte for byte, on a
// deterministic per-stream schedule. The profile name identifies the schedule.
const (
	// PacedVersion sends one record per append at measured session timing.
	PacedVersion = "agent-paced-v1"
	// BurstVersion uses the same schedule and hands co-written records (gaps at
	// or below the burst window) and any backlog to one multi-record append.
	BurstVersion = "agent-burst-v1"
	// DeltasVersion is a hypothetical design what-if: no public log stores
	// streamed model deltas. Each response is a 10–40 records/s run lasting 5–25 s.
	DeltasVersion = "agent-deltas-v1"
)

// Batched reports whether a timed profile groups records into one append.
func Batched(profile string) bool { return profile == BurstVersion || profile == DeltasVersion }

// Timed reports whether a profile name is one of the scheduled profiles.
func Timed(profile string) bool {
	return profile == PacedVersion || profile == BurstVersion || profile == DeltasVersion
}

type quantile struct {
	p     float64
	value float64
}

// gapQuantiles is the pooled distribution of gaps between consecutive log
// records in one session. p10–p99.9 come from the log-line gaps of 29 real
// Claude Code sessions (14,138 gaps) pooled with an equal-sized sample of real
// pi coding-agent sessions. Source: aperiodic-io/precog,
// "reports/Agent event burstiness.md" (research_notes/Agent event burstiness/).
// The p0 and p100 end points are not measured; they only bound the
// interpolation. Values are seconds; interpolation is linear in log(gap).
var gapQuantiles = [...]quantile{
	{0, 0.0002},
	{0.10, 0.007},
	{0.25, 0.03},
	{0.50, 2.0},
	{0.75, 5.0},
	{0.90, 14},
	{0.95, 31},
	{0.99, 183},
	{0.999, 7200}, // person away
	{1, 86400},
}

// episodeQuantiles is the number of records in one session. The report gives
// per-dataset medians only (pi 52, OpenHands ~38–96, Terminal-Bench 80, real
// Claude Code 341–420), so this spread around a median of 100 is a modelling
// choice, not a fitted distribution. Interpolation is linear in log(records).
var episodeQuantiles = [...]quantile{
	{0, 8},
	{0.25, 40},
	{0.50, 100},
	{0.75, 250},
	{0.90, 500},
	{1, 2000},
}

func interpolate(table []quantile, u float64) float64 {
	u = min(max(u, 0), 1)
	for i := 1; i < len(table); i++ {
		if u <= table[i].p {
			a, b := table[i-1], table[i]
			f := (u - a.p) / (b.p - a.p)
			return math.Exp(math.Log(a.value) + f*(math.Log(b.value)-math.Log(a.value)))
		}
	}
	return table[len(table)-1].value
}

func probability(table []quantile, value float64) float64 {
	if value <= table[0].value {
		return 0
	}
	for i := 1; i < len(table); i++ {
		if value <= table[i].value {
			a, b := table[i-1], table[i]
			f := (math.Log(value) - math.Log(a.value)) / (math.Log(b.value) - math.Log(a.value))
			return a.p + f*(b.p-a.p)
		}
	}
	return 1
}

// GapQuantile is the inverse CDF of the uncapped gap distribution.
func GapQuantile(u float64) time.Duration {
	return time.Duration(interpolate(gapQuantiles[:], u) * float64(time.Second))
}

// GapProbability is the CDF of the uncapped gap distribution.
func GapProbability(gap time.Duration) float64 {
	return probability(gapQuantiles[:], gap.Seconds())
}

// Schedule assigns every record of a timed profile a send time, derived only
// from (seed, slot) and (seed, stream, sequence) like the payloads.
//
// A slot is one continuously active session position. Slot j runs sessions
// m = 0, 1, ... on streams j + m*Sessions; each session writes one episode and
// its stream then stays dormant, so active writers stay constant while stored
// streams grow.
type Schedule struct {
	Profile  string
	Seed     uint64
	Sessions int
	// Stagger, when positive, spreads each slot's first record uniformly over
	// [0, Stagger). When zero, the first record is due after a draw from the
	// equilibrium (forward-recurrence) gap distribution, so every slot is in
	// its stationary state from the start. A uniform start over-represents short
	// gaps until the run is long compared with the longest gaps.
	Stagger time.Duration
	// GapCap truncates the gap distribution: gaps above it are never drawn.
	GapCap time.Duration
	// Window merges records whose gap is at most Window into one append in the
	// batched profiles.
	Window time.Duration
	// Linger also merges every record due within Linger of a group's first
	// record in the batched profiles, as a client-side linger would.
	Linger time.Duration
}

const MaxSessions = 1_000_000

func (s Schedule) Validate() error {
	if !Timed(s.Profile) {
		return fmt.Errorf("unknown timed profile %q", s.Profile)
	}
	if s.Sessions <= 0 || s.Sessions > MaxSessions {
		return fmt.Errorf("sessions must be between 1 and %d", MaxSessions)
	}
	if s.Stagger < 0 || s.GapCap < 10*time.Second || s.Window < 0 || s.Window > time.Second ||
		s.Linger < 0 || s.Linger > time.Second {
		return errors.New("stagger must be non-negative, the gap cap at least 10s, and the window and linger at most 1s")
	}
	return nil
}

// Uniform draws in [0, 1) separated by purpose so no draw reuses payload bits.
const (
	saltGap      = 0x6a09e667f3bcc909
	saltLength   = 0xbb67ae8584caa73b
	saltOffset   = 0x3c6ef372fe94f82b
	saltRate     = 0xa54ff53a5f1d36f1
	saltDuration = 0x510e527fade682d1
)

func (s Schedule) unit(salt uint64, stream uint32, seq uint64) float64 {
	session := mix(s.Seed ^ salt ^ (uint64(stream)+1)*0x9e3779b97f4a7c15)
	return float64(mix(session^(seq+1)*0xd1b54a32d192ed03)>>11) / (1 << 53)
}

// Gap is the scheduled interval before record seq of a stream. For seq 0 it
// is the interval between the previous session on the slot and this one.
func (s Schedule) Gap(stream uint32, seq uint64) time.Duration {
	return s.gapAbove(stream, seq, 0)
}

func (s Schedule) gapAbove(stream uint32, seq uint64, floor time.Duration) time.Duration {
	lo, hi := GapProbability(floor), GapProbability(s.GapCap)
	return min(GapQuantile(lo+s.unit(saltGap, stream, seq)*(hi-lo)), s.GapCap)
}

// MeanGap is the mean of the capped gap distribution; its inverse is the
// stationary records/s of one session.
func (s Schedule) MeanGap() time.Duration {
	table := residualTable(s.GapCap)
	return time.Duration(table[len(table)-1] / residualGrid * float64(time.Second))
}

// EpisodeLength is the number of records in the session written to a stream.
// In agent-deltas-v1 it is the number of streamed model responses instead.
func (s Schedule) EpisodeLength(stream uint32) uint64 {
	n := uint64(math.Round(interpolate(episodeQuantiles[:], s.unit(saltLength, stream, 0))))
	if s.Profile == DeltasVersion {
		// agent-episode-v1 has four model responses per fourteen records.
		return max(1, n*4/14)
	}
	return max(PrimingRecords, n)
}

// PrimingRecords is the session start and user message every session opens with.
const PrimingRecords = 2

// Offset is the first record time of a slot.
func (s Schedule) Offset(slot uint32) time.Duration {
	if s.Stagger > 0 {
		return time.Duration(s.unit(saltOffset, slot, ^uint64(0)) * float64(s.Stagger))
	}
	// Forward recurrence time: a length-biased gap, then a uniform point in it.
	table := residualTable(s.GapCap)
	r := s.unit(saltOffset, slot, ^uint64(0)) * table[len(table)-1]
	i := sort.SearchFloat64s(table, r)
	gap := s.capped(min(float64(i)+0.5, residualGrid-0.5) / residualGrid)
	return time.Duration(s.unit(saltOffset, slot, ^uint64(1)) * float64(gap))
}

const residualGrid = 1 << 16

var residualTables sync.Map // GapCap -> []float64

// residualTable is the cumulative gap length over an even grid of the capped
// gap distribution's probability, for length-biased sampling.
func residualTable(cap time.Duration) []float64 {
	if t, ok := residualTables.Load(cap); ok {
		return t.([]float64)
	}
	s := Schedule{GapCap: cap}
	table := make([]float64, residualGrid)
	total := 0.0
	for i := range table {
		total += s.capped((float64(i) + 0.5) / residualGrid).Seconds()
		table[i] = total
	}
	residualTables.Store(cap, table)
	return table
}

// capped maps u in [0, 1) to a gap of the distribution truncated at GapCap.
func (s Schedule) capped(u float64) time.Duration {
	return min(GapQuantile(u*GapProbability(s.GapCap)), s.GapCap)
}

// Cursor is a position in one slot's schedule: the next record to send.
type Cursor struct {
	Slot    uint32
	Session uint32
	Stream  uint32
	Seq     uint64
	At      time.Duration // scheduled time of record Seq, from the run start
	left    uint64        // records (or responses) still to start after this one
	run     uint32        // agent-deltas-v1: records left in the current response
	step    time.Duration // agent-deltas-v1: interval inside the current response
}

func (s Schedule) stream(slot, session uint32) (uint32, error) {
	id := uint64(slot) + uint64(session)*uint64(s.Sessions)
	if id > math.MaxUint32 {
		return 0, errors.New("stream identifier space exhausted")
	}
	return uint32(id), nil
}

// Start is the first record of a slot.
func (s Schedule) Start(slot uint32) Cursor {
	c := Cursor{Slot: slot, Stream: slot, At: s.Offset(slot)}
	s.open(&c)
	return c
}

func (s Schedule) open(c *Cursor) {
	c.Seq = 0
	c.left = s.EpisodeLength(c.Stream) - 1
	if s.Profile == DeltasVersion {
		s.response(c)
	}
}

func (s Schedule) response(c *Cursor) {
	rate := 10 + 30*s.unit(saltRate, c.Stream, c.Seq)
	seconds := 5 + 20*s.unit(saltDuration, c.Stream, c.Seq)
	c.run = uint32(max(1, math.Round(rate*seconds))) - 1
	c.step = time.Duration(float64(time.Second) / rate)
}

// LastInSession reports whether the cursor's record ends its session.
func (c Cursor) LastInSession() bool { return c.left == 0 && c.run == 0 }

// Advance moves the cursor to the next record of its slot, opening the next
// session on a fresh stream after the last record of an episode.
func (s Schedule) Advance(c *Cursor) error {
	switch {
	case c.run > 0:
		c.run--
		c.Seq++
		c.At += c.step
	case c.left > 0:
		c.left--
		c.Seq++
		if s.Profile == DeltasVersion {
			// Between responses: tool work or the user, never a co-written gap.
			c.At += s.gapAbove(c.Stream, c.Seq, time.Second)
			s.response(c)
		} else {
			c.At += s.Gap(c.Stream, c.Seq)
		}
	default:
		next, err := s.stream(c.Slot, c.Session+1)
		if err != nil {
			return err
		}
		c.Session++
		c.Stream = next
		c.At += s.Gap(c.Stream, 0)
		s.open(c)
	}
	return nil
}

// GroupEnd is the scheduled time of the last record merged with the cursor's
// record by the burst window or linger, and the group's size, up to max
// records. Groups never cross sessions. Unbatched profiles always return one.
func (s Schedule) GroupEnd(c Cursor, max int) (time.Duration, int) {
	if !Batched(s.Profile) {
		return c.At, 1
	}
	first, n := c.At, 1
	for n < max && !c.LastInSession() {
		next := c
		if s.Advance(&next) != nil || (next.At-c.At > s.Window && next.At-first > s.Linger) {
			break
		}
		c = next
		n++
	}
	return c.At, n
}
