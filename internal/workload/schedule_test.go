package workload

import (
	"math"
	"slices"
	"testing"
	"time"
)

func paced(profile string) Schedule {
	return Schedule{Profile: profile, Seed: 20261128, Sessions: 1000, Stagger: time.Minute,
		GapCap: 7 * 24 * time.Hour, Window: 10 * time.Millisecond}
}

func TestSampledGapsReproduceTheMeasuredQuantiles(t *testing.T) {
	s := paced(PacedVersion) // A cap above p100 leaves the distribution uncapped.
	var gaps []float64
	for stream := uint32(0); stream < 2000; stream++ {
		for seq := uint64(1); seq <= 100; seq++ {
			gaps = append(gaps, s.Gap(stream, seq).Seconds())
		}
	}
	slices.Sort(gaps)
	for _, q := range gapQuantiles[1 : len(gapQuantiles)-1] {
		got := gaps[int(q.p*float64(len(gaps)))]
		// 200,000 draws: within 10% in value below p99.9, 35% at the sparse p99.9.
		tolerance := 0.10
		if q.p > 0.99 {
			tolerance = 0.35
		}
		if math.Abs(math.Log(got/q.value)) > tolerance {
			t.Errorf("p%g gap %.4fs, expected %.4fs", q.p*100, got, q.value)
		}
	}
}

func TestGapCapRemovesLongAbsences(t *testing.T) {
	s := paced(PacedVersion)
	s.GapCap = 900 * time.Second
	var longest time.Duration
	var total time.Duration
	n := 0
	for stream := uint32(0); stream < 500; stream++ {
		for seq := uint64(1); seq <= 200; seq++ {
			gap := s.Gap(stream, seq)
			longest = max(longest, gap)
			total += gap
			n++
		}
	}
	if longest > s.GapCap || longest < 300*time.Second {
		t.Fatalf("longest capped gap %v", longest)
	}
	// The truncated distribution's busy rate stays near the measured 0.2–0.3 events/s.
	rate := float64(n) / total.Seconds()
	if rate < 0.06 || rate > 1.1 {
		t.Fatalf("mean rate %.3f events/s outside the measured range", rate)
	}
	if p := GapProbability(GapQuantile(0.42)); math.Abs(p-0.42) > 1e-9 {
		t.Fatalf("CDF does not invert the quantile function: %v", p)
	}
}

func TestCoWrittenRecordsMatchTheMeasuredBurstShape(t *testing.T) {
	s := paced(BurstVersion)
	s.GapCap = 900 * time.Second
	var records, grouped, groups int
	var sizes []int
	for slot := uint32(0); slot < 300; slot++ {
		c := s.Start(slot)
		for c.Session == 0 {
			_, n := s.GroupEnd(c, 64)
			for range n {
				if err := s.Advance(&c); err != nil {
					t.Fatal(err)
				}
			}
			records += n
			groups++
			sizes = append(sizes, n)
			if n > 1 {
				grouped += n
			}
		}
	}
	slices.Sort(sizes)
	mean := float64(records) / float64(groups)
	share := float64(grouped) / float64(records)
	p99 := sizes[len(sizes)*99/100]
	if mean < 1.1 || mean > 1.25 || share < 0.15 || share > 0.35 || p99 < 2 || p99 > 5 {
		t.Fatalf("records per append %.3f, share in groups %.3f, p99 group %d", mean, share, p99)
	}
}

func TestScheduleIsDeterministicAndSessionsChurnOntoFreshStreams(t *testing.T) {
	a, b := paced(PacedVersion), paced(PacedVersion)
	other := paced(PacedVersion)
	other.Seed++
	ca, cb, co := a.Start(7), b.Start(7), other.Start(7)
	if ca.At >= a.Stagger || ca.At != cb.At || ca.At == co.At || ca.Stream != 7 {
		t.Fatalf("slot start %+v %+v %+v", ca, cb, co)
	}
	length := a.EpisodeLength(7)
	for i := uint64(1); i <= length; i++ {
		prev := ca
		if err := a.Advance(&ca); err != nil {
			t.Fatal(err)
		}
		if err := b.Advance(&cb); err != nil {
			t.Fatal(err)
		}
		if ca != cb || ca.At <= prev.At && ca.At != prev.At {
			t.Fatalf("diverged at %d: %+v %+v", i, ca, cb)
		}
		if i < length && (ca.Stream != 7 || ca.Seq != i || prev.LastInSession()) {
			t.Fatalf("episode ended early at %d: %+v", i, ca)
		}
	}
	if ca.Session != 1 || ca.Stream != 7+uint32(a.Sessions) || ca.Seq != 0 {
		t.Fatalf("next session did not move to a fresh stream: %+v", ca)
	}
	for stream := uint32(0); stream < 1000; stream++ {
		if n := a.EpisodeLength(stream); n < PrimingRecords || n > 2000 {
			t.Fatalf("episode length %d", n)
		}
	}
}

func TestDeltaResponsesStreamAtTheHypotheticalRate(t *testing.T) {
	s := paced(DeltasVersion)
	s.GapCap = 900 * time.Second
	c := s.Start(3)
	begin, n := c.At, 1
	for {
		prev := c
		if err := s.Advance(&c); err != nil {
			t.Fatal(err)
		}
		if c.At-prev.At >= time.Second || c.Session != 0 {
			break
		}
		n++
	}
	rate := float64(n-1) / (c.At - begin).Seconds()
	if n < 50 || n > 1000 || rate < 1 {
		t.Fatalf("first response: %d records", n)
	}
	if err := s.Validate(); err != nil {
		t.Fatal(err)
	}
	if (Schedule{Profile: Version, Sessions: 1, GapCap: time.Hour}).Validate() == nil {
		t.Fatal("agent-episode-v1 has no schedule")
	}
}

func TestEquilibriumStartIsStationaryFromTheFirstSecond(t *testing.T) {
	stationary := paced(PacedVersion)
	stationary.Stagger, stationary.GapCap = 0, 900*time.Second
	uniform := stationary
	uniform.Stagger = 10 * time.Second
	count := func(s Schedule, window time.Duration) float64 {
		n := 0
		for slot := uint32(0); slot < 20000; slot++ {
			for c := s.Start(slot); c.At < window; n++ {
				if err := s.Advance(&c); err != nil {
					t.Fatal(err)
				}
			}
		}
		return float64(n) / 20000
	}
	want := 60 / stationary.MeanGap().Seconds()
	if got := count(stationary, time.Minute); math.Abs(got/want-1) > 0.1 {
		t.Fatalf("equilibrium start: %.2f records per slot in a minute, stationary %.2f", got, want)
	}
	// A fresh uniform start over-represents short gaps for minutes.
	if got := count(uniform, time.Minute); got < want*1.3 {
		t.Fatalf("uniform start: %.2f records per slot, expected a transient above %.2f", got, want)
	}
	if mean := stationary.MeanGap(); mean < 7*time.Second || mean > 10*time.Second {
		t.Fatalf("mean capped gap %v", mean)
	}
}
