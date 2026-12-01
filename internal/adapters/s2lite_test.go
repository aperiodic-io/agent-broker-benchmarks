package adapters

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/aperiodic-io/agent-broker-benchmarks/internal/bench"
	"github.com/aperiodic-io/agent-broker-benchmarks/internal/workload"
)

// fakeS2 keeps streams in memory behind the subset of the S2 REST API the
// adapter uses, so the request shapes and checks are exercised end to end.
type fakeS2 struct {
	mu      sync.Mutex
	streams map[string][]string
	short   bool // acknowledge one record fewer than sent
	basin   bool
}

func (f *fakeS2) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if r.URL.Path == "/v1/basins" && r.Method == http.MethodPost {
		f.basin = true
		w.WriteHeader(http.StatusCreated)
		return
	}
	if r.Header.Get("s2-basin") != S2Basin || r.Header.Get("s2-format") != "raw" || !f.basin {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	path := strings.TrimPrefix(r.URL.Path, "/v1/streams/")
	name, rest, _ := strings.Cut(path, "/")
	switch {
	case r.Method == http.MethodPost && rest == "records":
		var in struct{ Records []s2Record }
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		start := len(f.streams[name])
		for _, rec := range in.Records {
			f.streams[name] = append(f.streams[name], rec.Body)
		}
		end := len(f.streams[name])
		if f.short {
			end--
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"start": map[string]int{"seq_num": start},
			"end": map[string]int{"seq_num": end}, "tail": map[string]int{"seq_num": end}})
	case r.Method == http.MethodGet && rest == "records/tail":
		_ = json.NewEncoder(w).Encode(map[string]any{"tail": map[string]int{"seq_num": len(f.streams[name])}})
	case r.Method == http.MethodGet && rest == "records":
		from, _ := strconv.Atoi(r.URL.Query().Get("seq_num"))
		count, _ := strconv.Atoi(r.URL.Query().Get("count"))
		records := []map[string]any{}
		for i := from; i < len(f.streams[name]) && i < from+min(count, 3); i++ { // short pages
			records = append(records, map[string]any{"seq_num": i, "body": f.streams[name][i]})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"records": records})
	default:
		http.NotFound(w, r)
	}
}

func TestS2LiteAppendsBatchesAndReplaysSampledStreams(t *testing.T) {
	fake := &fakeS2{streams: map[string][]string{}}
	server := httptest.NewServer(fake)
	defer server.Close()
	ctx := context.Background()
	target, err := Open(ctx, "s2lite", []string{strings.TrimPrefix(server.URL, "http://"), "x:1", "y:1"},
		"bench", "", 4, false, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer target.Close()
	g := workload.New(3)
	counts := map[uint32]int{1: 7, 2: 1}
	pub := target.Writer(0).(bench.BatchPublisher)
	for id, n := range counts {
		name := workload.Name("bench", id)
		if err := pub.AppendBatch(ctx, name, []workload.Event{g.Event(id, 0), g.Event(id, 1)}[:min(n, 2)]); err != nil {
			t.Fatal(err)
		}
		for seq := 2; seq < n; seq++ {
			if err := target.Writer(0).Append(ctx, name, g.Event(id, uint64(seq))); err != nil {
				t.Fatal(err)
			}
		}
	}
	verified, err := target.Verify(ctx, bench.NewExpect("bench", 3, counts))
	if err != nil || verified != 8 {
		t.Fatalf("verified %d records: %v", verified, err)
	}
	// A changed byte, a missing record and a short acknowledgment all fail.
	fake.streams[workload.Name("bench", 1)][4] += " "
	if _, err := target.Verify(ctx, bench.NewExpect("bench", 3, counts)); err == nil {
		t.Fatal("changed payload was accepted")
	}
	if _, err := target.Verify(ctx, bench.NewExpect("bench", 3, map[uint32]int{1: 7, 2: 2})); err == nil {
		t.Fatal("missing record was accepted")
	}
	fake.short = true
	if err := target.Writer(0).Append(ctx, workload.Name("bench", 2), g.Event(2, 1)); err == nil {
		t.Fatal("partial acknowledgment was accepted")
	}
}
