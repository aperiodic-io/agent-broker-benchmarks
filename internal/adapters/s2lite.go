package adapters

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/aperiodic-io/agent-broker-benchmarks/internal/bench"
	"github.com/aperiodic-io/agent-broker-benchmarks/internal/workload"
)

// S2Basin is the one basin every s2-lite run writes to. Each cluster is
// fresh, and streams carry the run's namespace.
const S2Basin = "agent-bench"

// s2lite speaks the S2 REST API: one unary JSON append per request. Records
// travel as raw UTF-8 bodies, which the JSON payloads already are. s2-lite
// acknowledges an append only after SlateDB has made its write-ahead log
// durable in the object store, here a three-node Silo erasure set.
type s2lite struct {
	base   string
	client *http.Client
}

type s2Record struct {
	Body string `json:"body"`
}

type s2Position struct {
	SeqNum uint64 `json:"seq_num"`
}

type s2Ack struct {
	Start s2Position `json:"start"`
	End   s2Position `json:"end"`
}

type s2Batch struct {
	Records []struct {
		SeqNum uint64 `json:"seq_num"`
		Body   string `json:"body"`
	} `json:"records"`
}

func newS2Lite(endpoint string, workers int) *s2lite {
	transport := &http.Transport{
		Proxy:               nil, // the cluster is local; never route through an HTTP proxy
		DialContext:         (&net.Dialer{Timeout: 3 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		MaxIdleConns:        workers + 16,
		MaxIdleConnsPerHost: workers + 16,
		IdleConnTimeout:     5 * time.Minute,
	}
	return &s2lite{base: "http://" + endpoint + "/v1", client: &http.Client{Transport: transport}}
}

func (s *s2lite) do(ctx context.Context, method, path string, body any, out any, ok ...int) error {
	var reader io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return err
		}
		reader = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, s.base+path, reader)
	if err != nil {
		return err
	}
	req.Header.Set("s2-basin", S2Basin)
	req.Header.Set("s2-format", "raw")
	req.Header.Set("accept", "application/json")
	if body != nil {
		req.Header.Set("content-type", "application/json")
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	accepted := false
	for _, code := range ok {
		accepted = accepted || resp.StatusCode == code
	}
	if !accepted {
		return fmt.Errorf("s2-lite %s %s: HTTP %d: %s", method, path, resp.StatusCode, bytes.TrimSpace(data))
	}
	if out != nil {
		return json.Unmarshal(data, out)
	}
	return nil
}

func (s *s2lite) append(ctx context.Context, name string, events []workload.Event) error {
	records := make([]s2Record, len(events))
	for i, ev := range events {
		records[i] = s2Record{Body: string(ev.Payload)}
	}
	var ack s2Ack
	if err := s.do(ctx, http.MethodPost, "/streams/"+url.PathEscape(name)+"/records",
		map[string]any{"records": records}, &ack, http.StatusOK); err != nil {
		return err
	}
	if ack.End.SeqNum-ack.Start.SeqNum != uint64(len(events)) {
		return fmt.Errorf("s2-lite acknowledged %d of %d records on %s", ack.End.SeqNum-ack.Start.SeqNum, len(events), name)
	}
	return nil
}

func openS2Lite(ctx context.Context, nodes []string, workers int) (Target, error) {
	s := newS2Lite(nodes[0], workers)
	setup, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	err := s.do(setup, http.MethodPost, "/basins",
		map[string]any{"basin": S2Basin, "config": map[string]any{"create_stream_on_append": true}},
		nil, http.StatusCreated)
	if err != nil {
		return Target{}, fmt.Errorf("create basin: %w", err)
	}
	batch := func(ctx context.Context, name string, events []workload.Event) error {
		return s.append(ctx, name, events)
	}
	return Target{
		Writer: func(_ int) bench.Publisher {
			return batchWriter{writer: func(ctx context.Context, name string, ev workload.Event) error {
				return batch(ctx, name, []workload.Event{ev})
			}, batch: batch}
		},
		Close: func() { s.client.CloseIdleConnections() },
		Verify: func(ctx context.Context, exp bench.Expect) (int, error) {
			return verifyS2Lite(ctx, s, exp)
		},
		Evidence: map[string]any{"api": "POST /v1/streams/{stream}/records (unary JSON, raw bodies)",
			"durability":    "SlateDB WAL durable in the object store before acknowledgment",
			"object_store":  "Silo, three nodes, one drive each, erasure parity EC:1 (write quorum 2 of 3)",
			"stable_copies": 2, "storage_nodes": 3, "s2_lite_nodes": 1},
	}, nil
}

// verifyS2Lite reads every record of each sampled stream from the start and
// checks the tail, so a stream holds exactly the acknowledged records.
func verifyS2Lite(ctx context.Context, s *s2lite, exp bench.Expect) (int, error) {
	g := workload.New(exp.Seed)
	count := 0
	for _, id := range sampledStreams(exp) {
		name := workload.Name(exp.Namespace, id)
		want := uint64(exp.Events(id))
		var tail struct {
			Tail s2Position `json:"tail"`
		}
		path := "/streams/" + url.PathEscape(name) + "/records"
		if err := s.do(ctx, http.MethodGet, path+"/tail", nil, &tail, http.StatusOK); err != nil {
			return count, err
		}
		if tail.Tail.SeqNum != want {
			return count, fmt.Errorf("s2-lite stream %s holds %d records, expected %d", name, tail.Tail.SeqNum, want)
		}
		for seq := uint64(0); seq < want; {
			var batch s2Batch
			query := "?seq_num=" + strconv.FormatUint(seq, 10) + "&count=" + strconv.FormatUint(min(want-seq, 1000), 10)
			if err := s.do(ctx, http.MethodGet, path+query, nil, &batch, http.StatusOK); err != nil {
				return count, err
			}
			if len(batch.Records) == 0 {
				return count, errors.New("s2-lite read returned no records before the tail")
			}
			for _, r := range batch.Records {
				if r.SeqNum != seq || r.Body != string(g.Event(id, seq).Payload) {
					return count, fmt.Errorf("readback mismatch for %s at sequence %d", name, seq)
				}
				seq++
				count++
			}
		}
	}
	return count, nil
}
