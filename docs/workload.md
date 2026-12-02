# Workload research

Real coding-agent sessions alternate model generation and tool work. Some calls have
very long context and small output. For calibration, TraceLab's provider-level medians
are about 188–354 output tokens and roughly 1,000 freshly appended input tokens, with
much larger prompt prefixes. It also publishes heavy-tail tool information. This
benchmark models the broker-facing event stream rather than sending every model request's
full prompt. Its payload byte limits are workload choices. They are not estimates of
trace token lengths converted using a universal bytes/token ratio.
[TraceLab live dataset summary](https://tracelab.cs.washington.edu/) ·
[TraceLab paper](https://arxiv.org/abs/2606.30560)

The Harvard characterization observes one tool call on most tool-using requests and
session histories that sometimes mutate earlier context. Separate model, tool call,
tool output, user, assistant and checkpoint records follow the observability distinction
between agent invocations, model calls and tool execution. The benchmark's serial within-
session tool order fits most observed calls. It imposes its own repeatable event mix and
omits real think time to measure ingestion capacity.
[Harvard agentic-trace characterization](https://systems.seas.harvard.edu/blog/agentic-traces-freeinference/) ·
[OpenTelemetry GenAI conventions](https://opentelemetry.io/docs/specs/semconv/gen-ai/)

## Agent episode v1

- A session start and user message prime the stream.
- The measured template has four model requests with a repeated session prefix and
  evolving input, four model output fragments, two tool calls and results, a checkpoint
  and a final assistant message.
- Tool results use a size mixture with occasional 12 KiB and 96 KiB additions. The
  body is source-like ASCII with per-event numeric and textual variation.
- Events are deterministic JSON. Stream identity and sequence are explicit. Identical
  seed, schema version, stream count and number of rounds produce identical payloads
  independent of the writer schedule.

Profile v1 is a compact telemetry workload. Full LLM prompt snapshots, concurrent
subagents, two writers per stream, session churn and burst timing based on traces each
need a separately named profile before comparing their results. The timed profiles
below add session churn and trace-based timing. They leave v1's bytes and meaning
unchanged.

## Reproduce the calibration

```sh
bin/agent-bench -corpus -streams 1000 -rounds 14 -seed 20261128 \
  | python3 orchestration/corpus_stats.py
```

The JSONL SHA-256 is
`83076e8f33fd4955b02d0ac15b0c48ae296b7e34f49c4af985e664e1dda0311a`.
The bytes below include JSON framing and exclude the trailing newline.

| Record | Count | p50 bytes | p95 bytes | p99 bytes |
|---|---:|---:|---:|---:|
| Session start | 1,000 | 166 | 169 | 169 |
| User message | 1,000 | 744 | 1,119 | 1,149 |
| Model request | 4,000 | 4,811 | 7,368 | 7,883 |
| Model delta | 4,000 | 665 | 1,084 | 1,123 |
| Tool call | 2,000 | 142 | 146 | 148 |
| Tool result | 2,000 | 2,095 | 15,073 | 101,506 |
| Checkpoint | 1,000 | 2,384 | 4,129 | 4,245 |
| Assistant message | 1,000 | 1,734 | 3,056 | 3,157 |

The fixed episode makes cross-broker payloads straightforward to match, but it phase
aligns streams assigned to the same producer worker. Large tool results are synthetic
outliers and compressed less or more easily depending on the input. Compression is
disabled in the baseline. The 50,000-stream cell writes one episode per stream.
The 100-stream cell writes many episodes per stream and therefore exercises longer
individual histories. A difference between those cells includes both cardinality
and history shape.

## Measured session timing

The timed profiles use the measurements in `reports/Agent event burstiness.md` in
`aperiodic-io/precog` (draft PR #359, scripts under
`research_notes/Agent event burstiness/`). The sources are public datasets with a
timestamp on each event: real Claude Code, pi and Codex session logs, three users'
DataClaw exports, OpenHands SWE-bench runs, Terminal-Bench 2 jobs, WildChat and
tool-calling corpora.

**A session emits one event at a time.** Gaps between consecutive events in one session:

| Dataset (records are log lines unless noted) | Sessions | Events/session p50 | Session min p50 | Gap p10 | p50 | p90 | p99 |
|---|---:|---:|---:|---:|---:|---:|---:|
| Claude Code, real users | 29 | 420 | 60 | 0.008 s | 1.9 s | 13 s | 136 s |
| Claude Code, real, one record per block, call or result | 29 | 341 | 59 | 0.054 s | 2.6 s | 15 s | 154 s |
| pi coding agent, real users | 1,291 | 52 | 9 | 0.007 s | 2.3 s | 15 s | 245 s |
| Codex CLI, real (2 sessions) | 2 | 65 | 3.6 | 0.001 s | 1.8 s | 6.5 s | 33 s |
| Claude Code with GLM-4.7 on Terminal-Bench | 424 | 80 | 3.9 | 0.001 s | 0.56 s | 6.0 s | 55 s |
| OpenHands SWE-bench (4 runs) | 1,198 | ~38–96 | ~5 | 0.012–0.10 s | 0.7–4.8 s | 2–22 s | 4–52 s |

- **Busy rate.** Excluding gaps over 60 s, a working session writes 0.2–0.3 events/s
  (range 0.06–1.1).
- **Small, co-written bursts.** 11–28% of gaps are 10 ms or less in Claude Code, Codex
  and pi logs, which is 2–5 events at p99. The logger wrote them together: a model
  response written as several records, a tool call followed by a millisecond tool's
  result, or bookkeeping lines. Harnesses that log once per step show none.
- **Records per append.** Replaying each session's real timestamps with one append in
  flight per stream gives 1.00–1.10 records per append at 1 ms acknowledgment latency,
  1.00–1.11 at 5 ms and 1.00–1.13 at 20 ms. A 10 ms linger gives 1.04–1.20. A logger
  that splits one message into records with the same timestamp (pi) gives 1.41–1.44,
  or 1.65 with the linger.
- **Parallel tool calls.** Real model output has more than one call in 4–14% of
  tool-calling responses (mean 1.06–1.20 calls). OpenHands and SWE-agent run one
  action per step. Synthetic corpora show 30–42%.
- **Concurrency.** A person runs 1–3 sessions at once, at most 8–10. Benchmark
  harnesses ran 4–49 trials at once. The busiest 10 ms across a user's or a run's
  sessions holds 2–25 events. Human chat arrivals across conversations are Poisson
  (WildChat: index of dispersion 1.01 per second).
- **Streaming.** Model responses run at a median 32–44 output tokens/s, typically
  140–270 tokens in 5–7 s. No public log stores the streamed deltas.

Every timed profile sends agent-episode-v1 records unchanged: record `seq` of stream
`id` has the same bytes as in v1, so bytes per record stay comparable. Each profile
adds a deterministic schedule of send times derived from `(seed, slot)` and
`(seed, stream, seq)` with the same SplitMix output function as the payloads and no
shared random state. Identical seed, profile and flags give identical records and
identical schedules, independent of worker scheduling.

## Agent paced v1

`agent-paced-v1` is an open loop at measured session timing: one record per append,
one writer and strict order per stream.

**Gaps.** Each gap comes from an inverse CDF that is piecewise linear in log(gap)
through the pooled quantiles of the real Claude Code log-line gaps (14,138 gaps) and
an equal-sized sample of the real pi sessions. The table lives in
`internal/workload/schedule.go`.

| Quantile | Gap |
|---|---:|
| p0 (interpolation bound, not measured) | 0.0002 s |
| p10 | 0.007 s |
| p25 | 0.03 s |
| p50 | 2.0 s |
| p75 | 5.0 s |
| p90 | 14 s |
| p95 | 31 s |
| p99 | 183 s |
| p99.9 | ~7,200 s (person away) |
| p100 (interpolation bound, not measured) | 86,400 s |

`-gap-cap` (default 900 s) truncates the distribution. Gaps above the cap are never
drawn, which removes absences longer than 15 minutes, about 0.6% of gaps, so a run of
minutes still covers many episodes. The capped mean gap is 8.6 s. A session therefore
writes 0.117 records/s on average, and 0.24 records/s if only gaps up to 60 s are
counted, matching the measured busy rate. Use `-gap-cap 60s` to model sessions that are
always busy. With the default cap, about 12,000 records/s corresponds to 100,000 active
sessions, so capacity sweeps need 100,000–400,000 sessions for the faster brokers.

Gaps of 10 ms or less (13.7% of drawn gaps) are co-written records. This profile still
sends each of them as a separate append. The first record of a burst goes out alone
and the next waits for its acknowledgment, as in the closed-loop replay above.

**Sessions.** A slot is one continuously active session position. Slot `j` runs
sessions `m = 0, 1, ...` on streams `j + m × sessions`. Each session writes one episode
of N records, then its stream stays dormant and the slot opens the next session on a
fresh stream after one more gap. Active writers stay constant while stored streams
grow, which is the reference case of more stored session streams than active writers.
The report gives only per-dataset medians for N (pi 52, OpenHands ~38–96,
Terminal-Bench 80, real Claude Code 341–420). The distribution below is a modelling
choice with a median of 100, interpolated in log(N):

| Quantile | p0 | p25 | p50 | p75 | p90 | p100 |
|---|---:|---:|---:|---:|---:|---:|
| Records per session | 8 | 40 | 100 | 250 | 500 | 2,000 |

With the gap distribution this gives episodes of 1.6, 14 and 79 minutes at p10, p50 and
p90. In a cell of 1 minute warm-up and 5 minutes measured, 5,000 sessions write to
6,197 streams; longer cells store proportionally more.

**Start.** By default each slot's first record is due after a draw from the
equilibrium (forward-recurrence) distribution of the capped gaps: a length-biased gap,
then a uniform point inside it. Every slot is then in its stationary state from the
first second. Starting every session at once, or uniformly over a short window,
over-represents short gaps for as long as the longest gaps: in a 30-second window after
a uniform 10-second start, the driver measured 0.216 records/s per session, against
0.117 stationary. `-stagger D` restores a uniform start over `[0, D)`. Sessions still
open with their session start and user message, so the first minutes contain more
priming records than steady state does. The warm-up excludes most of them.

## Agent burst v1

`agent-burst-v1` uses the same schedule and hands co-written records to one append.
Records whose consecutive gaps are at most `-burst-window` (default 10 ms) form a
group, which is due at its last record's scheduled time. When the previous append on
the stream finishes after later records were due, those records join the next
append, as a batching client with one append in flight would send them. `-linger`
also merges records due within that interval of a group's first record. A group never
crosses a session and holds at most 64 records.

The default schedule gives 1.16 records per append, 25.5% of records in a group of two
or more and a p99 group of 3 records, against the measured 1.15–1.2, 20–30% and 4–5.
It does not model a logger that splits one message into same-timestamp records (pi's
1.41–1.65). Latency counts from each record's own scheduled time, so the wait of up to
10 ms for the rest of a group counts against the batch.

Adapters with a native multi-record append under the same barrier implement
`bench.BatchPublisher`. The result's `batch_api` reports `native` or `sequential`.

| Broker | Burst append |
|---|---|
| Precog | Native: `Producer.Put` for each record, then one `Sync`, sends one batch in one append request acknowledged after two stable copies. A group above the client's 1 MiB batch limit takes a second request. |
| Redis, Valkey | Native: pipelined `XADD`s and one `WAITAOF 1 1` on the same connection. `WAITAOF` covers every earlier write on the connection, so the barrier holds for each record. |
| PostgreSQL | Native: one multi-row `INSERT` in one autocommit transaction, acknowledged after the quorum WAL flush. |
| s2-lite | Native: one append request carries every record of the group and returns one acknowledgment after the WAL write holding them is durable. |
| Kafka, Redpanda, RobustMQ | Sequential. With `ProducerLinger(0)` franz-go cannot guarantee that one group becomes one produce request without client-wide manual flushing. |
| NATS, Pulsar, RabbitMQ, Artemis, Iggy | Sequential. Iggy's `SendMessages` accepts several messages; its confirmation shape for a group is untested. |

The profile prices an SDK batch API. Expect at most about 5–20% fewer append requests
than `agent-paced-v1` at the same session count. It is not a large effect, and the
per-append CPU saving is bounded by the same ratio.

## Agent deltas v1 (hypothetical)

`agent-deltas-v1` is a design what-if, not measured behaviour: no public log stores
streamed model deltas. Each stream alternates a streamed response and a gap drawn from
the `agent-paced-v1` distribution above 1 s. A response emits records at a rate drawn
uniformly from 10–40 records/s for a duration drawn uniformly from 5–25 s. A session
holds N × 4/14 responses, the share of model responses in a v1 episode. Records keep
v1 bytes, so they are larger than real token deltas would be. Grouping follows
`agent-burst-v1`. This is the shape where batching within a stream, with backlog
coalescing or `-linger`, can pay off.

## Reproduce a schedule

```sh
bin/agent-bench -corpus -profile agent-paced-v1 -sessions 1000 -warmup 1m -duration 5m \
  -seed 20261128 > /tmp/agent-schedule.jsonl
```

Each line gives a record's slot, stream, sequence, scheduled time in milliseconds,
burst group, kind and size, without payload bytes.
