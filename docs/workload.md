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
need a separately named profile before comparing their results.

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
