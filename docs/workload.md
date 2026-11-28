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
