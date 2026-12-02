# Agent broker benchmarks

A reproducible benchmark for the durable event logs behind agent sessions. It has two
metrics:

- **Saturated throughput** (`agent-episode-v1`): acknowledged events per second for
  100, 1,000, 10,000, and 50,000 concurrent logical streams in a closed loop with no
  think time. This measures how fast a broker drains a backlog. A busy real
  coding-agent session writes 0.2–0.3 events/s. At 100 streams each stream receives
  tens to hundreds of events/s, so that cell is a history-depth and saturation test,
  not 100 agents. The results tables report events/s per stream to show the rate.
- **Sessions at measured timing** (`agent-paced-v1`): latency, throughput and CPU as the
  number of concurrent sessions grows, in an open loop at measured session timing. Every
  run's numbers are reported; there is no pass/fail threshold.
  `agent-burst-v1` prices a multi-record append for co-written records.

Payload MiB/s, acknowledgment latency, CPU use and per-node memory are recorded with
both.

The first full campaign covers 132 attempts at four stream counts. A ranked result
requires three broker nodes and evidence
that the measured acknowledgment follows stable storage on at least two nodes.

- [Methodology and admission criteria](docs/methodology.md)
- [Workload research and reproducibility](docs/workload.md)
- [Broker qualification](docs/brokers.md)
- [Design implications for Precog and the MQTT comparison](docs/design-notes.md)
- [One CPU per node, with a six-node Precog cluster (smoke run)](results/2026-12-02/cpu1-precog6-smoke/README.md)
- [Saturation, 100,000–250,000 sessions and PostgreSQL HA (smoke run, not publishable)](results/2026-12-02/smoke-saturation-250k-postgres/README.md)
- [Precog 55a7230, Redpanda and Iggy at measured agent timing (smoke run, not publishable)](results/2026-12-01/timed-smoke-precog-55a7230-redpanda-iggy/README.md)
- [Precog, Redpanda and s2-lite on Silo at measured agent timing (smoke run, not publishable)](results/2026-12-01/timed-smoke-precog-redpanda-s2lite/README.md)
- [Precog and Redpanda at measured agent timing (smoke run, not publishable)](results/2026-11-30/timed-smoke-precog-f22665a/README.md)
- [Latest Precog retest with two live subscribers and a matched control](results/live-2026-11-30-precog-9c1e02c/README.md)
- [Two-live-subscriber campaign and raw results](results/live-2026-11-29/README.md)
- [November 29 Precog zero-subscriber refresh and broker comparison](results/2026-11-29/precog-main-8723caa/README.md)
- [November 29 campaign, raw measurements and audit](results/2026-11-29/README.md)
- [Interoperability pilot and raw results](results/pilot/README.md)

## Build and run a local check

Linux with Docker, cgroup v2, six broker CPUs plus separate client CPUs, Go 1.26.2,
Python 3.12 and a local filesystem with space for three copies. The runner needs
access to host cgroup counters and Docker. CPU IDs default to 2–7 for brokers and
8–11 for the client. These ranges are configurable.

```sh
mkdir -p bin
go test ./...
python3 -m unittest discover -s orchestration
go build -trimpath -buildvcs=false -mod=readonly -o bin/agent-bench ./cmd/agent-bench
python3 orchestration/run.py redis --streams 100 --rounds 14 \
  --out results/local/redis-100-smoke.json
```

Remove `--rounds 14` for the standard fixed-work size. Use a fresh output filename per
repetition. The runner pins container images by digest, verifies the effective CPU,
memory and swap cgroups, and stores the rendered node configuration beside the result.
The driver compiler and modules are selected by `go.mod` and `go.sum`.

Use `--data-root` to select the test filesystem and `--reserve-gib` to preserve a
larger free-space floor. The default is 8 GiB on both the broker data filesystem and the
Docker data filesystem. The runner checks free space during startup and while the driver
executes. It deletes the current run's containers, anonymous volumes, private bridge
and temporary broker directories on exit.
It writes no broker logs or raw data into published results on a normal run.

## Run repeated cells

```sh
sh orchestration/fetch-nats.sh
git clone https://github.com/aperiodic-io/precog.git ../precog-source
git -C ../precog-source switch --detach 9c1e02c364789d40ee4c5a84656c332afa59eb59
(cd ../precog-source && cargo build --release --locked -p precog-cluster --bin precog-node)
python3 orchestration/matrix.py --out results/local/durable --repetitions 3 \
  --brokers precog robustmq nats redpanda iggy kafka redis rabbitmq pulsar artemis valkey -- \
  --precog-binary ../precog-source/target/release/precog-node \
  --precog-revision 9c1e02c364789d40ee4c5a84656c332afa59eb59
```

Each repetition runs the four cardinalities for every selected broker in a seeded
random order, one cluster at a time. The output directory contains the schedule,
one evidence file per attempt, and Markdown and JSON summaries. Add `--resume`
to the original invocation to continue after an interruption with the same plan.
Run `python3 orchestration/audit.py results/local/durable` to verify case coverage,
payload consistency, cgroup budgets, elapsed time and readback before publication.
Run on a Linux amd64 machine with a local Docker daemon. Iggy requires io_uring support.
The RobustMQ profile requires an ext4 broker data directory.

Add `--followers 2` after the matrix command's `--` to rerun with two
independent live subscribers per logical stream. Use a new output directory.
Both subscribers must receive every event. The results include send-to-delivery
latency and drain time alongside the producer and cgroup measurements.
[Live subscriber layouts and timing](docs/methodology.md#two-live-subscribers)

## Measure sessions at measured timing

```sh
python3 orchestration/run.py redis --profile agent-paced-v1 --sessions 10000 \
  --warmup 30 --duration 60 --out results/local/redis-paced-smoke.json
python3 orchestration/matrix.py --out results/local/paced --repetitions 3 \
  --profile agent-paced-v1 --brokers precog nats redis -- \
  --precog-binary ../precog-source/target/release/precog-node \
  --precog-revision f024e985eccecd7ff447ebd70f5eb460fde8d9c7
python3 orchestration/audit.py results/local/paced
```

Each record keeps its `agent-episode-v1` bytes and gets a deterministic send time from
gap quantiles measured in real coding-agent logs. Sessions start in their stationary
state, write one episode, then move to a fresh stream. Latency counts from the
scheduled time. A cell runs 60 s of warm-up and 300 s of measurement by default, so a
six-cardinality sweep takes about 40 minutes per broker and repetition, plus
provisioning. `--sessions` overrides the matrix sweep (1,000 to 200,000 by default).
`--gap-cap`, `--warmup` and `--duration` follow the `--` on the matrix command. The
summary reports every cell's latency quantiles, scheduling lag and lane waits, events/s,
events/s per session, records per append and CPU per event. `--node-cpus 1` gives each broker node
one CPU instead of two, and broker `precog6` runs a six-node Precog cluster in which each
stream lives on three of the six nodes.
Use `--profile agent-burst-v1` to compare multi-record appends.
[Workload](docs/workload.md#agent-paced-v1) ·
[Methodology](docs/methodology.md#sessions-at-measured-timing)

## Generate the corpus

```sh
bin/agent-bench -corpus -streams 1000 -rounds 14 -seed 20261128 > /tmp/agent-corpus.jsonl
sha256sum /tmp/agent-corpus.jsonl
```

The corpus command uses the same generator as the benchmark. It includes two priming
events per stream followed by the timed episodes. Content uses synthetic source-like
text with a stable prefix and changing suffix. It contains no captured prompts or tools'
private output.
