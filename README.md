# Agent broker benchmarks

A reproducible benchmark for the durable event logs behind agent sessions. The primary
metric is acknowledged events per second for 100, 1,000, 10,000, and 50,000 concurrent
logical streams. Payload MiB/s, acknowledgment latency, CPU use and per-node memory are
recorded alongside it.

The first full campaign covers 132 attempts at four stream counts. A ranked result
requires three broker nodes and evidence
that the measured acknowledgment follows stable storage on at least two nodes.

- [Methodology and admission criteria](docs/methodology.md)
- [Workload research and reproducibility](docs/workload.md)
- [Broker qualification](docs/brokers.md)
- [Design implications for Precog and the MQTT comparison](docs/design-notes.md)
- [Latest Precog retest with two live subscribers and a matched control](results/live-2026-11-30-precog-f024e98/README.md)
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
git -C ../precog-source switch --detach f024e985eccecd7ff447ebd70f5eb460fde8d9c7
(cd ../precog-source && cargo build --release --locked -p precog-cluster --bin precog-node)
python3 orchestration/matrix.py --out results/local/durable --repetitions 3 \
  --brokers precog robustmq nats redpanda iggy kafka redis rabbitmq pulsar artemis valkey -- \
  --precog-binary ../precog-source/target/release/precog-node \
  --precog-revision f024e985eccecd7ff447ebd70f5eb460fde8d9c7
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

## Generate the corpus

```sh
bin/agent-bench -corpus -streams 1000 -rounds 14 -seed 20261128 > /tmp/agent-corpus.jsonl
sha256sum /tmp/agent-corpus.jsonl
```

The corpus command uses the same generator as the benchmark. It includes two priming
events per stream followed by the timed episodes. Content uses synthetic source-like
text with a stable prefix and changing suffix. It contains no captured prompts or tools'
private output.
