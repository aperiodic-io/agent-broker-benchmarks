# Agent broker benchmarks

A reproducible benchmark for the durable event logs behind agent sessions. The primary
metric is acknowledged events per second for 100, 1,000, 10,000, and 50,000 concurrent
logical streams. Payload MiB/s, acknowledgment latency, CPU use and per-node memory are
recorded alongside it.

**Status:** Benchmark development. Prototype measurements and failed attempts are kept
separately from the publication matrix. A result requires three broker nodes and evidence
that the measured acknowledgment follows stable storage on at least two nodes.

- [Methodology and admission criteria](docs/methodology.md)
- [Workload research and reproducibility](docs/workload.md)
- [Broker qualification](docs/brokers.md)

## Build and run a local check

Linux with Docker, cgroup v2, six broker CPUs plus separate client CPUs, Go 1.26.2,
Python 3.12 and a local filesystem with space for three copies. The runner needs
access to host cgroup counters and Docker. CPU IDs default to 2–7 for brokers and
8–11 for the client. These ranges are configurable.

```sh
mkdir -p bin
go test ./...
python3 -m unittest discover -s orchestration
go build -mod=readonly -o bin/agent-bench ./cmd/agent-bench
python3 orchestration/run.py redis --streams 100 --rounds 14 \
  --out results/local/redis-100-smoke.json
```

Remove `--rounds 14` for the standard fixed-work size. Use a fresh output filename per
repetition. The runner pins container images by digest, verifies the effective CPU,
memory and swap cgroups, and stores the rendered node configuration beside the result.
The driver compiler and modules are selected by `go.mod` and `go.sum`.

Use `--data-root` to select the test filesystem and `--reserve-gib` to preserve a
larger free-space floor. The runner checks disk space while the driver executes and
deletes its containers, anonymous volumes and temporary broker directories on exit.
It writes no broker logs or raw data into published results on a normal run.

## Generate the corpus

```sh
bin/agent-bench -corpus -streams 1000 -rounds 14 -seed 20261128 > /tmp/agent-corpus.jsonl
sha256sum /tmp/agent-corpus.jsonl
```

The corpus command uses the same generator as the benchmark. It includes two priming
events per stream followed by the timed episodes. Content uses synthetic source-like
text with a stable prefix and changing suffix. It contains no captured prompts or tools'
private output.
