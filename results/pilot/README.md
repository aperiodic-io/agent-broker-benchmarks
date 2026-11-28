# Interoperability pilot

Four brokers ran one attempt each at 100, 1,000, 10,000 and 50,000 simultaneous
logical streams. The run used the seeded agent workload, three nodes per broker,
two CPUs and 8 GiB per node. The output covers throughput, payload MiB/s, ACK latency,
CPU and memory. The result files retain the sampled cgroup data and rendered configs.

[Results table](summary.md) · [Machine-readable summary](summary.json) · [Run order and revisions](plan.json)

The 50,000-stream Redpanda run stopped when automatic balancing transferred
partition leadership. Its raw file carries the failure and broker logs. The current
steady-state harness disables automatic leadership transfers and partition moves
for that profile and includes untimed readback checks. These runs informed those
changes. Each cell has one observation.

## Reproduce the pilot

Use benchmark commit `aeb2eb9072a2ea2a53bb7259b0878abf71f45e95`. Build
`precog-node` from `f96ff205e40861819e073a52d857caa48842a544` as described in the
project README. Set `PRECOG_NODE` to the resulting binary's absolute path.

```sh
mkdir -p bin
sh orchestration/fetch-nats.sh
go build -trimpath -mod=readonly -o bin/agent-bench ./cmd/agent-bench
python3 orchestration/matrix.py --out results/local/interop-pilot \
  --brokers precog redpanda iggy nats --repetitions 1 -- \
  --precog-binary "$PRECOG_NODE" \
  --precog-revision f96ff205e40861819e073a52d857caa48842a544
```
