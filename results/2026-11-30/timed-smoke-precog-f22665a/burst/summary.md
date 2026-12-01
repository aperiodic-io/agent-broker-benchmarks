# Session capacity: agent-burst-v1

**Smoke run.** Brokers were unpinned, shared the client's CPUs and had a reduced memory budget on a cgroup v1 host. These cells only show that each broker runs the profile; they are not comparable with the published matrix and the audit rejects them.

Capacity is the largest swept number of concurrent sessions served with a median p99 scheduled-to-ack latency of at most 50 ms, zero failed appends and no client-limited attempt at that or any smaller session count. Latency counts from each record's scheduled time, so queueing behind a slow append counts against the broker.

| Broker | Sessions served | Limit | Events/s at capacity | Cluster CPU µs/event |
| --- | ---: | --- | ---: | ---: |
| precog | ≥ 10,000 | not reached in the sweep | 1,175 | 483 |
| redpanda | ≥ 10,000 | not reached in the sweep | 1,175 | 745 |

Values are medians of valid runs. p50 and p99 count from the scheduled time; append p99 counts from the call; lag is the driver's own delay before the call.

| Broker | Sessions | Valid / attempted | Events/s | Events/s per session | Records/append | p50 ms | p99 ms | Append p99 ms | Lag p99 ms | CPU cores cluster | Cluster µs/event | Client cores | Max node charged MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| precog | 10,000 | 3 / 3 | 1,175 | 0.117 | 1.16 | 1.44 | 11.50 | 3.71 | 1.20 | 0.57 | 483 | 0.30 | 427 |
| redpanda | 10,000 | 3 / 3 | 1,175 | 0.117 | 1.00 | 1.73 | 12.22 | 5.19 | 1.20 | 0.88 | 745 | 0.34 | 803 |
