# Session capacity: agent-burst-v1

**Smoke run.** Brokers were unpinned, shared the client's CPUs and had a reduced memory budget on a cgroup v1 host. These cells only show that each broker runs the profile; they are not comparable with the published matrix and the audit rejects them.

Capacity is the largest swept number of concurrent sessions served with a median p99 scheduled-to-ack latency of at most 50 ms, zero failed appends and no client-limited attempt at that or any smaller session count. Latency counts from each record's scheduled time, so queueing behind a slow append counts against the broker.

| Broker | Sessions served | Limit | Events/s at capacity | Cluster CPU µs/event |
| --- | ---: | --- | ---: | ---: |
| iggy | ≥ 10,000 | not reached in the sweep | 1,175 | 1239 |
| precog | ≥ 10,000 | not reached in the sweep | 1,175 | 571 |
| redpanda | ≥ 10,000 | not reached in the sweep | 1,175 | 849 |

Values are medians of valid runs. p50 and p99 count from the scheduled time; append p99 counts from the call; lag is the driver's own delay before the call.

| Broker | Sessions | Valid / attempted | Events/s | Events/s per session | Records/append | p50 ms | p99 ms | Append p99 ms | Lag p99 ms | CPU cores cluster | Cluster µs/event | Client cores | Max node charged MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| iggy | 10,000 | 3 / 3 | 1,175 | 0.117 | 1.00 | 5.29 | 27.20 | 24.58 | 1.46 | 1.46 | 1239 | 0.32 | 1881 |
| precog | 10,000 | 3 / 3 | 1,175 | 0.117 | 1.16 | 1.54 | 11.96 | 4.80 | 1.25 | 0.67 | 571 | 0.38 | 322 |
| redpanda | 10,000 | 3 / 3 | 1,175 | 0.117 | 1.00 | 2.12 | 13.01 | 6.14 | 1.27 | 1.00 | 849 | 0.39 | 771 |
