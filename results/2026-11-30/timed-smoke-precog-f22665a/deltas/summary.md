# Session capacity: agent-deltas-v1

**Smoke run.** Brokers were unpinned, shared the client's CPUs and had a reduced memory budget on a cgroup v1 host. These cells only show that each broker runs the profile; they are not comparable with the published matrix and the audit rejects them.

Capacity is the largest swept number of concurrent sessions served with a median p99 scheduled-to-ack latency of at most 50 ms, zero failed appends and no client-limited attempt at that or any smaller session count. Latency counts from each record's scheduled time, so queueing behind a slow append counts against the broker.

| Broker | Sessions served | Limit | Events/s at capacity | Cluster CPU µs/event |
| --- | ---: | --- | ---: | ---: |
| precog | ≥ 200 | not reached in the sweep | 2,163 | 404 |
| redpanda | ≥ 200 | not reached in the sweep | 2,163 | 598 |

Values are medians of valid runs. p50 and p99 count from the scheduled time; append p99 counts from the call; lag is the driver's own delay before the call.

| Broker | Sessions | Valid / attempted | Events/s | Events/s per session | Records/append | p50 ms | p99 ms | Append p99 ms | Lag p99 ms | CPU cores cluster | Cluster µs/event | Client cores | Max node charged MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| precog | 200 | 3 / 3 | 2,163 | 10.817 | 1.00 | 1.27 | 6.47 | 5.29 | 1.21 | 0.87 | 404 | 0.48 | 674 |
| redpanda | 200 | 3 / 3 | 2,163 | 10.817 | 1.00 | 1.61 | 17.76 | 12.48 | 1.40 | 1.29 | 598 | 0.46 | 1071 |
