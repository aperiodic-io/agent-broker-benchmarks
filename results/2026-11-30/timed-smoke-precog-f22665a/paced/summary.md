# Session capacity: agent-paced-v1

**Smoke run.** Brokers were unpinned, shared the client's CPUs and had a reduced memory budget on a cgroup v1 host. These cells only show that each broker runs the profile; they are not comparable with the published matrix and the audit rejects them.

Capacity is the largest swept number of concurrent sessions served with a median p99 scheduled-to-ack latency of at most 50 ms, zero failed appends and no client-limited attempt at that or any smaller session count. Latency counts from each record's scheduled time, so queueing behind a slow append counts against the broker.

| Broker | Sessions served | Limit | Events/s at capacity | Cluster CPU µs/event |
| --- | ---: | --- | ---: | ---: |
| precog | ≥ 50,000 | not reached in the sweep | 5,869 | 225 |
| redpanda | ≥ 50,000 | not reached in the sweep | 5,869 | 296 |

Values are medians of valid runs. p50 and p99 count from the scheduled time; append p99 counts from the call; lag is the driver's own delay before the call.

| Broker | Sessions | Valid / attempted | Events/s | Events/s per session | Records/append | p50 ms | p99 ms | Append p99 ms | Lag p99 ms | CPU cores cluster | Cluster µs/event | Client cores | Max node charged MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| precog | 2,000 | 3 / 3 | 227 | 0.114 | 1.00 | 1.56 | 4.31 | 3.22 | 1.22 | 0.17 | 751 | 0.09 | 129 |
| precog | 10,000 | 3 / 3 | 1,175 | 0.117 | 1.00 | 1.31 | 5.42 | 4.24 | 1.19 | 0.62 | 531 | 0.32 | 427 |
| precog | 25,000 | 3 / 3 | 2,938 | 0.118 | 1.00 | 1.47 | 9.67 | 7.85 | 1.37 | 1.10 | 375 | 0.57 | 958 |
| precog | 50,000 | 3 / 3 | 5,869 | 0.117 | 1.00 | 2.04 | 32.96 | 25.36 | 3.01 | 1.32 | 225 | 0.79 | 1846 |
| redpanda | 2,000 | 3 / 3 | 227 | 0.114 | 1.00 | 1.67 | 4.01 | 2.94 | 1.18 | 0.23 | 1019 | 0.10 | 557 |
| redpanda | 10,000 | 3 / 3 | 1,175 | 0.117 | 1.00 | 1.51 | 6.01 | 4.83 | 1.19 | 0.86 | 734 | 0.34 | 805 |
| redpanda | 25,000 | 3 / 3 | 2,938 | 0.118 | 1.00 | 1.95 | 11.24 | 8.95 | 1.37 | 1.49 | 508 | 0.53 | 1271 |
| redpanda | 50,000 | 3 / 3 | 5,869 | 0.117 | 1.00 | 4.54 | 24.18 | 16.15 | 1.96 | 1.74 | 296 | 0.56 | 2031 |
