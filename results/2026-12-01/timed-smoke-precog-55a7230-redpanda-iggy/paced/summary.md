# Session capacity: agent-paced-v1

**Smoke run.** Brokers were unpinned, shared the client's CPUs and had a reduced memory budget on a cgroup v1 host. These cells only show that each broker runs the profile; they are not comparable with the published matrix and the audit rejects them.

Capacity is the largest swept number of concurrent sessions served with a median p99 scheduled-to-ack latency of at most 50 ms, zero failed appends and no client-limited attempt at that or any smaller session count. Latency counts from each record's scheduled time, so queueing behind a slow append counts against the broker.

| Broker | Sessions served | Limit | Events/s at capacity | Cluster CPU µs/event |
| --- | ---: | --- | ---: | ---: |
| iggy | 10,000 | client-limited at 25,000 | 1,175 | 1181 |
| precog | ≥ 50,000 | not reached in the sweep | 5,869 | 253 |
| redpanda | ≥ 50,000 | not reached in the sweep | 5,869 | 294 |

Values are medians of valid runs. p50 and p99 count from the scheduled time; append p99 counts from the call; lag is the driver's own delay before the call.

| Broker | Sessions | Valid / attempted | Events/s | Events/s per session | Records/append | p50 ms | p99 ms | Append p99 ms | Lag p99 ms | CPU cores cluster | Cluster µs/event | Client cores | Max node charged MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| iggy | 2,000 | 3 / 3 | 227 | 0.114 | 1.00 | 2.79 | 12.55 | 11.44 | 1.22 | 0.38 | 1671 | 0.13 | 531 |
| iggy | 10,000 | 3 / 3 | 1,175 | 0.117 | 1.00 | 4.21 | 24.05 | 19.33 | 1.34 | 1.39 | 1181 | 0.30 | 1885 |
| iggy | 25,000 | 2 / 3 | 2,938 | 0.118 | 1.00 | 9.99 | 283.38 | 181.93 | 2.61 | 2.11 | 718 | 0.42 | 3554 |
| iggy | 50,000 | 0 / 3 | — | — | — | — | — | — | — | — | — | — | — |
| precog | 2,000 | 3 / 3 | 227 | 0.114 | 1.00 | 1.60 | 3.60 | 2.63 | 1.23 | 0.19 | 825 | 0.11 | 173 |
| precog | 10,000 | 3 / 3 | 1,175 | 0.117 | 1.00 | 1.40 | 6.73 | 5.10 | 1.22 | 0.70 | 599 | 0.38 | 330 |
| precog | 25,000 | 3 / 3 | 2,938 | 0.118 | 1.00 | 1.27 | 15.43 | 13.47 | 1.31 | 1.14 | 389 | 0.61 | 581 |
| precog | 50,000 | 3 / 3 | 5,869 | 0.117 | 1.00 | 2.02 | 27.07 | 22.87 | 2.96 | 1.49 | 253 | 0.90 | 1019 |
| redpanda | 2,000 | 3 / 3 | 227 | 0.114 | 1.00 | 1.82 | 4.87 | 3.79 | 1.22 | 0.25 | 1114 | 0.11 | 531 |
| redpanda | 10,000 | 3 / 3 | 1,175 | 0.117 | 1.00 | 1.73 | 6.31 | 4.93 | 1.21 | 0.90 | 770 | 0.36 | 779 |
| redpanda | 25,000 | 3 / 3 | 2,938 | 0.118 | 1.00 | 2.83 | 14.84 | 11.89 | 1.54 | 1.56 | 532 | 0.54 | 1226 |
| redpanda | 50,000 | 3 / 3 | 5,869 | 0.117 | 1.00 | 5.36 | 23.92 | 18.02 | 2.12 | 1.73 | 294 | 0.57 | 1955 |
