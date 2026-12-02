# Session capacity: agent-paced-v1

**Smoke run.** Brokers were unpinned, shared the client's CPUs and had a reduced memory budget on a cgroup v1 host. These cells only show that each broker runs the profile; they are not comparable with the published matrix and the audit rejects them.

Capacity is the largest swept number of concurrent sessions served with a median p99 scheduled-to-ack latency of at most 50 ms, zero failed appends and no client-limited attempt at that or any smaller session count. Latency counts from each record's scheduled time, so queueing behind a slow append counts against the broker.

| Broker | Sessions served | Limit | Events/s at capacity | Cluster CPU µs/event |
| --- | ---: | --- | ---: | ---: |
| precog | 25,000 | client-limited at 50,000 | 2,938 | 427 |
| redpanda | ≥ 50,000 | not reached in the sweep | 5,869 | 297 |
| s2lite | below the sweep | p99 above 50 ms at 2,000 | — | — |

Values are medians of valid runs. p50 and p99 count from the scheduled time; append p99 counts from the call; lag is the driver's own delay before the call.

| Broker | Sessions | Valid / attempted | Events/s | Events/s per session | Records/append | p50 ms | p99 ms | Append p99 ms | Lag p99 ms | CPU cores cluster | Cluster µs/event | Client cores | Max node charged MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| precog | 2,000 | 3 / 3 | 227 | 0.114 | 1.00 | 1.90 | 4.57 | 3.43 | 1.27 | 0.22 | 959 | 0.13 | 172 |
| precog | 10,000 | 3 / 3 | 1,175 | 0.117 | 1.00 | 1.62 | 7.36 | 5.95 | 1.28 | 0.78 | 665 | 0.43 | 341 |
| precog | 25,000 | 3 / 3 | 2,938 | 0.118 | 1.00 | 1.63 | 18.68 | 15.89 | 2.14 | 1.25 | 427 | 0.71 | 609 |
| precog | 50,000 | 0 / 3 | — | — | — | — | — | — | — | — | — | — | — |
| redpanda | 2,000 | 3 / 3 | 227 | 0.114 | 1.00 | 2.08 | 5.55 | 4.19 | 1.27 | 0.29 | 1266 | 0.12 | 531 |
| redpanda | 10,000 | 3 / 3 | 1,175 | 0.117 | 1.00 | 2.15 | 8.68 | 6.77 | 1.28 | 1.06 | 900 | 0.41 | 770 |
| redpanda | 25,000 | 3 / 3 | 2,938 | 0.118 | 1.00 | 3.51 | 14.19 | 11.37 | 1.70 | 1.60 | 544 | 0.56 | 1223 |
| redpanda | 50,000 | 3 / 3 | 5,869 | 0.117 | 1.00 | 7.45 | 28.51 | 20.12 | 2.48 | 1.75 | 297 | 0.60 | 1943 |
| s2lite | 2,000 | 3 / 3 | 227 | 0.114 | 1.00 | 212.34 | 929.04 | 610.27 | 1.37 | 0.22 | 958 | 0.08 | 329 |
| s2lite | 10,000 | 2 / 3 | 1,175 | 0.117 | 1.00 | 215.48 | 1157.63 | 763.36 | 2.92 | 0.54 | 462 | 0.30 | 1123 |
| s2lite | 25,000 | 0 / 3 | — | — | — | — | — | — | — | — | — | — | — |
| s2lite | 50,000 | 0 / 3 | — | — | — | — | — | — | — | — | — | — | — |
