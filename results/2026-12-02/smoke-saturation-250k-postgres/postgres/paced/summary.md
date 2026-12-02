# Session capacity: agent-paced-v1

**Smoke run.** Brokers were unpinned, shared the client's CPUs and had a reduced memory budget on a cgroup v1 host. These cells only show that each broker runs the profile; they are not comparable with the published matrix and the audit rejects them.

Capacity is the largest swept number of concurrent sessions served with a median p99 scheduled-to-ack latency of at most 50 ms, zero failed appends and no client-limited attempt at that or any smaller session count. Latency counts from each record's scheduled time, so queueing behind a slow append counts against the broker.

| Broker | Sessions served | Limit | Events/s at capacity | Cluster CPU µs/event |
| --- | ---: | --- | ---: | ---: |
| postgres | 10,000 | p99 above 50 ms at 25,000 | 1,175 | 766 |

Values are medians of valid runs. p50 and p99 count from the scheduled time; append p99 counts from the call; lag is the driver's own delay before the call.

| Broker | Sessions | Valid / attempted | Events/s | Events/s per session | Records/append | p50 ms | p99 ms | Append p99 ms | Lag p99 ms | CPU cores cluster | Cluster µs/event | Client cores | Max node charged MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| postgres | 2,000 | 3 / 3 | 227 | 0.114 | 1.00 | 2.20 | 5.32 | 4.09 | 1.26 | 0.26 | 1160 | 0.12 | 603 |
| postgres | 10,000 | 3 / 3 | 1,175 | 0.117 | 1.00 | 1.84 | 33.95 | 14.12 | 1.26 | 0.90 | 766 | 0.40 | 1039 |
| postgres | 25,000 | 3 / 3 | 2,938 | 0.118 | 1.00 | 1.93 | 158.86 | 76.81 | 1.50 | 1.43 | 486 | 0.66 | 1753 |
| postgres | 50,000 | 0 / 3 | — | — | — | — | — | — | — | — | — | — | — |
| postgres | 100,000 | 0 / 3 | — | — | — | — | — | — | — | — | — | — | — |
