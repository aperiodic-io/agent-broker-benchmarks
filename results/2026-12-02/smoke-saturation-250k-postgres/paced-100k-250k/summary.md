# Session capacity: agent-paced-v1

**Smoke run.** Brokers were unpinned, shared the client's CPUs and had a reduced memory budget on a cgroup v1 host. These cells only show that each broker runs the profile; they are not comparable with the published matrix and the audit rejects them.

Capacity is the largest swept number of concurrent sessions served with a median p99 scheduled-to-ack latency of at most 50 ms, zero failed appends and no client-limited attempt at that or any smaller session count. Latency counts from each record's scheduled time, so queueing behind a slow append counts against the broker.

| Broker | Sessions served | Limit | Events/s at capacity | Cluster CPU µs/event |
| --- | ---: | --- | ---: | ---: |
| precog | below the sweep | client-limited at 100,000 | — | — |
| redpanda | 100,000 | client-limited at 250,000 | 11,685 | 143 |

Values are medians of valid runs. p50 and p99 count from the scheduled time; append p99 counts from the call; lag is the driver's own delay before the call.

| Broker | Sessions | Valid / attempted | Events/s | Events/s per session | Records/append | p50 ms | p99 ms | Append p99 ms | Lag p99 ms | CPU cores cluster | Cluster µs/event | Client cores | Max node charged MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| precog | 100,000 | 0 / 3 | — | — | — | — | — | — | — | — | — | — | — |
| precog | 250,000 | 0 / 3 | — | — | — | — | — | — | — | — | — | — | — |
| redpanda | 100,000 | 3 / 3 | 11,685 | 0.117 | 1.00 | 8.68 | 41.03 | 29.16 | 3.89 | 1.67 | 143 | 0.69 | 3375 |
| redpanda | 250,000 | 0 / 3 | — | — | — | — | — | — | — | — | — | — | — |
