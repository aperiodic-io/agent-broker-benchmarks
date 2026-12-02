# Session capacity: agent-deltas-v1

**Smoke run.** Brokers were unpinned, shared the client's CPUs and had a reduced memory budget on a cgroup v1 host. These cells only show that each broker runs the profile; they are not comparable with the published matrix and the audit rejects them.

Capacity is the largest swept number of concurrent sessions served with a median p99 scheduled-to-ack latency of at most 50 ms, zero failed appends and no client-limited attempt at that or any smaller session count. Latency counts from each record's scheduled time, so queueing behind a slow append counts against the broker.

| Broker | Sessions served | Limit | Events/s at capacity | Cluster CPU µs/event |
| --- | ---: | --- | ---: | ---: |
| iggy | below the sweep | p99 above 50 ms at 200 | — | — |
| precog | ≥ 200 | not reached in the sweep | 2,163 | 454 |
| redpanda | ≥ 200 | not reached in the sweep | 2,163 | 635 |

Values are medians of valid runs. p50 and p99 count from the scheduled time; append p99 counts from the call; lag is the driver's own delay before the call.

| Broker | Sessions | Valid / attempted | Events/s | Events/s per session | Records/append | p50 ms | p99 ms | Append p99 ms | Lag p99 ms | CPU cores cluster | Cluster µs/event | Client cores | Max node charged MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| iggy | 200 | 3 / 3 | 2,163 | 10.817 | 1.00 | 6.93 | 105.12 | 43.12 | 1.68 | 1.93 | 893 | 0.37 | 3071 |
| precog | 200 | 3 / 3 | 2,163 | 10.817 | 1.00 | 1.30 | 8.04 | 6.50 | 1.27 | 0.98 | 454 | 0.58 | 444 |
| redpanda | 200 | 3 / 3 | 2,163 | 10.817 | 1.00 | 2.05 | 8.34 | 7.45 | 1.43 | 1.37 | 635 | 0.50 | 1030 |
