# Session capacity: agent-paced-v1

**Smoke run.** Brokers were unpinned, shared the client's CPUs and had a reduced memory budget on a cgroup v1 host. These cells only show that each broker runs the profile; they are not comparable with the published matrix and the audit rejects them.

Capacity is the largest swept number of concurrent sessions served with a median p99 scheduled-to-ack latency of at most 50 ms, zero failed appends and no client-limited attempt at that or any smaller session count. Latency counts from each record's scheduled time, so queueing behind a slow append counts against the broker.

| Broker | Sessions served | Limit | Events/s at capacity | Cluster CPU µs/event |
| --- | ---: | --- | ---: | ---: |
| precog | 25,000 | client-limited at 50,000 | 2,938 | 428 |

Values are medians of valid runs. p50 and p99 count from the scheduled time; append p99 counts from the call; lag is the driver's own delay before the call.

| Broker | Sessions | Valid / attempted | Events/s | Events/s per session | Records/append | p50 ms | p99 ms | Append p99 ms | Lag p99 ms | CPU cores cluster | Cluster µs/event | Client cores | Max node charged MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| precog | 2,000 | 3 / 3 | 227 | 0.114 | 1.00 | 1.80 | 5.69 | 4.28 | 1.27 | 0.22 | 955 | 0.12 | 203 |
| precog | 10,000 | 3 / 3 | 1,175 | 0.117 | 1.00 | 1.52 | 12.03 | 9.67 | 1.27 | 0.76 | 649 | 0.40 | 533 |
| precog | 25,000 | 3 / 3 | 2,938 | 0.118 | 1.00 | 1.70 | 27.07 | 21.56 | 2.12 | 1.26 | 428 | 0.67 | 1078 |
| precog | 50,000 | 1 / 3 | 5,869 | 0.117 | 1.00 | 2.51 | 36.57 | 30.08 | 4.54 | 1.50 | 256 | 0.93 | 1950 |
