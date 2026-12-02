# agent-deltas-v1 results

**Smoke run.** Brokers were unpinned, shared the client's CPUs and had a reduced memory budget on a cgroup v1 host; not comparable with runs on the reference host.

Medians over runs. p50, p99 and p99.9 count from each record's scheduled time, so queueing behind a slow append counts; append p99 counts from the call; lag is the driver's own delay between a record's scheduled time and its append call, and lane waits count the times every append lane was busy.

| Broker | Sessions | Runs | Events/s | Events/s per session | Records/append | p50 ms | p99 ms | p99.9 ms | Append p99 ms | Lag p99 ms | Lane waits | CPU cores cluster | Cluster µs/event | Client cores | Max node charged MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| iggy | 200 | 3 | 2,163 | 10.817 | 1.00 | 11.04 | 288.36 | 454.03 | 108.27 | 1.54 | 0 | 2.02 | 935 | 0.32 | 3068 |
| postgres | 200 | 3 | 2,163 | 10.817 | 1.02 | 1.75 | 157.81 | 315.62 | 45.48 | 1.21 | 0 | 1.25 | 579 | 0.44 | 1383 |
| precog | 200 | 3 | 2,163 | 10.817 | 1.00 | 1.38 | 18.42 | 54.66 | 15.89 | 1.22 | 0 | 1.06 | 488 | 0.44 | 444 |
| precog6 | 200 | 3 | 2,163 | 10.817 | 1.00 | 1.63 | 12.55 | 50.20 | 11.11 | 1.23 | 0 | 1.34 | 621 | 0.45 | 369 |
| redpanda | 200 | 3 | 2,163 | 10.817 | 1.00 | 2.11 | 12.09 | 74.19 | 10.72 | 1.19 | 0 | 1.16 | 538 | 0.42 | 922 |
| s2lite | 200 | 3 | 2,163 | 10.817 | 4.06 | 269.48 | 1,606.42 | 2,189.43 | 631.24 | 1.20 | 0 | 0.42 | 192 | 0.10 | 1265 |
