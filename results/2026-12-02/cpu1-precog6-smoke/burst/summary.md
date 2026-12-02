# agent-burst-v1 results

**Smoke run.** Brokers were unpinned, shared the client's CPUs and had a reduced memory budget on a cgroup v1 host; not comparable with runs on the reference host.

Medians over runs. p50, p99 and p99.9 count from each record's scheduled time, so queueing behind a slow append counts; append p99 counts from the call; lag is the driver's own delay between a record's scheduled time and its append call, and lane waits count the times every append lane was busy.

| Broker | Sessions | Runs | Events/s | Events/s per session | Records/append | p50 ms | p99 ms | p99.9 ms | Append p99 ms | Lag p99 ms | Lane waits | CPU cores cluster | Cluster µs/event | Client cores | Max node charged MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| iggy | 10,000 | 3 | 1,175 | 0.117 | 1.00 | 6.47 | 47.58 | 109.84 | 43.12 | 1.36 | 0 | 1.53 | 1304 | 0.28 | 1879 |
| postgres | 10,000 | 3 | 1,175 | 0.117 | 1.16 | 1.90 | 39.98 | 152.57 | 31.92 | 1.21 | 0 | 0.80 | 683 | 0.30 | 1052 |
| precog | 10,000 | 3 | 1,175 | 0.117 | 1.16 | 1.62 | 16.35 | 50.99 | 10.19 | 1.22 | 0 | 0.71 | 607 | 0.31 | 322 |
| precog6 | 10,000 | 3 | 1,175 | 0.117 | 1.16 | 1.71 | 13.21 | 37.36 | 6.54 | 1.22 | 0 | 0.87 | 740 | 0.31 | 227 |
| redpanda | 10,000 | 3 | 1,175 | 0.117 | 1.00 | 2.11 | 12.88 | 34.73 | 7.03 | 1.20 | 0 | 0.81 | 693 | 0.33 | 662 |
| s2lite | 10,000 | 3 | 1,175 | 0.117 | 1.22 | 201.85 | 958.40 | 1,522.53 | 782.24 | 1.36 | 0 | 0.48 | 409 | 0.23 | 1025 |
