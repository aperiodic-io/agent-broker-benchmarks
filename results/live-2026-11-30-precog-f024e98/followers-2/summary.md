# Durable ingestion results

Values are medians of valid runs. Node memory columns use the highest node in each run.

This saturated closed loop measures how fast a broker drains a backlog. Events/s per stream is the rate each stream received. A busy real coding-agent session writes 0.2–0.3 events/s, so at 100 streams, where each stream receives tens to hundreds of events/s, the cell is a history-depth and saturation test, not 100 agents. agent-paced-v1 measures session capacity.

| Broker | Streams | Valid / attempted | Events/s median [range] | Events/s per stream | MiB/s | p99 ms | CPU cores cluster | Max node anon MiB | Max node charged MiB | Max node peak MiB | Live deliveries/s | Worst subscriber p99 ms | Drain s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| precog | 100 | 3 / 3 | 12,856 [12,577–13,099] | 128.56 | 33.36 | 21.00 | 3.33 | 112.83 | 429.96 | 515.20 | 25712.92 | 40.52 | 0.00 |
| precog | 1,000 | 3 / 3 | 11,676 [11,135–11,790] | 11.68 | 30.72 | 39.02 | 3.34 | 116.86 | 453.28 | 525.39 | 23351.34 | 47.46 | 0.00 |
| precog | 10,000 | 3 / 3 | 10,608 [10,054–10,660] | 1.06 | 27.87 | 50.46 | 3.29 | 189.21 | 596.80 | 736.72 | 21215.07 | 59.74 | 0.00 |
| precog | 50,000 | 3 / 3 | 8,177 [8,130–8,232] | 0.16 | 21.66 | 65.28 | 3.19 | 528.31 | 2289.61 | 2865.28 | 16354.76 | 78.98 | 0.00 |
