# Durable ingestion results

Values are medians of valid runs. Node memory columns use the highest node in each run.

This saturated closed loop measures how fast a broker drains a backlog. Events/s per stream is the rate each stream received. A busy real coding-agent session writes 0.2–0.3 events/s, so at 100 streams, where each stream receives tens to hundreds of events/s, the cell is a history-depth and saturation test, not 100 agents. agent-paced-v1 measures session capacity.

| Broker | Streams | Valid / attempted | Events/s median [range] | Events/s per stream | MiB/s | p99 ms | CPU cores cluster | Max node anon MiB | Max node charged MiB | Max node peak MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| postgres | 100 | 3 / 3 | 9,995 [9,642–10,176] | 99.95 | 25.94 | 35.11 | 1.93 | 179.26 | 578.58 | 673.39 |
| postgres | 1,000 | 3 / 3 | 9,632 [9,543–9,969] | 9.63 | 25.34 | 50.65 | 1.98 | 229.13 | 653.26 | 765.29 |
| postgres | 10,000 | 3 / 3 | 10,192 [9,989–10,255] | 1.02 | 26.78 | 62.35 | 1.99 | 227.43 | 759.14 | 891.63 |
| postgres | 50,000 | 3 / 3 | 10,170 [9,991–10,414] | 0.20 | 26.93 | 63.92 | 1.98 | 227.03 | 2295.23 | 2898.75 |
