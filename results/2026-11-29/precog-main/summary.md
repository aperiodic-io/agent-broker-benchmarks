# Durable ingestion results

Values are medians of valid runs. Node memory columns use the highest node in each run.

This saturated closed loop measures how fast a broker drains a backlog. Events/s per stream is the rate each stream received. A busy real coding-agent session writes 0.2–0.3 events/s, so at 100 streams, where each stream receives tens to hundreds of events/s, the cell is a history-depth and saturation test, not 100 agents. agent-paced-v1 measures session capacity.

| Broker | Streams | Valid / attempted | Events/s median [range] | Events/s per stream | MiB/s | p99 ms | CPU cores cluster | Max node anon MiB | Max node charged MiB | Max node peak MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| precog | 100 | 3 / 3 | 19,730 [18,509–19,959] | 197.30 | 51.20 | 18.79 | 3.27 | 115.86 | 405.87 | 493.23 |
| precog | 1,000 | 3 / 3 | 18,800 [18,565–18,977] | 18.80 | 49.46 | 32.23 | 3.33 | 118.53 | 441.02 | 529.18 |
| precog | 10,000 | 3 / 3 | 14,213 [13,838–14,280] | 1.42 | 37.34 | 54.70 | 2.99 | 168.66 | 576.61 | 722.66 |
| precog | 50,000 | 3 / 3 | 10,422 [10,220–10,439] | 0.21 | 27.60 | 120.13 | 2.72 | 368.90 | 2116.64 | 2793.00 |
