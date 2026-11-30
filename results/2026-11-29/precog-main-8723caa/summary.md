# Durable ingestion results

Values are medians of valid runs. Node memory columns use the highest node in each run.

This saturated closed loop measures how fast a broker drains a backlog. Events/s per stream is the rate each stream received. A busy real coding-agent session writes 0.2–0.3 events/s, so at 100 streams, where each stream receives tens to hundreds of events/s, the cell is a history-depth and saturation test, not 100 agents. agent-paced-v1 measures session capacity.

| Broker | Streams | Valid / attempted | Events/s median [range] | Events/s per stream | MiB/s | p99 ms | CPU cores cluster | Max node anon MiB | Max node charged MiB | Max node peak MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| precog | 100 | 3 / 3 | 19,011 [18,542–19,223] | 190.11 | 49.34 | 13.68 | 3.38 | 109.38 | 395.59 | 488.47 |
| precog | 1,000 | 3 / 3 | 16,787 [16,365–16,960] | 16.79 | 44.17 | 30.31 | 3.42 | 114.69 | 451.15 | 524.29 |
| precog | 10,000 | 3 / 3 | 14,775 [14,398–14,821] | 1.48 | 38.82 | 34.13 | 3.31 | 168.06 | 574.35 | 714.66 |
| precog | 50,000 | 3 / 3 | 12,003 [11,882–12,106] | 0.24 | 31.79 | 51.95 | 3.16 | 446.17 | 2271.04 | 2414.62 |
