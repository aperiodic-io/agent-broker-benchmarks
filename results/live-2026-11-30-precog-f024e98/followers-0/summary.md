# Durable ingestion results

Values are medians of valid runs. Node memory columns use the highest node in each run.

This saturated closed loop measures how fast a broker drains a backlog. Events/s per stream is the rate each stream received. A busy real coding-agent session writes 0.2–0.3 events/s, so at 100 streams, where each stream receives tens to hundreds of events/s, the cell is a history-depth and saturation test, not 100 agents. agent-paced-v1 measures session capacity.

| Broker | Streams | Valid / attempted | Events/s median [range] | Events/s per stream | MiB/s | p99 ms | CPU cores cluster | Max node anon MiB | Max node charged MiB | Max node peak MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| precog | 100 | 3 / 3 | 18,858 [18,481–19,003] | 188.58 | 48.94 | 13.52 | 3.42 | 109.97 | 395.85 | 492.12 |
| precog | 1,000 | 3 / 3 | 17,215 [16,679–17,579] | 17.21 | 45.29 | 26.64 | 3.49 | 116.22 | 443.82 | 526.91 |
| precog | 10,000 | 3 / 3 | 15,064 [14,906–15,278] | 1.51 | 39.57 | 33.13 | 3.37 | 167.35 | 577.47 | 714.11 |
| precog | 50,000 | 3 / 3 | 12,025 [12,016–12,032] | 0.24 | 31.85 | 48.94 | 3.18 | 434.03 | 2208.35 | 2823.38 |
