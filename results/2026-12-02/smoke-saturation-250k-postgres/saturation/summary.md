# Durable ingestion results

Values are medians of valid runs. Node memory columns use the highest node in each run.

This saturated closed loop measures how fast a broker drains a backlog. Events/s per stream is the rate each stream received. A busy real coding-agent session writes 0.2–0.3 events/s, so at 100 streams, where each stream receives tens to hundreds of events/s, the cell is a history-depth and saturation test, not 100 agents. agent-paced-v1 measures session capacity.

| Broker | Streams | Valid / attempted | Events/s median [range] | Events/s per stream | MiB/s | p99 ms | CPU cores cluster | Max node anon MiB | Max node charged MiB | Max node peak MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| iggy | 100 | 3 / 3 | 6,171 [6,040–6,581] | 61.71 | 16.01 | 36.25 | 2.25 | 765.52 | 1329.01 | 1673.11 |
| iggy | 1,000 | 3 / 3 | 6,721 [6,286–7,134] | 6.72 | 17.68 | 57.35 | 2.47 | 851.76 | 1495.05 | 1867.32 |
| iggy | 10,000 | 3 / 3 | 6,675 [5,922–6,951] | 0.67 | 17.54 | 61.34 | 2.52 | 1139.08 | 2020.65 | 2508.75 |
| iggy | 50,000 | 3 / 3 | 6,363 [6,047–6,725] | 0.13 | 16.85 | 78.60 | 2.46 | 2092.15 | 4601.31 | 4608.00 |
| precog | 100 | 3 / 3 | 14,793 [14,541–16,029] | 147.93 | 38.39 | 17.81 | 1.31 | 102.50 | 304.79 | 314.38 |
| precog | 1,000 | 3 / 3 | 14,640 [14,597–15,267] | 14.64 | 38.52 | 25.73 | 1.37 | 112.21 | 315.68 | 369.18 |
| precog | 10,000 | 3 / 3 | 16,781 [16,191–17,824] | 1.68 | 44.09 | 25.87 | 1.61 | 140.31 | 380.38 | 421.16 |
| precog | 50,000 | 3 / 3 | 16,418 [15,961–17,375] | 0.33 | 43.48 | 31.34 | 1.64 | 274.47 | 1155.91 | 1446.12 |
| redpanda | 100 | 3 / 3 | 10,554 [10,521–11,118] | 105.54 | 27.39 | 18.63 | 1.61 | 668.20 | 673.49 | 749.46 |
| redpanda | 1,000 | 3 / 3 | 11,452 [10,682–11,825] | 11.45 | 30.13 | 23.69 | 1.59 | 698.43 | 703.58 | 791.98 |
| redpanda | 10,000 | 3 / 3 | 12,627 [11,285–12,703] | 1.26 | 33.17 | 22.82 | 1.61 | 756.03 | 770.73 | 887.22 |
| redpanda | 50,000 | 3 / 3 | 12,507 [12,329–13,105] | 0.25 | 33.12 | 23.64 | 1.65 | 1974.66 | 1982.28 | 2492.93 |
| s2lite | 100 | 3 / 3 | 799 [737–892] | 7.99 | 2.07 | 544.36 | 0.30 | 585.05 | 604.54 | 1163.64 |
| s2lite | 1,000 | 3 / 3 | 971 [971–1,001] | 0.97 | 2.56 | 568.63 | 0.33 | 666.40 | 682.04 | 1160.53 |
| s2lite | 10,000 | 3 / 3 | 1,062 [1,043–1,115] | 0.11 | 2.79 | 507.90 | 0.34 | 1000.99 | 1128.04 | 1256.74 |
| s2lite | 50,000 | 3 / 3 | 273 [263–284] | 0.01 | 0.72 | 990.10 | 1.55 | 2838.36 | 3942.52 | 4608.00 |
