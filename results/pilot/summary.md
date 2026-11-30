# Durable ingestion results

Values are medians of valid runs. Node memory columns use the highest node in each run.

This saturated closed loop measures how fast a broker drains a backlog. Events/s per stream is the rate each stream received. A busy real coding-agent session writes 0.2–0.3 events/s, so at 100 streams, where each stream receives tens to hundreds of events/s, the cell is a history-depth and saturation test, not 100 agents. agent-paced-v1 measures session capacity.

| Broker | Streams | Valid / attempted | Events/s median [range] | Events/s per stream | MiB/s | p99 ms | CPU cores cluster | Max node anon MiB | Max node charged MiB | Max node peak MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| iggy | 100 | 1 / 1 | 5,189 [5,189–5,189] | 51.89 | 13.47 | 81.60 | 2.89 | 653.74 | 1215.44 | 1522.50 |
| iggy | 1,000 | 1 / 1 | 5,774 [5,774–5,774] | 5.77 | 15.19 | 106.56 | 3.12 | 737.42 | 1373.34 | 1717.84 |
| iggy | 10,000 | 1 / 1 | 6,033 [6,033–6,033] | 0.60 | 15.85 | 102.03 | 3.24 | 948.65 | 1767.08 | 2303.79 |
| iggy | 50,000 | 1 / 1 | 6,774 [6,774–6,774] | 0.14 | 17.94 | 43.63 | 3.34 | 1953.52 | 3636.97 | 3953.84 |
| nats | 100 | 1 / 1 | 9,011 [9,011–9,011] | 90.11 | 23.38 | 24.84 | 1.59 | 49.21 | 258.01 | 332.84 |
| nats | 1,000 | 1 / 1 | 10,611 [10,611–10,611] | 10.61 | 27.92 | 27.73 | 1.73 | 55.85 | 292.46 | 379.60 |
| nats | 10,000 | 1 / 1 | 10,434 [10,434–10,434] | 1.04 | 27.41 | 31.22 | 1.77 | 76.17 | 380.57 | 481.50 |
| nats | 50,000 | 1 / 1 | 10,644 [10,644–10,644] | 0.21 | 28.19 | 32.82 | 1.62 | 177.53 | 1680.46 | 2188.59 |
| precog | 100 | 1 / 1 | 19,850 [19,850–19,850] | 198.50 | 51.51 | 18.48 | 3.31 | 118.17 | 409.21 | 490.67 |
| precog | 1,000 | 1 / 1 | 18,169 [18,169–18,169] | 18.17 | 47.81 | 33.00 | 3.29 | 118.82 | 448.62 | 530.74 |
| precog | 10,000 | 1 / 1 | 13,907 [13,907–13,907] | 1.39 | 36.54 | 70.77 | 2.95 | 196.30 | 605.52 | 738.28 |
| precog | 50,000 | 1 / 1 | 10,352 [10,352–10,352] | 0.21 | 27.42 | 124.99 | 2.73 | 376.74 | 2161.88 | 2721.56 |
| redpanda | 100 | 1 / 1 | 11,924 [11,924–11,924] | 119.24 | 30.94 | 14.61 | 2.61 | 702.50 | 708.27 | 790.82 |
| redpanda | 1,000 | 1 / 1 | 13,394 [13,394–13,394] | 13.39 | 35.24 | 16.79 | 2.65 | 757.12 | 762.50 | 830.52 |
| redpanda | 10,000 | 1 / 1 | 14,603 [14,603–14,603] | 1.46 | 38.37 | 17.40 | 2.68 | 795.65 | 801.01 | 919.49 |
| redpanda | 50,000 | 0 / 1 | — | — | — | — | — | — | — | — |
