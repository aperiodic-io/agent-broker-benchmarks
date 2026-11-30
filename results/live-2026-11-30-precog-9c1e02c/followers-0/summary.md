# Durable ingestion results

Values are medians of valid runs. Node memory columns use the highest node in each run.

| Broker | Streams | Valid / attempted | Events/s median [range] | MiB/s | p99 ms | CPU cores cluster | Max node anon MiB | Max node charged MiB | Max node peak MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| precog | 100 | 3 / 3 | 14,486 [14,119–19,946] | 37.59 | 17.15 | 2.78 | 109.31 | 399.62 | 499.98 |
| precog | 1,000 | 3 / 3 | 16,588 [13,081–18,806] | 43.65 | 23.46 | 3.21 | 113.78 | 449.74 | 523.72 |
| precog | 10,000 | 3 / 3 | 13,569 [11,358–15,220] | 35.65 | 40.04 | 3.21 | 163.73 | 571.86 | 718.11 |
| precog | 50,000 | 3 / 3 | 12,224 [10,706–12,342] | 32.37 | 48.66 | 3.25 | 438.41 | 2263.52 | 2793.88 |
