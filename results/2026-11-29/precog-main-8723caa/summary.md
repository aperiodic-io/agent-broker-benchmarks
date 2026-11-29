# Durable ingestion results

Values are medians of valid runs. Node memory columns use the highest node in each run.

| Broker | Streams | Valid / attempted | Events/s median [range] | MiB/s | p99 ms | CPU cores cluster | Max node anon MiB | Max node charged MiB | Max node peak MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| precog | 100 | 3 / 3 | 19,011 [18,542–19,223] | 49.34 | 13.68 | 3.38 | 109.38 | 395.59 | 488.47 |
| precog | 1,000 | 3 / 3 | 16,787 [16,365–16,960] | 44.17 | 30.31 | 3.42 | 114.69 | 451.15 | 524.29 |
| precog | 10,000 | 3 / 3 | 14,775 [14,398–14,821] | 38.82 | 34.13 | 3.31 | 168.06 | 574.35 | 714.66 |
| precog | 50,000 | 3 / 3 | 12,003 [11,882–12,106] | 31.79 | 51.95 | 3.16 | 446.17 | 2271.04 | 2414.62 |
