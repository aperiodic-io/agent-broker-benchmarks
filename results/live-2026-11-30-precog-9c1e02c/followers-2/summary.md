# Durable ingestion results

Values are medians of valid runs. Node memory columns use the highest node in each run.

| Broker | Streams | Valid / attempted | Events/s median [range] | MiB/s | p99 ms | CPU cores cluster | Max node anon MiB | Max node charged MiB | Max node peak MiB | Live deliveries/s | Worst subscriber p99 ms | Drain s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| precog | 100 | 3 / 3 | 13,592 [13,333–13,887] | 35.27 | 16.20 | 3.30 | 112.10 | 414.82 | 515.49 | 27184.78 | 22.71 | 0.00 |
| precog | 1,000 | 3 / 3 | 12,232 [12,194–12,500] | 32.19 | 36.43 | 3.33 | 118.11 | 454.69 | 526.88 | 24464.77 | 55.38 | 0.00 |
| precog | 10,000 | 3 / 3 | 10,472 [10,185–10,648] | 27.51 | 49.07 | 3.29 | 188.23 | 595.91 | 737.38 | 20943.89 | 55.12 | 0.00 |
| precog | 50,000 | 3 / 3 | 8,310 [8,160–8,491] | 22.01 | 66.02 | 3.20 | 522.82 | 2323.45 | 2826.76 | 16620.60 | 82.72 | 0.00 |
