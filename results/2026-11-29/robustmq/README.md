# RobustMQ replay investigation

The original campaign's exact end-offset check rejected ten of twelve cases.
The follow-up at 10,000 streams scanned the full Kafka log and regenerated each
payload by stream and sequence. It read 160,022 records for 160,000 expected
events. Every expected event was present and the first occurrences were in
order. The replay contained 22 duplicates and zero unused offsets.

The driver observed 262 acknowledged appends/s and 749 ms p99 in this case,
with approximately 1.57 broker CPU cores in aggregate and a 685 MiB highest
node memory peak. The run failed verification, and these figures are diagnostic.
[Full raw diagnostic](full-readback-10000.json.gz) · [Checksums](SHA256SUMS)

The broker was RobustMQ 0.4.11 with the official image, ext4 synchronous
inodes, Kafka `acks=all`, minimum ISR 2, and three broker nodes. The driver
validated stable leadership epochs before and after the timed workload.
[RobustMQ profile](../../../docs/brokers.md)

Use benchmark revision `3faf667` for this follow-up. Build the driver and run
the pinned broker profile on ext4.

```sh
mkdir -p bin
go build -trimpath -buildvcs=false -mod=readonly -o bin/agent-bench ./cmd/agent-bench
python3 orchestration/run.py robustmq --streams 10000 --timeout 2400 \
  --out results/local/robustmq-full-readback-10000.json
```
