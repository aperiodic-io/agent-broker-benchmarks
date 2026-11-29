# Precog main refresh

Precog `d1c5957461ba419697adfc4cc5dd2418e974ea8c` was upstream `main` when
this refresh started and when the run completed. All twelve attempts passed.
At publication upstream `main` had advanced to `abde654`. Its changes were
limited to the CI performance gate and its tests. [Upstream CI change](https://github.com/aperiodic-io/precog/commit/abde654cca0bf5995f0601fe4e5e1b73bf5ec969)
The original campaign's versions and results are preserved. The comparison
table uses these new Precog rows alongside the original external-broker rows.
The campaigns ran sequentially on the same host with the same benchmark binary,
payload seed, cardinalities and resource limits.

[Current comparison](../summary-current-precog.md) · [Precog-only metrics](summary.md) ·
[Raw runs](raw-runs.tar.gz) · [Audit](audit.json)

Check out benchmark revision `28d5497e1bc5d8e326ee98d0b801282ec5d39a78` and
build its driver with Go 1.26.2. Build the pinned Precog revision from its
checkout with the same release command used in the first campaign.

```sh
git switch --detach d1c5957461ba419697adfc4cc5dd2418e974ea8c
cargo +1.97.0 build --release --locked -p precog-mesh --bin precog-node
```

Run from the benchmark repository with `PRECOG_NODE` set to the built binary.

```sh
mkdir -p bin
go build -trimpath -buildvcs=false -mod=readonly -o bin/agent-bench ./cmd/agent-bench
python3 orchestration/matrix.py --out results/local/precog-main-d1c5957 \
  --brokers precog --repetitions 3 -- \
  --precog-binary "$PRECOG_NODE" \
  --precog-revision d1c5957461ba419697adfc4cc5dd2418e974ea8c
python3 orchestration/audit.py results/local/precog-main-d1c5957
```

The comparison is the original campaign summary with its Precog rows replaced
using the four rows from this refresh. Both source summaries are available as JSON.
