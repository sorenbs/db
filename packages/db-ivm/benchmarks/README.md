# db-ivm benchmarks

The benchmark harness behind the optimization PRs (see the "full optimization
line" PR for the index). Five checksum-validated incremental-view-maintenance
workloads, runnable standalone or in the resource-capped container used for
all published numbers.

## Quick start

```sh
pnpm --filter @tanstack/db-ivm build   # bench.mjs imports ../dist/esm/index.js

node benchmarks/bench.mjs b1           # trading dashboard
node benchmarks/bench.mjs b2           # order analytics (join + churn)
node benchmarks/bench.mjs b3           # 25-min paced telemetry soak
node benchmarks/bench.mjs b4           # ad attribution (fanout join)
node benchmarks/bench.mjs b5           # sensor rollup (max aggregate)
```

Every run prints a `RESULT ...` line and verifies its checksum against the
reference value on stderr (`checksum OK` / `checksum MISMATCH`, exit code 3 on
mismatch). Ground truth comes from `reference.mjs` — a plain, non-incremental
hashmap implementation of the same workloads:

```sh
node benchmarks/reference.mjs b1   # prints REF b1 ... checksum=...
```

Determinism: all workloads generate events from a shared xorshift32 PRNG with
fixed seeds and integer-only arithmetic (money in cents), so any two correct
implementations produce identical checksums. The PRNG self-tests at startup.

## Workloads

| id | shape | what it stresses |
|---|---|---|
| b1 | 2M single-trade transactions, 1k symbols, per-symbol + global aggregates read every update | per-transaction overhead; groupBy hot path |
| b2 | 100k customers ⋈ 1M orders, revenue by region; 200 × 1,000-event churn batches (inserts, status flips, region moves) | join maintenance, retract+insert, fan-out |
| b3 | 25 min wall-clock-paced, 5k readings/s into a 60 s sliding window (insert 5k + retract 5k per tick) | sustained churn, leaks, tail latency |
| b4 | clicks ⋈ campaigns (~100 rows/key fan-out), object rows, two-property group keys | high-fanout replacement churn; shapes that miss the key-cache and prefix fast paths |
| b5 | per-sensor `max`+`count`, string keys, random retractions | the generic (non-incremental) reduce path |

Env overrides: `B1_N`, `B2_ORDERS`, `B2_BATCHES`, `B3_RATE`, `B3_TICKS`
(reference values exist for the defaults and for
`B1_N ∈ {100k, 200k, 500k, 1M}`, `B2 500k/50` and `100k/20`,
`B3 1000/90`). `DBIVM_AGG=groupby|groupby-fused|reduce` selects the b1/b2
pipeline style (`groupby` exercises the aggregate layer, `groupby-fused` uses
the single-pipe `innerJoin → map → groupBy` shape, `reduce` uses hand-rolled
map+reduce); b3 follows `DBIVM_AGG=groupby` similarly; b4/b5 are fixed shapes.

## Reproducing the published numbers

All published numbers come from a container capped at 1 vCPU / 1 GiB with GNU
time, Node 24 (and Bun for the second runtime):

```sh
docker build -f benchmarks/Dockerfile -t db-ivm-bench .   # from packages/db-ivm
docker run --rm --cpus=1 --memory=1g --memory-swap=1g \
  -e DBIVM_AGG=groupby db-ivm-bench b1
```

Methodology that matters if you want trustworthy deltas:

1. **Always compare paired, interleaved runs** (baseline, candidate, baseline,
   candidate, …) and use medians of at least 3 pairs. Absolute numbers drift
   ±10–15% between sessions on the same machine.
2. **Beware the 1-vCPU JIT lottery.** On short (~5–20 s) runs, V8's concurrent
   tier-up makes some cells bimodal per process (e.g. b2 churn flips between
   ~1× and ~1.6× modes); *any* code change reshuffles the odds, which can
   masquerade as a ±5–12% regression. For contested cells, add rounds and
   cross-check with `node --no-concurrent-recompilation`.
3. **Known `main` correctness caveat:** the generic reduce path deduplicates
   retained values by 32-bit structural hash with a per-process random seed.
   At high per-group cardinality (b1/b2 in `groupby` mode on the pre-optimization
   code, b4, and the fused shape run unfused) some runs produce slightly-off,
   run-varying checksums from hash collisions. Timings remain valid; the
   incremental-aggregate path in this branch retains no per-value state and
   always validates exactly.
4. Node runs used `--max-old-space-size=768 --max-semi-space-size=32` under
   the 1 GiB cgroup (see Dockerfile); Bun used `--smol`.
