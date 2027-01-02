# Dependency reuse and live-root ledger: measured results

Completed December 31, 2026. **Correct dependency reuse substantially reduces repeated computation in these fixtures. Incremental root bookkeeping reduces counted liveness visits, but does not demonstrate a consistent total-time advantage over correct dependency memoization.** These are established techniques, not a demonstrated patentable mechanism or agentic/PB-scale result.

## Delivered implementation

`agentic_engine/reuse.py` implements immutable integer-pair segments, range-local scaling, merge DAGs, content/contract-scoped artifacts, exact source-cut validation, unique activation generations, monotone epochs, bounded receipt history, independent reader/recovery pins, collection and preflight handoff admission. Identical retained retries return their original receipt without reactivation; expired committed request IDs are rejected using a high watermark. A rejected request has no committed identity and can be retried after resource release.

The four strategies share identical contracts, cut sequence, logical artifact budget, verification and retention obligations:

- `recompute`: compute all requested nodes.
- `whole-cut`: reuse a complete retained root; otherwise recompute.
- `dependency-trace`: correct per-node memoization plus tracing of protected roots.
- `frontier`: identical memoization eligibility plus incremental incoming-reference bookkeeping.

“Frontier” is the experiment's name for local liveness maintenance, not a distributed/event-time frontier implementation. All metadata/root policy differences are charged to runtime. It is not a reproduced implementation of any cited framework.

The ledger is trusted-local and in memory, in one namespace. It has no durable coordinator, remote authorization, source-file reclamation, network, MCP/LLM planner, arbitrary UDFs or Delta connector. Schema/skill/state-predecessor fields bind identities; they do not implement new parsers, skill synthesis or state migration. Fixed stateless scaling and integer sums are the actual operators. This module is separate from the existing durable streaming/Delta prototype.

## Evidence and chronology

| Record | Contents |
| --- | --- |
| [Frozen plan](reuse-validation-plan.md) | Shared invariants, five workloads, four strategies, seeds and rejection criteria |
| [Closest prior-art note](reuse-prior-art.md) | Five primary papers, exact editions/read depth, adverse overlap and fair comparator requirements |
| [Smoke manifest](../artifacts/empirical/reuse-smoke-01/manifest.json) | Four small preflight trials; excluded from nominal comparisons |
| [Safety evidence](../artifacts/empirical/reuse-safety-01.json) | Three 200-operation randomized traces, independent retention/reference audits and two broken controls |
| [Validation](../artifacts/empirical/validation-03/evidence.json) | 84 passing tests and all four earlier bounded-model commands |
| [Primary manifest](../artifacts/empirical/reuse-primary-01/manifest.json), [summary](../artifacts/empirical/reuse-primary-01/summary.json) | 100 trials, 1,400 cuts; raw `trials.jsonl` and `cuts.jsonl` in the same directory |
| [Repeat manifest](../artifacts/empirical/reuse-replication-01/manifest.json), [summary](../artifacts/empirical/reuse-replication-01/summary.json) | Identical 100-trial repeat after initial analysis; exploratory same-machine repeatability, not independent replication |
| [Post-run audit](../artifacts/empirical/reuse-evidence-audit-01.json) | Source hashes, per-cut equal-work/authority/output checks and cross-run input/output identities |

Initial design/plan work began December 30. Implementation and measurements completed December 31 after interruption. Before the smoke/performance runs, review found that a caller could declare two content versions of one logical segment in the same cut. Coverage now rejects this, even if the caller lists both versions as expected. Regression coverage also checks a failed new-artifact verification leaves authority unchanged. These fixes preceded all nominal measurements; no strategy was tuned between primary and repeat.

Tests/safety checks completed before performance; no test job overlapped either matrix. All source/configuration/plan hashes match the recorded versions. The repeat used the same deterministic randomized policy ordering, which limits independence and does not eliminate shared-workstation/cache effects. The source/configuration/documentation files are preserved in the [phase source archive](../artifacts/empirical/final-source-snapshot-02.zip) with [manifest](../artifacts/empirical/final-source-snapshot-02.json). That archive was made after measurements, not independently timestamped before them. Earlier source archives and raw results remain unchanged.

## Completed work and checks

Each matrix is four strategies × five workloads × five seeds. Every trial completes fourteen cuts. Thus the two matrices contain **200 trials and 2,800 verified cut activations**, with **11,100,160 full-reference input-row executions**. These are repeated logical synthetic inputs, not distinct production events. The audit also checks 3,800 retained reader/recovery receipts across both matrices.

Per cut, all modes agree on source/semantic/plan/activation/output identities and offered/completed logical work. The frontier and dependency-trace modes have exactly equal computed/verified/reused nodes and leaf rows, retained artifacts/nodes/requests/generations, pins and handoff peaks. No mode saves work by dropping cuts or weakening retention.

Maximum observed handoff count is 93 against the common nominal limit of 512. This is **not** a byte/RSS bound. A logical node may have different output size; source fixtures, immutable plan objects, Python allocation and metadata are additional memory. Tight-budget rejection is exercised in correctness tests, not stressed as a nominal performance workload. Source inputs remain available outside the result cache, so this does not demonstrate safe physical source deletion or bounded replay storage.

The safety study applies 600 paired randomized operations to tracing and incremental ledgers, with a fresh reachability/incoming-edge audit on both after every operation: 1,200 audits. Across the traces there are 198 successful paired activation operations, 145 paired rejections, 93 fences, 93 pins and 71 unpins. Rejections preserve snapshots. This is finite randomized testing, not exhaustive state exploration. Negative controls expose a stale result and deliberately deleted pinned artifact; they bypass trusted internals and are diagnostics, not competitive baselines or security tests.

## Timings: every workload and strategy

Five-trial means, milliseconds per fourteen-cut trial. Primary total includes measured preparation, ledger/retention operations, the independent full-source oracle and within-window checks, plus final drain. Repeat total is the same metric. Input generation and between-window evidence hashing/formatting/writing are excluded. These are sums of core measurement windows, not whole-process or streaming service latency.

| Workload | Strategy | Primary ledger ms | Primary total ms | Repeat total ms |
| --- | --- | ---: | ---: | ---: |
| repeated | recompute | 26.49 | 45.28 | 45.42 |
| repeated | whole-cut | 2.39 | 19.56 | 19.36 |
| repeated | dependency-trace | 2.38 | 19.75 | 19.57 |
| repeated | frontier | 2.15 | 19.21 | 19.62 |
| append-correct | recompute | 22.25 | 39.12 | 39.18 |
| append-correct | whole-cut | 22.37 | 38.86 | 38.87 |
| append-correct | dependency-trace | 4.09 | 19.76 | 19.64 |
| append-correct | frontier | 3.88 | 19.66 | 19.64 |
| local-skill | recompute | 27.39 | 47.13 | 45.58 |
| local-skill | whole-cut | 27.38 | 47.17 | 45.86 |
| local-skill | dependency-trace | 5.75 | 24.52 | 24.02 |
| local-skill | frontier | 5.51 | 24.59 | 23.78 |
| global-change | recompute | 26.82 | 47.11 | 46.34 |
| global-change | whole-cut | 26.59 | 46.41 | 45.84 |
| global-change | dependency-trace | 26.92 | 46.84 | 46.37 |
| global-change | frontier | 26.36 | 46.90 | 46.77 |
| retained-roots | recompute | 28.00 | 48.37 | 47.92 |
| retained-roots | whole-cut | 27.93 | 48.97 | 48.62 |
| retained-roots | dependency-trace | 6.05 | 25.82 | 25.61 |
| retained-roots | frontier | 5.60 | 25.21 | 25.29 |

The large reduction versus recompute on stable/sparse changes is explained by known exact dependency memoization. The strong baseline receives that reduction too. On global changes every leaf must recompute, and no general caching speedup appears.

### Isolated work accounting

Counts below are per trial and agree across seeds/runs. Both dependency strategies compute exactly the same rows. “Visits” counts only protected-graph tracing versus reference add/drop operations; it excludes factory hashing, candidate-set/budget construction, receipt cleanup and other dictionary/set work. It is not a physical I/O metric or all metadata work.

| Workload | Recompute leaf rows | Either dependency strategy leaf rows | Trace liveness visits | Frontier liveness visits |
| --- | ---: | ---: | ---: | ---: |
| repeated | 57,344 | 4,096 | 1,457 | 95 |
| append-correct | 48,128 | 5,376 | 1,318 | 223 |
| local-skill | 57,344 | 7,424 | 1,607 | 303 |
| global-change | 57,344 | 57,344 | 2,387 | 875 |
| retained-roots | 57,344 | 7,424 | 2,507 | 303 |

Counted liveness visits fall by approximately **63–93%**. That is a demonstrated narrow bookkeeping effect, not a corresponding throughput/I/O gain. For example, retained-roots total time changes from 25.82 to 25.21 ms in primary and 25.61 to 25.29 ms in repeat; common preparation and full-reference costs remain substantial. Repeated-work total-time direction reverses in the repeat.

### Paired total-time uncertainty

Frontier minus dependency-trace, milliseconds; negative favors frontier. Five seed-paired differences per interval. Exploratory 95% Student-t intervals assume approximately normal differences and are not corrected for multiple comparisons. No equivalence finding is made.

| Workload | Primary mean [interval] | Repeat mean [interval] |
| --- | ---: | ---: |
| repeated | -0.538 [-1.054, -0.023] | +0.055 [-1.442, 1.553] |
| append-correct | -0.097 [-0.655, 0.461] | +0.003 [-0.605, 0.611] |
| local-skill | +0.070 [-0.880, 1.019] | -0.248 [-0.905, 0.409] |
| global-change | +0.063 [-1.215, 1.341] | +0.396 [-1.869, 2.662] |
| retained-roots | -0.611 [-1.564, 0.342] | -0.326 [-0.998, 0.347] |

All repeat intervals cross zero. The lone primary interval excluding zero does not survive this repeat. The evidence therefore does not support a consistent practical total-time advantage over correct memoization. Do not pool selectively favorable runs or claim a novel optimization by comparison only with full recomputation.

## What this establishes—and what it does not

The code supplies a testable local reuse/activation substrate with explicit provenance, authority, root-retention and rejection behavior. It demonstrates that cached values can be reused without reusing old publication authority, within the tested model. Cached artifacts and code are trusted; there is no hostile-memory/file-integrity or model-generated-code correctness guarantee. The per-node verifier uses independently grouped results but shares the transform input builder; the separate full-source oracle is important for detecting transform/dependency errors.

This does **not** fix the earlier engine's full-history startup scan, implement a recovery horizon in real storage, establish selective verification of arbitrary skills, or provide source/bootstrap/CDF semantics for existing Delta tables. Backfill/append/correction are logical fixtures, not concurrent producers, network partitions or object-store operations. Input manifests/plan construction and all verification costs must remain visible in future work.

The [prior-art note](reuse-prior-art.md) already documents closely related dependency, demand, memoization, reclamation and migration techniques. Reference counting versus tracing is established engineering. There is no favorable patentability or novelty finding here.

## Reproduce and next gate

```sh
uv sync --locked --extra validation
uv run --extra validation python -m experiments.reuse_safety --output artifacts/empirical/reuse-safety-new.json
uv run --extra validation python -m experiments.validate --output artifacts/empirical/validation-new
uv run --extra validation python -m experiments.reuse_benchmark --output artifacts/empirical/reuse-new
```

Run the commands sequentially; use fresh output paths. The default benchmark is the frozen 100-trial matrix. Results and failed attempts must remain preserved.

The next useful integration gate is durable activation/replay plus pinned real Delta snapshot/change ingestion, with explicit failure/retention tests. MCP should expose those tested boundaries, not substitute for them. A particular new technical contribution still needs a more precise mechanism and stronger adverse-baseline evidence; adding agents to this cache does not supply one.
