# Deterministic agent-coordination probe: results

Local research date: December 30, 2026, America/Detroit. Artifact timestamps use UTC and fall on December 31. This probe tests coarse-task contracts and local process overhead. It does **not** execute LLM agents, MCP, streaming ingestion, Delta publication, the proposed dependency-cone reuse algorithm, or distributed recovery.

## What ran

- Custom implementation: `agentic_engine/coordination.py`; experiment: `experiments/agentic_probe.py`; regression suite: `tests/test_agentic_coordination.py`. No new dependency or processing framework.
- Five seeds, each producing 65,536 immutable integer key/value rows. Sixteen 4,096-row tasks per trial. Same input, task manifest and required validation across sequential and one/two/four spawned-process modes; mode order randomized within each seed.
- **20 trials / 1,310,720 row executions**, repeating five logical datasets across four modes. All outputs passed independent per-range recomputation and merge checks. Per-seed snapshot, plan, skill and output identities match across modes. The recorded worker PIDs confirm actual one/two/four data-worker processes, not just configured counts.
- Timing includes context/input/output hashes, manifest creation, reference construction, dispatch, process startup/serialization/shutdown, result validation and release. Input generation and evidence-file writing are excluded. Summed worker times are CPU work across workers, not end-to-end elapsed time.

The reference uses sorting/grouping, separately from the workers' dictionary aggregation. Every input range is fully recomputed. The final merge is compared with independently computed partial results; this is not an additional full global scan. Neither an LLM evaluator nor a content digest supplies the correctness decision.

## Evidence

Final run: [manifest](../artifacts/empirical/agentic-probe-02/manifest.json), [raw trials](../artifacts/empirical/agentic-probe-02/trials.jsonl), [summary](../artifacts/empirical/agentic-probe-02/summary.json), [fault cases](../artifacts/empirical/agentic-probe-02/fault-cases.json).

Earlier [probe-01 manifest](../artifacts/empirical/agentic-probe-01/manifest.json) and its results are preserved as **pre-fix exploratory evidence**, not pooled with the final measurements. Independent review after the initial run found that ordinary Python equality allowed boolean/float output or task fields to compare equal to the required integers. Strict type checks and two regression methods were added before probe-02. Output-path handling was also tightened to refuse any existing destination. The initial integer-input performance checks did not expose that acceptance defect; successful nominal runs were not sufficient correctness evidence.

The final [validation record](../artifacts/empirical/validation-02/evidence.json) captures **49 passing tests**: the earlier 30 plus 19 coordination tests. All four bounded-model commands also pass, including the three expected counterexample controls. Validation source selection was extended to hash the new `agentic_engine` files; this does not change the earlier scheduling policies or retroactively alter their archived manifests. Independent review confirmed final probe source hashes and recomputed the displayed summaries.

The [final source/configuration/documentation archive](../artifacts/empirical/final-source-snapshot-01.zip) and [its manifest](../artifacts/empirical/final-source-snapshot-01.json) preserve the end-of-session files as well as their hashes. This archive was created after the runs and review; it is not an independently timestamped priority record or an archive of every earlier revision. Raw run evidence remains in the linked directories, outside the source archive.

## End-to-end results

Five trials per mode; milliseconds. These are descriptive medians/ranges, not confidence intervals or an isolated component attribution.

| Mode | Median elapsed | Min–max elapsed | Median measured validation |
| --- | ---: | ---: | ---: |
| sequential | 129.43 | 119.84–134.33 | 54.44 |
| one process | 171.00 | 165.89–173.19 | 54.88 |
| two processes | 167.77 | 167.01–179.69 | 59.56 |
| four processes | 177.83 | 175.41–193.09 | 59.05 |

**No speedup was demonstrated.** For this small, cheap integer workload, extra processes cost more end to end. Startup, serialization, hashing and full validation are included, but these measurements do not isolate their individual causal contributions. A long-lived worker pool, heavier transforms or larger inputs may behave differently; none was tested here. It would be incorrect to extrapolate these timings either to PB capacity or to a general finding that parallel processing cannot help.

## Rejection and negative controls

All nine explicit fault cases were rejected: stale ownership epoch, changed snapshot identity, wrong aggregate with recomputed digest, non-integer aggregate, non-integer epoch, missing range, overlapping ranges, conflicting retry, and wrong output despite poisoned advisory memory. Exact retries were no-ops. Cross-tenant lookup returned no stored note for the other context. With the gate intentionally removed, the broken control exposed an incorrect aggregate.

The 19 regression methods also cover out-of-order completion, accepted-task reassignment, every context field, unknown tasks, missing manifests, input/output digests, row count, and bool/float range fields. These are finite tests, not exhaustive protocol exploration or an adversarial security proof.

The poisoned-memory check is deliberately modest: a note saying to ignore checks is present/retrievable, but advisory notes have no path to change the deterministic gate. There is no model interpreting that note, no actual prompt-injection campaign and no authorization service. `VerifiedRun` is an ordinary forgeable Python value, not an unforgeable credential. All code and the in-process authority are trusted in this experiment.

## Implemented versus proposed

| Capability | Status |
| --- | --- |
| Immutable snapshot/range contracts, plan/skill identity, local ownership epochs | Implemented and exercised |
| Full reference gate, exact coverage, idempotent identical result retries | Implemented and exercised |
| Actual parallel local data workers | Implemented; slower than sequential in these runs |
| Exact-context advisory notes | Implemented in memory; no persistence, learning or demonstrated reuse benefit |
| Durable coordinator, remote agents, network partitions, process-crash recovery | Not implemented in this probe |
| MCP server/client or official Skills/Tasks integration | Research only |
| LLM planning, skill synthesis, model/tool budget or retrieval-quality experiments | Not executed |
| Frontier-indexed dependency reuse, activation credits, selective validation/GC | Proposed research mechanism, not implemented |
| Streaming/Delta behavior | Separate [custom-engine evidence](empirical-results.md); not combined with these worker runs |

The local memory context binds tenant, snapshot identity/content, plan and skill. This is not the full semantic/environment compatibility model proposed in the design. Its safety checks must not be sold as cross-hardware performance learning. Likewise, a hash of the demonstrated operator source is not a complete production binary/dependency attestation.

## Reproduce and proceed

```sh
uv sync --locked --extra validation
uv run --extra validation python -m experiments.agentic_probe --out artifacts/empirical/agentic-probe-new
uv run --extra validation python -m experiments.validate --output artifacts/empirical/validation-new
```

Use new destinations and run performance measurements without overlapping tests or other benchmarks. The final probe ran after its regression work; the full validation run followed the performance run rather than overlapping it. Raw measurements and hashes are retained; no independent laboratory reproduction is claimed.

Next, freeze a workload that actually exercises repeated backfill/plan changes and compare correct deterministic reuse with equally budgeted agent/memory variants on held-out changes. Measure validation/replay/retention costs and false acceptances, not just task labels or aggregate compute time. The [design](agentic-engine-design.md) specifies rejection criteria. These results support a bounded contract-checking implementation and a useful negative performance finding—not novelty, patentability, production correctness or PB throughput.
