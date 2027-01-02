# Dependency reuse and live-root maintenance: validation plan

Written before inspecting performance results for this phase. Research date: December 30, 2026 (local); run artifacts use UTC. This is a local, source-hashed plan, not independently witnessed preregistration or evidence of patent priority.

## Question and proposed slice

Can an incrementally maintained live-root ledger reduce metadata maintenance compared with tracing correctly memoized dependency graphs, while preserving exact source coverage, legal activation and retained results? Dependency-scoped memoization, root/demand tracking, reference counting and selective invalidation have substantial prior art. This experiment is not designed to establish their novelty.

The implementation is a trusted, single-process, in-memory DAG of immutable integer-pair segments, range-local scaling and associative keyed sums. Backfill/live changes are represented by a sequence of pinned logical cuts, not by an actual concurrent streaming service or Delta connector. Root receipt reuse never grants a worker new publication authority.

This is a smaller slice than the [frontier-indexed reuse proposal](agentic-engine-design.md): an artifact-count handoff budget, protected roots and dependency reuse. It does not implement a general resource-credit model, durable replay, source-file reclamation, MCP, LLM planning, arbitrary skills/UDFs, event-time windows, or selective verification of arbitrary generated code.

## Shared contracts

- Source ranges bind segment identity, immutable content identity and half-open interval. Each root must cover its independently supplied cut exactly once, with no gaps, overlap, duplicate paths or mixed content versions.
- A node binds only its relevant operator/skill/schema/version/state-predecessor identities and input/child identities. An unrelated global plan-label change must not invalidate a reusable branch.
- Only stateless scaling and merging are implemented. The state-predecessor field is an identity constraint, not an implementation of state migration.
- Newly computed artifacts pass an independent sort/group reference check; accepted immutable cached artifacts remain trusted in this process. Content identities do not replace semantic checks or provide an adversarial security boundary.
- Active authority uses an activation-generation identity, separate from repeatable plan/content identity. Activation checks expected predecessor and current epoch. Retries cannot reactivate an old plan or exploit an A→B→A content cycle.
- Independent reader/recovery pins preserve their transitive dependencies after the active root advances. Retirement and collection must not discard a still-protected artifact.
- Preflight checks the union of current protected dependencies and the candidate closure, including handoff peak, before computation. Rejection leaves authoritative roots, artifacts, pins and credit usage unchanged; rejection/diagnostic counters may advance.
- The limit is a count of live result artifacts, **not bytes, physical I/O, resident memory or full-system storage**. Input fixtures, Python object overhead, manifests and result sizes are not bounded by an artifact count. Metrics must retain that distinction.
- Request history must have an explicit bounded retention rule and reject expired retries; do not obtain bounded cache measurements by hiding unbounded tombstone/history metadata.

## Baselines and candidate

| Strategy | Rebuild decision | Live-root maintenance |
| --- | --- | --- |
| recompute | Recompute every required node | Trace all protected roots |
| whole-cut | Reuse a complete cached root; otherwise recompute its nodes | Trace all protected roots |
| dependency-trace | Correct content-addressed per-node reuse across cuts and localized plan changes | Trace all protected roots |
| frontier | Exactly the same per-node reuse eligibility as dependency-trace | Maintain live dependency references incrementally |

All receive identical plans, node contracts, pin operations, budget, validation rules, retention opportunities and completed work. The candidate must not gain from a weaker dependency baseline, a larger cache, fewer reader pins, skipped checks or fewer admitted cuts. Its compute/reuse decisions should agree with dependency-trace. Full/whole-cut strategies are sensitivity baselines; beating them alone is not the research success criterion.

“Frontier” here names this project's incremental live-root bookkeeping variant. It does not imply vector-clock/event-time frontier processing, a novel reference-count algorithm or a distributed protocol. The mapping and limitations belong in the results.

## Frozen nominal matrix

- Four strategies × five workloads × five seeds (101, 202, 303, 404, 505): **100 trials**. Each trial starts with an empty ledger and completes fourteen cuts. Randomize strategy order within each workload/seed block.
- At most sixteen logical segments, each with 256 integer key/value rows and up to 64 keys. Values include negatives and zeros. Identical seed/workload fixtures and source identities are supplied to all strategies.
- Binary merge trees; segment boundaries are stable. Plan construction/hashing/coverage checks are common preparation, timed and reported separately from activation/retention. This is not a claim that producing trustworthy manifests is free or sublinear.
- `max_live_artifacts=512` in the nominal matrix, enough for the prescribed root history. Every mode must complete all cuts without resource rejection. Tight-budget admission is a separate correctness test, not a way to claim lower work by rejecting load.

| Workload | Changes | Retention |
| --- | --- | --- |
| repeated | Same source and operator across all cuts | Small rolling reader/recovery history |
| append-correct | Start at eight segments, append to sixteen, then replace a segment's immutable content version | Small rolling history |
| local-skill | Sixteen segments; change one branch's declared skill/version and multiplier per cut | Small rolling history |
| global-change | Change every branch's multiplier/version per cut | Small rolling history; little/no eligible computation reuse |
| retained-roots | Localized content changes with more overlapping historical roots | Reader/recovery roots retained for up to eight cuts |

Changing a version tag is not testing skill synthesis or arbitrary new executable code. These operators remain fixed and their semantics explicit. “Append” and “correction” describe logical source snapshots, not an implemented CDC reader.

## Timing and work accounting

Record every cut and trial: preparation time, activation/retention/collection time, final independent oracle time, total measured time including that oracle, computed/reused artifacts, worker/verification input rows, graph traversal visits, retained artifact count, protected root count, handoff peak and activation identities. Metric names must describe what is actually counted. A node-visit reduction does not automatically mean fewer input bytes or lower wall time.

Each root output is checked against an independent reference computed directly from the fixture segments and multipliers, not from cached partials. Final-oracle time is outside activation time but included in a separately reported total. All modes pay identical required checks; publish both timings rather than hiding the full reference cost. Workload/input/plan/output hashes must agree per cut across strategies.

These are real local CPU/metadata measurements, not remote object-store, NAND or network I/O measurements. Record actual package/Python/platform/source/configuration identities. No throughput or freshness SLA follows from a finite sequence of locally prepared cuts. No process parallelism is required in this phase: the preceding probe already showed overhead for the small scalar workload, and this experiment isolates reuse/metadata behavior.

Implementation clarification before the smoke/matrix runs: total time sums the measured cut windows plus final retention drain, including the full oracle and within-window checks. Input generation and between-window evidence hashing/formatting/writing are outside those windows and are not called end-to-end service latency. `metadata_node_visits` counts liveness traversal/refcount maintenance only; common plan preparation, candidate-set construction, receipt cleanup and Python dictionary/set work still cost time but are not counted as node visits. The trusted namespace is one local ledger, with no cross-tenant authorization interface.

## Correctness and negative controls

Before performance runs, test exact coverage, shared historical dependencies, changed source/skill/schema/predecessor identity, stale authority, A→B→A activation, identical/conflicting/expired retries, duplicate pin IDs, reader/recovery holds, handoff budget failure and rejection atomicity. Compare the incremental protected set and retained artifacts with a fresh tracing oracle after each operation in deterministic randomized traces.

Include deliberately unsafe controls that reuse a stale branch or discard a pinned predecessor; they must expose a wrong output or missing protected state. They are fault-detection controls, not competitive performance baselines. A passing trusted-local test is not a security or distributed-recovery proof.

## Analysis and rejection

Report every workload and policy, including high-change regressions. Compare frontier-minus-dependency-trace paired differences by seed, with descriptive ranges and exploratory 95% Student-t intervals over five differences. State approximate-normality and uncorrected-multiple-comparison limitations. Do not infer equivalence from a nonsignificant result.

Reject a useful performance contribution if the candidate does not improve end-to-end time or meaningful resource work against correct dependency memoization, if gains disappear after common preparation/reference costs, or if bookkeeping/retention overhead erases them. A metadata-only benefit must be labeled as such. Any incorrect accepted result, dropped pinned dependency or mismatched admitted work invalidates a nominal performance comparison.

Preserve failed hypotheses, implementation defects, revisions, raw cut/trial data and source hashes in new destinations. Run performance trials without overlapping tests or other benchmarks. First run a small smoke case; fixes after smoke must be recorded before the nominal matrix, and no tuning may be disguised as an unchanged plan.

## Beyond this gate

If the slice is correct and useful, test held-out changes and long-lived metadata growth, then durable storage/replay and actual Delta cuts. Only after those contracts are exercised should MCP or model-driven proposals be attached. Existing paper overlap and a local speedup, if any, are not a patentability or PB-capacity finding.
