# Agent-oriented custom streaming and lake engine

Date: December 30, 2026. Status: research architecture, not a completed distributed implementation or a novelty finding. This rethinks the control model while retaining the custom data plane and the [negative empirical results](empirical-results.md). No Kafka, Spark, Flink, Ray, or prebuilt processing runtime is proposed as our execution engine.

## Decision

Build **agents that engineer and supervise processing, not an LLM that processes every record**. A small population of planning, investigation and validation agents manages coarse, bounded jobs. Many deterministic workers execute approved, versioned operators near the data. MCP carries contracts, references and measurements; bulk records, shuffle and checkpoints stay outside model context and MCP messages.

The candidate research question is narrower than “agents + memory + skills”: **can evidence reuse, scoped to source cuts and executable contracts, reduce re-planning and re-validation work during concurrent backfill, streaming and plan changes without allowing stale results to publish?** Its novelty and useful performance effect remain unestablished. GenDB and Data Agents already overlap the broad combination. See the [agent/data/MCP reading record](agentic-data-and-mcp-research.md) and [memory/skills reading record](agentic-memory-and-skills-research.md).

## What an agent does

An agent can interpret a request, select tools, propose a plan, inspect evidence and revise a hypothesis. A worker executes an already accepted task; calling it an agent does not add intelligence or novelty. Reasoning/model calls occur asynchronously outside event-level processing. The engine must continue the last authorized plan during agent/MCP/model outages, subject to deterministic resource and expiry limits.

```text
User intent + approved semantic contract
                  |
         Planning / investigation agents
                  |  MCP: bounded metadata, artifact references
                  v
     Deterministic admission and plan authority
       |          |                  |
       |     Evidence memory     Versioned skill registry
       |     (advisory)          (approved artifacts)
       v
  Shard coordinators --- durable task/ownership records
       |
       +---- custom workers ---- state / shuffle / immutable segments
       |           |
       |       staged outputs + receipts
       v           v
       Progress / coverage / semantic verification gate
                         |
             single-table Delta publication authority
```

The hierarchy is a proposed scaling layout, not something the local prototype already implements. Metadata ownership and publication need crash-safe serialization and fencing. MCP and inter-agent agreement cannot supply those properties.

| Role | Bounded work | Cannot do |
| --- | --- | --- |
| Intent/catalog agent | Resolve schema, units, keys, update semantics and requested freshness | Guess unresolved business semantics and silently deploy them |
| Partition/planning agent | Propose partition maps, approved operators, placement and budgets | Grant itself ownership, memory, credentials or publication rights |
| Skill engineer | Propose a new operator or optimization, tests and rollback plan | Execute newly generated code on live data without review/isolation |
| Experiment agent | Run quota-limited shadow trials and compare all outcomes | Hide failed trials, change the oracle, or overwrite earlier evidence |
| Recovery investigator | Diagnose a failed task and suggest replay/migration | Replace authoritative offsets with a conversational summary |
| Validation agent | Seek semantic counterexamples, stale context and missing evidence | Approve output merely because another agent agrees |
| Data workers | Execute immutable task contracts, emit metrics and staged output | Mutate a contract, adopt new memory instructions, or self-publish |

Agents are optional for routine scheduling. A simpler deterministic controller is both a fallback and a mandatory baseline. More agents are not inherently faster or cheaper.

## Task contracts and publication receipts

Each accepted job binds the following identities in a canonical, immutable record. These are proposed fields, not a claim of an implemented wire schema.

| Contract group | Required information |
| --- | --- |
| Authorization | Tenant, permitted datasets/output, submitter and bounded capability; server resolves credentials separately |
| Input | Immutable table snapshot or segment manifest; source partition/offset intervals; retained-file references; schema and Delta feature contract |
| Semantics | Operator/plan version, input/output schema, keyed ordering rules, integer/float/null semantics, state ABI and initial-state identity |
| Skill | Approved instruction and executable content identities, dependencies and relevant validation evidence |
| Ownership | Partition-map version, owner epoch, attempt identity, expected predecessor/state transition |
| Resources | CPU/memory/I/O credits, maximum input/output, deadline and cancellation boundary |
| Output | Isolated staging namespace, expected coverage, stable logical publication identity and sink contract |

A result receipt identifies the exact task contract, consumed ranges, predecessor/state/output artifacts, observed resource use and validation outcomes. A digest detects content inconsistency; it is **not** proof that an operator is correct, an issuer is trusted or input is complete. Use established integrity/authentication libraries when implementation requires them; do not invent a security scheme.

### Proposed release rule

For one publication cut, the deterministic authority must establish all of these before release:

1. Every receipt belongs to the accepted tenant, plan, skill, source identity and current ownership epoch.
2. Accepted ranges cover the required cut exactly once. Identical retries are reconciled; conflicting receipts are rejected. Overlap, holes and mixed snapshots cannot be concealed by matching row counts.
3. State dependencies form legal transitions from retained predecessors. Inputs and states needed by replay remain available.
4. Operator-specific semantic checks succeed. Full reference recomputation is the initial experiment oracle; it is expensive and is not proposed as a demonstrated scalable verifier.
5. Progress is sufficient for the requested materialization. Source-offset completion is not automatically event-time finality.
6. The publication authority records/reconciles a stable sink transaction. A worker receipt or MCP success response is not a Delta commit.

Stateful tasks cannot be split arbitrarily by input byte range. Associative integer sums permit partial aggregation and merging; ordered CDC requires key ownership and source-order semantics; joins/windows require progress and retained-state dependencies. Non-associative floating-point operations require a defined reduction order or explicit numerical tolerance. No general-purpose SQL/UDF correctness claim follows from the integer-sum probe.

Revocation must fence actual effects, not just mark a lease expired. On ownership transfer, old workers may still run; their staged objects must remain non-authoritative and their attempted commits must fail. Reconcile an ambiguous commit before issuing a later logical transaction. Cancel requests stop new work and reach a safe boundary; they do not undo committed output.

## Memory is not one database

| Memory class | Contents | Reuse and authority |
| --- | --- | --- |
| Operational truth | Durable input positions, leases/epochs, checkpoints, activation decisions, sink commits | Exact state machine; never reconstructed from semantic search |
| Semantic catalog | Reviewed schema/key/unit meaning and lineage | Versioned, tenant-scoped facts; ambiguity requires resolution |
| Procedural skills | Instructions plus approved executable artifacts and pre/postconditions | Explicit compatibility and approval; text cannot grant privileges |
| Episodic evidence | Inputs, actions, runtime versions, raw measurements, failures and output checks | Advisory observations, with immutable evidence references |
| Agent working context | Temporary hypotheses, summaries and pending questions | Disposable; no publication/recovery authority |

Separate **artifact reuse** from **performance-hint reuse**. Reusing computed output requires the exact relevant input cut, operator, state predecessor and compatibility contract. A performance hint may transfer across different data cuts, but only within declared feature/environment bounds and with uncertainty; it cannot substitute for correct output or an admission check. Tenant authorization is checked before similarity ranking or retrieval.

Evidence entries should record origin, schema/operator/skill versions, source cut, state ABI, partition characteristics, hardware/storage class, warm/cold conditions, code/configuration hashes, metric definitions, validation scope and invalidation dependencies. Preserve negative evidence and contradictions. An agent-written summary indexes underlying records; it must not overwrite them. TTL alone does not establish validity.

Schema/skill/plan changes invalidate dependent artifacts. A changed ownership epoch invalidates old write authority even if output contents happen to match. A new dataset snapshot need not invalidate every cost hint, but it does invalidate a claimed exact-output cache hit unless dependencies establish reuse. Start conservatively with explicit matching; dependency-scoped relaxation is research, not an assumed optimization.

### Concrete mechanism to investigate: a frontier-indexed reuse ledger

Implementation update, December 31: a [bounded local ledger and its results](reuse-results.md) now exercise dependency caching, retained roots, generation/epoch checks and a logical artifact-count admission limit. This is only a slice: generalized validation/replay/storage credits, durable activation and physical source reclamation below remain proposed. The measurements find less counted liveness work but no consistent total-time advantage over correct dependency caching.

This is a proposed algorithmic direction, **not an implemented or established novel contribution**. It connects the observed recovery-history bottleneck with agent-driven plan changes rather than adding a chat loop around scheduling:

1. Represent each reusable artifact as a dependency node: immutable input segments/ranges, operator/skill contract, state predecessor and output identity. Keep cost observations as separate advisory nodes so a useful measurement does not pin its original PB input forever.
2. Maintain explicit live roots for active plans, in-flight tasks, recoverable checkpoints and reader-required publications. Compute required source/state coverage from those roots. Multiple partitions/branches require sets of ranges and dependency edges, not one scalar “latest offset.”
3. On a proposed plan change, find the affected dependency cone. Unchanged exact artifacts remain candidates for reuse; changed semantic/state dependencies force re-execution or independent validation. Old receipts never inherit new ownership authority.
4. Reserve replay/validation/storage credits for the affected cone before accepting activation. If retained predecessors or credits are missing, reject/defer the change or request an explicit rebuild; do not silently accept a weaker recovery contract.
5. Gate new publication at a legal cut and reconcile old-plan transactions. Retire old roots only after recovery and readers no longer require them. Evidence summaries can survive after artifact reclamation, but must say that recomputation inputs are no longer retained.

Its target effect is lower re-validation/replay I/O during repeated backfill/repartition/skill changes, with bounded retained history and no stale publication. A test must compare against correct lineage caching, dependency-based invalidation and deterministic plan migration—not an intentionally unsafe global cache. Measure dependency-maintenance cost, unnecessarily invalidated bytes, validation/replay bytes, retained bytes, activation stalls and end-to-end freshness/recovery. The idea fails if bookkeeping/retention costs erase savings, if hidden dependencies allow incorrect reuse, or if simpler mechanisms perform equally well.

Lineage, incremental recomputation, reference-aware reclamation and transactional activation all have substantial prior art. The precise frontier/dependency/credit algorithm and its closest antecedents still need study; giving their combination a name does not establish inventiveness. The current probe tests exact-context contracts only, not this dependency-cone algorithm.

## Skills as executable contracts

An instruction file describes when and how to perform a bounded workflow. Separately version the executable, its schemas/ABI, allowed effects, determinism assumptions, resource envelope, tests and rollback boundary. A Markdown skill is not an enforcement mechanism. The validator and runtime enforce the machine contract even when an agent ignores instructions.

Lifecycle: candidate → isolated validation → approved immutable version → shadow/canary → active → retired/quarantined. Failed versions remain in the evidence history. New code cannot edit its own verifier or promote itself. State-changing upgrades require an explicit conversion or rebuild, not replacing the skill name in place.

The repository includes a small [cut-validation research skill](../skills/validate-data-cut/SKILL.md). It is project material, not a global installation or production authorization. The official MCP Skills extension is Beta in the pinned reading record; choosing a host/SDK and testing support remain separate integration work.

## MCP surface, deliberately outside the hot path

Use a version-pinned MCP adapter around the deterministic service. Proposed application tools include `inspect_cut`, `validate_plan`, `submit_shadow_run`, `get_run`, `query_evidence` and `propose_activation`. Server-side validation resolves artifact references, checks the tenant and enforces budgets. Responses return bounded structured metadata and resource references, never PB payloads.

Resources expose immutable schemas, plan/skill manifests, evidence and run receipts, with source versions in the content. Transport resource URIs alone are insufficient snapshot identities. Long-running task handles require backend durability and reconciliation; transport TTL/cancellation do not define business retention or rollback. Pin base revision and extension commits rather than copying an obsolete lifecycle from an example.

A production mutation tool must require a stable request identity and expected predecessor. On lost responses, query that identity; do not mint a new logical operation. Avoid generic shell, arbitrary Python, arbitrary remote URLs or unrestricted storage tools in production agents. Use scoped credentials, bounded schemas and explicit output locations. Dataset text, tool results, memories and remote skills are untrusted content, not instructions to the authority.

The original policy, coordination and reuse experiments do **not** run an MCP server or an LLM planner. Direct function invocation in those probes is not evidence of MCP conformance, model quality, prompt-injection resistance or inter-machine recovery. A later [local stdio MCP bridge](agentic-fabric.md) now exercises actual protocol calls, persistent scoped observations and checked parallel jobs; autonomous reasoning and distributed recovery remain untested.

The completed [local coordination probe](agentic-probe-results.md) exercises exact task/range/epoch checks and real worker processes. It shows no speedup at the tested size; full reference verification and process overhead remain material. It is separate from the existing durable streaming/Delta engine rather than an integrated distributed implementation.

## Streaming plus Delta backfill

Pin snapshot version `v` and preserve the required files. Plan backfill tasks over that immutable manifest while separately retaining changes strictly after `v`. The controller tracks snapshot coverage and per-partition change positions; it must not replace this vector with an LLM's “backfill complete” statement.

For keyed current-state materialization, combine snapshot state with ordered subsequent changes under an explicit source-order contract. Do not double-count snapshot rows and changes. Keep event-time finalization blocked where incomplete bootstrap could affect results. A current entity snapshot is not historical event-window input. If necessary history expires, explicitly rebuild or fail rather than infer missing updates.

State migration binds old/new partition maps, state predecessor and a transfer cut. A hot key may only be split when the operator algebra permits it. Preserve replay and sink identities through migration. Compaction/VACUUM, deletion vectors, column mapping, CDF and catalog-coordinated tables require separately implemented, tested feature support. The existing narrow writer does not provide arbitrary Delta reads or these features.

One table's atomic publication is not atomic multi-table visibility. An engine manifest can name a consistent version set for cooperating readers, but ordinary independent Delta readers do not automatically honor it.

## PB feasibility: budgets rather than agent counts

First establish whether PB means retained data, daily arrival or both. As an illustrative arithmetic example, **1 decimal PB/day = 11.57 GB/s average input**. Replication, intermediate shuffle, state amplification, output, backfill and maintenance add independent demand. This is a sizing example, not measured capacity.

At that input rate, one task per 256 MiB would mean roughly 43 input tasks/second before fan-out, while one per 1 MiB means roughly 11,038/second. Coarse tasks reduce coordination overhead but can violate latency or cause stragglers. For continuous streams, use long-lived bounded shard assignments with locally processed sub-batches instead of a model/tool call per sub-batch. Evaluate granularity and cancellation/recovery cost rather than fixing it by slogan.

Measure control calls/s, task metadata bytes, scheduling delay, memory retrieval latency, model cost and validation work alongside data GB/s, queue age, storage requests, shuffle, state and sink commit serialization. Bound evidence retention and task metadata too; “long-term memory” cannot mean an unbounded resident history. A hierarchy can reduce centralized traffic, but its partitioning, failure and metadata-recovery costs must be tested.

The [existing recovery diagnostic](empirical-results.md) already shows retained history dominating warm startup. Agent labels do not solve that bottleneck. Implement bounded storage/state/metadata and safe reclamation before extrapolating from local workers.

## Falsifiable research program

**H1 — safe reuse:** context-scoped evidence/artifact reuse lowers repeated planning or validation cost under held-out schema, snapshot, skill and workload changes without increasing incorrect accepted output. Compare against a correct deterministic planner/cache, no-memory planner, and equally budgeted agent variants. A deliberately unsafe global cache is only a negative control, not the main performance baseline.

**H2 — bounded adaptation:** agents propose useful partition/plan changes under backfill plus streaming interference while the deterministic authority preserves source coverage, ordering, state and sink identity. Compare against a tuned deterministic adaptive controller. Include failed proposals, safe-boundary delay and rollout/recovery cost.

**H3 — scalable validation:** an operator-specific verifier can avoid full recomputation without weakening the declared semantics. This requires an explicit argument and adversarial tests. Sampling and LLM judgement cannot establish exact correctness. Reject this hypothesis if verifier savings disappear or undetected errors remain under the stated contract.

Experiments should separate these axes:

- Direct calls versus MCP, same tools and plans, to measure interoperability overhead.
- Sequential versus parallel workers, same logical tasks and checks, to measure execution overhead/scaling.
- Deterministic planner versus one/multiple agents, equal tool/model/token/time budgets and held-out tasks, to measure actual agent benefit.
- Memory disabled, unscoped advisory memory, explicit-context memory and dependency-scoped reuse, with stale/conflicting/poisoned entries.
- Skills disabled/static versus versioned validated reuse; incompatible upgrades and changed executable content.
- Real process/network failures, lost responses, stale owners, cancellation races and Delta commit ambiguity.

Freeze datasets, seeds, budgets, oracle and rejection criteria before performance runs. Report all offered/admitted/completed work, end-to-end costs, debt and failures. The current deterministic coordination probe can test binding/coverage/rejection and local worker overhead only; it cannot validate H1–H3 as a whole or claim a distributed agentic advantage.

## Prior-art and implementation gates

The [original eight-document patent review](prior-art-search.md), the two agentic reading notes and the [additional overlap/search leads](agentic-prior-art-addendum.md) are complementary, not exhaustive. Existing dataflow, lineage, transactions, caching, incremental computation, typed workflows and agentic optimization must be considered before identifying any differentiating mechanism. A new acronym or custom implementation is not a technical distinction.

Next gate: select one workload and one precise reuse/invalidation/activation mechanism; specify its invariants and costs; compare each element with the closest papers/claims; then freeze a fair experiment. Only after surviving that gate should we integrate MCP, model-driven planning and distributed ownership into the custom engine. Patentability, inventorship, filing strategy and freedom to operate require separate professional review; this document makes no favorable finding on them.
