# Agent-directed data fabric: rethink and runnable bridge

December 31, 2026. The architectural shift is **agents engineering bounded processing contracts**, not chatbots processing individual records. The data plane remains custom. A real local MCP bridge, scoped persistent observations, a version-bound skill and parallel workers are now implemented. Autonomous LLM planning, distributed/PB capacity and a novel patentable mechanism are not established.

## Architecture

```text
Intent / catalog / planning / experiment / recovery agents
           |             |                 |
           +-------- bounded MCP tools -----+
                         |
            Deterministic contract authority
              /          |             \
     versioned skills  evidence memory  request/receipt state
                         |
                 shard coordinators
                         |
       custom workers operating near immutable source segments
                         |
            state / coverage / progress verification
                         |
                 publication authority
```

The upper roles may reason, inspect evidence and propose changes. They cannot create ownership, skip validation or declare a lake commit. The lower workers execute accepted code and recover deterministically; they never wait for an LLM to process the next row. The distributed coordinator/state/Delta edges in this diagram remain design work; the implemented bridge covers one local job authority and worker processes.

| Agent role | Work unit | Skill / evidence | Hard boundary |
| --- | --- | --- | --- |
| Catalog/semantics | Dataset, schema and meaning | Reviewed catalog facts and versioned source references | Unknown semantics must not be guessed into production |
| Planner | Operator DAG and source cut | Approved operator contracts; prior validated runs | Proposal only; no self-issued execution privileges |
| Partition/placement | Coarse shard family | Skew, locality, memory and measured cost | Runtime enforces credits/epochs; no per-record tool call |
| Experiment | Bounded shadow comparison | Frozen workloads, failed attempts and complete costs | Cannot change the oracle or hide rejected candidates |
| Recovery investigator | Failed attempt or migration cut | Durable positions, artifacts and incident evidence | Advisory memory cannot replace authoritative state |
| Validator | Counterexamples and missing evidence | Independent tests and executable checks | Agent confidence/majority vote is not a correctness proof |

These are proposed reasoning roles. The demo is a **scripted host**, not a trained/autonomous population of these agents. Any compatible model-backed host can later use the same tested tool boundary, with explicit model/tool budgets and consent for data access.

## What MCP, memory and skills each do

**MCP:** transport bounded plans, handles, status and evidence references. Bulk rows, shuffle and checkpoints follow the data path, not model context. In the current bridge the server owns configured synthetic datasets and sends rows directly to local worker processes. That pickled local data transfer is not a demonstrated PB-capable network/shuffle design.

**Operational state:** SQLite records local plans, running/completed/failed/interrupted requests and receipts. A file lock enforces one local owner. This is not distributed ownership or a real Delta transaction ledger.

**Evidence memory:** exact-context SQL retrieval of verified observations. Scope includes input/semantic identities, skill/code content, Python/platform and CPU count. Worker/chunk choices are recorded as experimental variables. Memory is advisory; it cannot disable the coordinator. There is no semantic-vector memory, learned retrieval policy or demonstrated model learning in this phase.

**Skills:** the [bounded-shard instruction file](../skills/execute-bounded-shard/SKILL.md), fixed executable operator and declared limits are content-bound. Changing instructions/code invalidates an unexecuted proposal. Reading a skill does not activate new code or grant permissions. This uses ordinary MCP resources/tools, not a claim of official Skills-extension conformance.

## A narrower research target

Investigate **obligation-aware proposals**: an agent must account for the additional validation, replay, retained-state and publication obligations created by its proposed backfill/repartition/skill change before activation. An evidence-memory estimate is valid only within a declared context envelope; invalid or missing evidence forces a conservative plan or shadow experiment. A deterministic authority checks the actual cut, predecessor, epoch and available resources.

The target technical effect would be lower adaptation cost or fewer stalled/unsafe proposals at equal correctness, freshness and recovery obligations—not merely faster model output. Compare it against tuned deterministic planning and correct dependency caching, including memory/skill ablations, changed workloads and all rejected attempts. The earlier reuse experiment found no consistent total-time win; this bridge does not change that result.

This is a research question, not a novelty conclusion. Broad agentic query synthesis already includes specialized agents and reusable experience, and existing dataflow/incremental/transaction work covers many underlying mechanisms. See [GenDB and other agentic overlap](agentic-data-and-mcp-research.md), [reuse prior art](reuse-prior-art.md) and [the patent-search scope](prior-art-search.md). A specific differentiating algorithm and adverse empirical evidence are still required; naming an “agent fabric” does not supply them.

## PB-scale design rules

Scale data workers, state/storage partitions and control metadata independently. Use long-lived shard assignments, bounded local sub-batches, locality-aware placement, backpressure and explicit retained recovery horizons. Agents operate at pipeline/incident/plan-change cadence, not per event. Control outages must leave the last accepted plan running within its pre-authorized limits or stop it deterministically.

PB retained, PB/day arrival and PB/query are different requirements. For illustration, one decimal PB/day is about 11.57 GB/s of input before replication, shuffle, state, output and maintenance. A worker-process count or local test cannot establish this capacity. Distributed experiments must include sustained offered/admitted/completed load, skew, cold/remote state, retention, failure recovery and publication—not multiplication of a tiny local benchmark.

## Implemented and checked now

`agentic_engine/control.py` supplies the bounded service. `agentic_engine/mcp_server.py` exposes six tools: `inspect_catalog`, `describe_skill`, `propose_job`, `query_memory`, `execute_job`, `get_receipt`. Resources expose the catalog, skill and receipt. It wraps the existing independently checked parallel coordinator; it does not integrate the separate reuse ledger or the durable streaming/Delta engine into one production pipeline.

Limits: 1/2/4 workers, at most 65,536 rows and 64 tasks/job; 64 proposals, 32 retained requests and 64 observations/workspace. Control execution is serialized while data workers within a job run in parallel. These limits are counts, not physical memory, CPU-time or service-latency guarantees. No arbitrary path, shell, executable-code or dataset-upload tool is exposed.

Before processing, the request is persisted as running. The checked artifact is written/fsynced before the completed receipt and observation transaction. Completed retries return the original receipt and verify artifact availability/hash. Conflicting retries fail. Restart converts unfinished requests to `interrupted` and refuses automatic rerun. This deliberately exposes uncertainty; there is no general exactly-once claim, distributed lease, hard deadline/cancellation guarantee or orphan-file collector.

The official SDK is pinned as optional protocol infrastructure (`mcp==2.4.1`), not a processing framework. The tested protocol is `2026-07-28`. It is a local stdio server with no network listener or remote-authentication claim. Official asynchronous Tasks, Skills extensions, other hosts and legacy revisions were not tested. [Official SDK](https://github.com/modelcontextprotocol/python-sdk), [pinned protocol](https://modelcontextprotocol.io/specification/2026-07-28).

## Actual integration evidence

- [Bridge manifest](../artifacts/empirical/mcp-bridge-01/manifest.json) and [raw evidence](../artifacts/empirical/mcp-bridge-01/evidence.json): real SDK client launching the server over stdio, tool discovery, strict boolean-argument rejection and receipt resource retrieval.
- **16,384 input rows, sixteen tasks, two started and two observed data-worker PIDs.** Complete output matches an independent full-source reference; artifact integrity is checked.
- Server restart preserves the completed receipt and one scoped observation. Repeated execution requests return the identical original receipt/PIDs without adding another observation. This tests ordinary restart, not an actual crash during processing or a power failure.
- Ten recorded tool calls account for 13,751 logical JSON argument/result bytes, maximum 2,231 for one call. This excludes discovery/resource traffic and framing; it is not a full wire-byte measurement. No raw input rows travel in tool arguments/results.
- [Validation record](../artifacts/empirical/validation-04/evidence.json): **95 tests pass** with the optional agentic extra installed, plus the four earlier bounded-model commands. Tests cover changed inputs/skills, strict values, quotas, ownership exclusion, conflicting/completed/failed/interrupted attempts, memory persistence/isolation and changed artifact detection. The MCP-specific test skips if its optional SDK is absent; the captured run has no skips.

The initial development test exposed that an unparameterized dictionary return did not create structured MCP output. The adapter now explicitly declares structured output and typed mappings; the successful stdio run uses that corrected version. This was an API integration correction, not performance tuning.

No autonomous model calls, model comparison, prompt-injection campaign or PB/speedup benchmark ran. Output verification and real multiprocessing are meaningful evidence of this local boundary, not evidence that agents outperform a deterministic planner. Validation now also records optional package versions, skill-file hashes and dependency manifests. Earlier evidence/source archives remain unchanged. The [phase source archive](../artifacts/empirical/final-source-snapshot-03.zip) and [manifest](../artifacts/empirical/final-source-snapshot-03.json) preserve the initial bridge revision after testing, not as an independent priority attestation.

### Follow-up: actual process-exit checks

The [control recovery report](control-recovery-results.md) adds twelve abrupt exits at four request/artifact/receipt boundaries. Uncommitted receipt transactions leave no verified memory; committed-but-unanswered requests return their original receipt after restart without rerunning workers. All twelve checks passed, and [combined validation](../artifacts/empirical/validation-05/evidence.json) now passes 96 tests plus four bounded-model commands. These are local process exits, not power-loss or distributed-failover tests. Orphan artifacts remain uncommitted and are not automatically adopted or collected.

## Try the bridge

```sh
uv sync --locked --extra validation --extra agentic
uv run --extra validation --extra agentic python -m experiments.mcp_bridge_demo --output artifacts/empirical/mcp-bridge-new
uv run --extra validation --extra agentic python -m experiments.validate --output artifacts/empirical/validation-new
```

Use fresh evidence paths. For a compatible MCP host, the local server command is:

```sh
uv run --extra agentic python -m agentic_engine.mcp_server --workspace artifacts/local-agent-state
```

The server waits for protocol input on stdin; it is not an interactive terminal UI. No desktop host was silently registered. Workspaces retain synthetic local artifacts/SQLite state and should not be shared between owners.

### Follow-up: pinned Delta source

The [Delta source report](delta-source-results.md) adds a custom narrow append-only source and explicit version/cursor API. Operator-configured materialized cuts now bind the catalog, plans, receipt and memory context; real stdio jobs at two versions passed independent output checks. Fifteen snapshots match an independent Delta reader, and combined validation now passes 116 tests. The initial bridge evidence above remains evidence of its earlier fixture-only revision. General CDF/mutations, continuous ingestion and atomic source-cursor/output activation are not implemented.

Next: durable source-cursor activation tied to checked output, and separately the user's chosen model for actual planning with held-out tasks/equal budgets. Distributed ownership and storage/memory bounds remain engineering gates. The bounded MCP adapter must not be presented as completing those gates.
