# Agent-ready execution bridge: integration plan

December 31, 2026. This phase implements a concrete interoperability and persistence boundary, not a new performance controller or a patentability finding. Earlier cache/worker experiments remain scoped as recorded.

## Rethink: agents act on obligations, workers act on data

Use a small reasoning/control population to discover semantics, propose shard contracts, compare evidence and request bounded changes. Use a much larger deterministic worker population near the data. Do not create one LLM agent per row, route bulk input through MCP, or treat agent agreement as output correctness.

Three layers of memory must stay distinct: operational truth (request/activation/receipt state), scoped empirical observations (advisory cost/failure evidence), and versioned procedural skills. SQLite is a low-level local persistence library here; the official MCP SDK is protocol infrastructure. Neither executes the processing workload as an external big-data framework.

The implementable bridge is a single trusted local owner, fixed integer-sum skill, preconfigured immutable fixture handles, strict proposals, capped actual worker processes, independent result gate, local artifact and durable receipt. Context-scoped observations survive restart. A model can later call the tools, but this phase has no model credentials, provider calls or autonomous planner. A scripted tool sequence is not an LLM-agent evaluation.

## Testable longer-term mechanism, not an established invention

Study whether **obligation-aware agent proposals** can choose useful repartition/backfill/skill changes while reserving their validation, replay and retained-state costs before activation. Bind each proposal to immutable source cut, semantic/skill versions, resource envelope and predecessor; memory offers estimates, never authority. Reject proposals whose evidence is stale or whose obligations cannot be funded.

This differs as a research target from simply asking several agents to divide a dataset. Its exact algorithm, technical advantage and novelty remain unestablished. Existing agentic query synthesis, incremental computation and transaction/migration work overlap much of it. The previous ledger experiment did not show consistent total-time improvement; attaching MCP cannot convert that result into a novelty claim.

## Implemented interface for this phase

Tools: inspect catalog, describe skill, propose job, query memory, execute job, get receipt. Resources: catalog, skill instructions and stable receipt references. All data input comes from configured local handles; no tool accepts arbitrary filesystem paths, shell commands or generated code. The default fixture has 16,384 rows. At most 65,536 rows, 64 tasks and four configured worker processes are allowed per job; proposals/receipts are capped at 64/32 per workspace and observations at 64. These are count limits, not full-system memory or latency guarantees.

Execution is serialized at the control service; workers inside one job are parallel. A new request records `running` before processing. Artifact persistence precedes the completed receipt/observation transaction. Completed retries return the original checked artifact/receipt without execution. Failed/interrupted requests are not blindly retried. Restart marks unfinished requests `interrupted`; this is explicit uncertainty, not automatic exactly-once recovery. Orphan files can remain. Workspace ownership uses a local file lock, not distributed consensus.

The MCP SDK is pinned to `mcp==2.4.1`; integration targets revision `2026-07-28`. Use stdio only—no HTTP listener, external host registration or remote authentication claim. Official Tasks and Skills extensions are not claimed: this bridge exposes workflow instructions as an ordinary resource/tool manifest and bounded jobs as ordinary synchronous tools. SDK source/docs and actual installed signatures were checked. [Official SDK](https://github.com/modelcontextprotocol/python-sdk), [protocol revision](https://modelcontextprotocol.io/specification/2026-07-28), [client documentation](https://py.sdk.modelcontextprotocol.io/client/), [server tools](https://py.sdk.modelcontextprotocol.io/servers/tools/).

## Validation before accepting this boundary

- Test strict types, quotas, unknown handles, changed source/skill, single-owner exclusion, conflicting retries, failed attempts, unfinished-job restart, persistent scoped memory and changed artifact detection.
- Exercise tool/resource discovery and errors through the actual MCP SDK.
- Launch the server over real stdio, execute a two-worker job, compare the complete output with an independent source reference, restart the server and resolve the same receipt without rerunning or duplicating memory.
- Record actual protocol/package/source identities, calls and observed worker PIDs. Logical tool payload size is not a full wire/network-byte metric. This is an integration check, not a speedup benchmark.
- Preserve existing evidence and use a fresh artifact directory. No PB, autonomous-agent, prompt-injection resistance, distributed ownership, power-loss, actual Delta/CDF or production-readiness claim follows from these checks.

Future comparisons must separate direct versus MCP overhead, deterministic versus actual model-based planning, memory/skills ablations and distributed data-plane capacity under equal work and budgets. Agents-plus-MCP is already prior art; useful patent-oriented work requires a specific differentiating mechanism and adverse evidence, not role names.
