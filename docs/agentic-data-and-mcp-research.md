# Data agents, MCP, memory, and the custom engine

Research date: December 30, 2026. This document adds an agent coordination research direction to the existing custom-engine work. It neither changes the runtime nor establishes a patentable invention. The architecture and experiments below are proposals; the current engine has no implemented agent or MCP control plane.

## Finding and scope

Use agents to propose, explain, test, and revise data-processing plans. Execute accepted plans in deterministic custom workers with explicit progress, recovery, and publication contracts. Passing each record through an LLM is outside this design. Adding an agent name, MCP transport, persistent memory, or a skills directory does not establish novelty: the papers below already overlap those elements directly.

MCP is an interoperability surface for the control plane. It is not the engine's consensus algorithm, replicated ingress log, shuffle, state store, or Delta transaction protocol. An asynchronous MCP task can represent a durable engine job, but its backend must implement the promised durability and reconcile effects after ambiguous responses.

## Reading record and concrete prior art

### A01. GenDB: The Next Generation of Query Processing — Synthesized, Not Engineered

Jiale Lao and Immanuel Trummer; arXiv:2603.02081v1, March 2, 2026. Read full-text §§2–5, including architecture, benchmark setup, ablation, and research agenda. [Pinned paper](https://arxiv.org/pdf/2603.02081v1).

GenDB decomposes synthesis into workload analysis, storage/index design, planning, code generation, and feedback optimization. Its coordination uses structured JSON and deterministic budget enforcement. Skills and MCP are named capability extensions; persistent experience and an external knowledge base are proposed explicitly. Thus specialized agents, MCP, reusable knowledge, and iterative optimization are direct overlaps, with implemented mechanisms distinguished from future work.

Evaluation concerns hot OLAP execution: five selected TPC-H SF10 queries and six SEC-EDGAR queries, with the database cached on a 32-physical-core, 384-GB server. Generation time is separate and measured in minutes. Correctness uses reference results; natural-language operation has no formal correctness guarantee. This does not validate continuous ingestion, crash-safe plan changes, or PB streaming. A generated plan must be validated independently before it becomes our executable artifact.

### A02. Data Agents: Agentic Data Systems

Guoliang Li, Peiyao Zhou, Xuanhe Zhou, Ji Sun, Yuyu Luo, and Ju Fan; arXiv:2609.24137v1, September 21, 2026; the arXiv record reports acceptance by IEEE TKDE. Read full-text §§2–4, §6 evaluation, and §7 open problems. [Pinned paper](https://arxiv.org/pdf/2609.24137v1), [publication metadata](https://arxiv.org/abs/2609.24137v1).

The framework explicitly combines MCP-connected operators, specialized planning/validation agents, structured inter-agent messages, semantic catalogs, feedback, and short/long-term memory. Memory includes episodic, semantic, and procedural information with version/conflict handling. This substantially overlaps a general proposal for data agents coordinated through MCP and memory.

Its DABStep and Spider 2.0-Lite experiments evaluate analytical task accuracy, orchestration steps, time, and tokens. Reported end-to-end times are minutes per query, not per-event streaming deadlines. Fully proactive autonomous diagnosis remains an open problem. Majority agreement or an LLM-generated reference is not a proof of application correctness. Our accepted artifacts must satisfy deterministic semantic and recovery checks rather than treating agent confidence as authority.

### A03. Can AI Agents Answer Your Data Questions? A Benchmark for Data Agents

Ruiying Ma et al.; arXiv:2603.20576v3, October 7, 2026. Read benchmark/environment construction, §4 experiments and failures, and §6 limitations. [Pinned paper](https://arxiv.org/pdf/2603.20576v3).

DAB evaluates 104 questions over 17 datasets and four database systems, requiring integration and transformation rather than isolated text-to-SQL. The reviewed revision reports a best main-setting pass@1 of 57%; this is revision-specific, not the older 38% search-index figure. Different harnesses complicate attributing all model differences to models alone. Its limitations explicitly exclude transactional mutations and live external APIs. Therefore a benchmark for our agent planner needs additional write, retry, ownership, plan-upgrade, and recovery scenarios. Answer accuracy is a separate axis from stream-processing integrity and throughput.

## MCP contract: pin the revision and extensions

The base reference is [MCP revision 2026-07-28](https://modelcontextprotocol.io/specification/2026-07-28). Its [versioning rules](https://modelcontextprotocol.io/specification/2026-07-28/basic/versioning) use per-request version/capability metadata and `server/discover`; legacy `2025-11-25` peers use an initialization handshake. Do not silently mix these eras. This research inspected documentation; no compatible client/server integration has been executed here.

| Surface | Verified contract | Proposed engine use |
| --- | --- | --- |
| Tools | Named operations with input schemas, optional output schemas, and structured results; behavior annotations are untrusted unless the server is trusted | Inspect a cut, validate a plan, start a bounded job, or propose a configuration change |
| Resources | URI-addressed context, discovery/read operations, and optional subscriptions/caching | Schema contracts, bounded profiles, plan artifacts, evidence manifests, and immutable run reports |
| Tasks extension | Negotiated asynchronous handles with poll/update/cancel lifecycle | Represent an existing backend experiment or backfill job |
| Skills extension | Discover metadata, then retrieve workflow instructions and supporting resources | Distribute versioned validation and investigation procedures |

Tools are specified in [Tools](https://modelcontextprotocol.io/specification/2026-07-28/server/tools). Schema declarations do not replace runtime input validation, authorization, or effect reconciliation. Resources are specified in [Resources](https://modelcontextprotocol.io/specification/2026-07-28/server/resources). A resource URI or cache TTL does not identify a reproducible table snapshot by itself; our resources must include the source version and artifact identity.

### Tasks: durability is a server obligation

Pin `io.modelcontextprotocol/tasks` to repository commit `09781e83a0ff0367b7df591ceb21ad9562d0e229`, [2026-07-28 specification](https://github.com/modelcontextprotocol/ext-tasks/blob/09781e83a0ff0367b7df591ceb21ad9562d0e229/specification/2026-07-28/tasks.md). Read capability, creation, polling, cancellation, error, and security sections.

The server chooses whether `tools/call` returns a task; clients declare support. The current methods are `tasks/get`, `tasks/update`, and `tasks/cancel`, not the old experimental lifecycle. A handle must resolve durably before return, but task retention has a TTL and cancellation is cooperative. `completed` can contain a tool result with `isError: true`; status alone is not business success. Each task request requires authentication/authorization checks.

Our task backend therefore needs durable job identity, effect receipts, retry handling, bounded retention, and access checks. An MCP task ID does not itself make a Delta append idempotent or stop a writer after cancellation. Keep backend job and publication identities beyond transport-handle expiry when recovery requires them.

### Skills: instructions are not authority

Pin `io.modelcontextprotocol/skills` to commit `1556add740cef9fb4322ee084f6ecaa4574fdece`, [Beta specification](https://github.com/modelcontextprotocol/ext-skills/blob/1556add740cef9fb4322ee084f6ecaa4574fdece/specification/beta/skills.mdx), written against base revision `2026-07-28`. Read discovery, identity, verification, activation, and security sections. The [official overview](https://modelcontextprotocol.io/extensions/skills/overview) distinguishes the Final SEP from continuing host/SDK implementation work; the extension's published stage is Beta.

`skills/list` and `skills/get` expose metadata; `resources/read` retrieves files. Reading a `SKILL.md` does not activate it. Identity includes originating server and URI; file manifests carry sizes/digests, and the host verifies retrieved content. Those digests establish consistency with the supplied manifest, not independent trust in its author. Remote skills are untrusted instructions, with explicit approval requirements for host-side execution. A skill cannot grant its own production privileges.

For our proposed registry, retain exact approved content identities and test results. Newly generated procedures remain candidates until reviewed and validated. Host support must be checked before selecting this extension as an implementation dependency.

### Authorization and security boundaries

The [pinned authorization specification](https://modelcontextprotocol.io/specification/2026-07-28/basic/authorization) defines HTTP authorization using an OAuth resource-server model; authorization support is optional in the protocol, whereas this proposed remote control plane requires it. STDIO credential handling differs and must not be advertised as equivalent remote authorization.

Follow the [authorization security requirements](https://modelcontextprotocol.io/specification/2026-07-28/basic/authorization/security-considerations): intended-audience token validation, secure token storage, appropriate PKCE/redirect protections, and separate upstream credentials instead of passing the caller's token through. The [security guidance](https://modelcontextprotocol.io/docs/2026-07-28/tutorials/security/security_best_practices) also addresses confused deputies, request forgery, state-handle access, and scope minimization.

Application policy must additionally constrain table/tenant access, mutation scope, execution budgets, and artifact provenance. Resource text, query results, memory entries, and skills can carry hostile instructions. Such content may inform an agent's proposal; it must not alter the deterministic validator's rules or supply authority to bypass them.

## Proposed separation of responsibilities

The following is an engineering proposal, not a claim made or validated by the papers.

| Component | Responsibility | Authority boundary |
| --- | --- | --- |
| Intent/catalog agent | Resolve requested semantics and discover schema/grain/version information | Returns a candidate specification and evidence references |
| Plan agent | Choose approved operators and candidate scheduling/storage policies | Cannot modify ownership, checkpoints, or table logs directly |
| Experiment agent | Request bounded shadow runs and compare measured results | Receives quotas and isolated output destinations |
| Validation agent | Identify semantic counterexamples and missing evidence | Its recommendation supplements executable checks |
| Deterministic control service | Validate artifacts, authorize changes, record decisions, and activate versions | Owns preconditions, idempotency, fencing, and rollout state |
| Custom data workers | Execute accepted operators, maintain state, track progress, recover, and publish Delta output | Never require an LLM response to process the next input record |

Agents exchange artifact references and bounded observations through MCP. Bulk input, shuffle, and checkpoint files follow the custom engine's data path. The existing single-node prototype is a test substrate; it does not yet provide the distributed control service in this table.

An accepted plan bundle should bind the operator/plan version, schema contract, source snapshot or intervals, Delta feature assumptions, approved skill identities, tests, budgets, and activation preconditions. The deterministic service must reject stale ownership/plan preconditions and record a stable decision identity before effects. An ambiguous MCP response is resolved by that identity and backend status, not by submitting a differently identified mutation.

An agent may request cancellation, but deterministic workers must finish or abort at an explicitly safe boundary and report which outputs already committed. A transport cancellation acknowledgement is not a rollback. During agent/model/MCP outages, the last accepted plan should continue within its pre-authorized budgets or stop according to a deterministic policy.

## Memory design to test

Keep authoritative execution state separate from agent memory. WAL positions, checkpoint identities, ownership epochs, and Delta commits remain exact durable records. A semantic similarity match must never select the source cut to replay.

Proposed memory classes are: approved semantic facts with source/schema validity; procedural skills with versions and tests; and episodic experiment records containing input identities, actions, results, costs, and failures. Agent-written summaries are indexed aids to those records. Each entry needs origin, scope, validity interval, evidence links, and a revision/conflict policy. Tenant access rules apply before retrieval. Conflicting or unverified entries are quarantined, not silently promoted to shared policy.

Test whether reuse improves held-out tasks and whether stale memories cause regressions. Scope reuse by schema, plan/operator ABI, workload conditions, and environment. A fast procedure learned on warm local state is not evidence that it satisfies recovery or freshness budgets on cold remote state.

## Empirical extension and rejection criteria

The completed local engine-policy experiments measure deterministic execution/publication behavior. They do not test this agentic architecture. Preserve that distinction when presenting their results.

Run a separately frozen evaluation with these comparisons: a deterministic fixed controller; the independently adaptive controller; one planner agent; multiple specialized agents; and ablations removing memory, skills, or feedback. Give agent variants equal model/token/tool/time budgets and identical backend capabilities. Compare MCP and direct invocation of identical tools to isolate transport overhead from planner quality. Keep training/experience-building tasks separate from held-out workload and schema changes.

Measure end-to-end time and cost, including reasoning, tool calls, artifact generation, validation, failed candidates, and rollout. Also measure plan correctness, task success, deterministic engine p99 publication latency, actual recovery scope/time, physical writes, and control-plane resource use. Report failures, invalid plans rejected, unsafe proposals accepted, and agent downtime. Do not compare generated-plan execution alone against another method's full planning-plus-execution time.

Inject duplicate requests, lost responses, stale schema/profile/memory, changed skill content, task expiry, cancellation races, planner disagreement, and crashes around activation and Delta publication. Check replay equivalence and committed rows against the same independent oracle. Tests must confirm that untrusted resource instructions cannot authorize new effects and that an agent outage cannot corrupt an already running plan.

The hypothesis fails if memory/coordination overhead exceeds the benefit, if a simpler controller performs as well at equal budgets, if accepted plans violate semantics, or if improvements disappear on held-out changes. Petabyte claims still require distributed capacity and recovery evidence; task-answer accuracy and protocol compliance do not supply it.

## Contribution and disclosure boundary

Broad claims covering data agents plus MCP, memory, skills, and feedback are already substantially overlapped by A01/A02 and the official extensions. Candidate work should identify a narrower technical mechanism, such as a tested activation/recovery contract binding agent-produced artifacts to source cuts and retained evidence, then compare it against relevant plan migration, workflow, and database prior art. Even that example is an unvalidated research question, not an assertion of novelty.

Preserve dated artifact/code hashes, precise mechanism descriptions, counterexamples, and negative results. A technical element-by-element prior-art comparison and appropriate professional patent review remain separate from this literature note. No filing, patent search completeness, or patentability determination is represented here.
