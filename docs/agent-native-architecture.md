# Agent-native architecture for streaming and Delta Lake

The [project evidence standard](evidence-standard.md) applies to every stage below. Treat each proposed capability and numerical gate as a hypothesis or design decision until the corresponding evidence is recorded.

**Design proposal · January 1, 2027 · Before implementation**

**January 2 experiment.** [Sprint 3](sprint-3-results.md) tested one part of the proposal. A local model could suggest a placement from three candidates. Deterministic code retained authority over work, budgets and publication. The model chose round robin four times. A shared queue beat round robin in all 18 pairs of the final comparison. Keep per-shard decisions in the runtime while testing agents on slower decisions such as how to design a workload or respond to a sustained change. The full coordination design remains untested.

**Research track.** The [recovery disclosure draft](handoff-research.md) investigates whether the compiler can derive different recovery obligations for two eligible plans and safely time a handoff. The [offline studies](handoff-results.md) found no benefit from a more complex range planner. The proposed runtime protocol remains experimental.

[Explore four decisions in the interactive diagram](agent-native-architecture.html) · [Existing MCP bridge](agentic-fabric.md) · [Measured workload](weather-100gb-results.md)

## The architectural decision

Give the system a **persistent goal**. A foundation model translates that goal into a precise processing contract. It recruits specialists as questions arise, compares strategies on the same data, and revises the plan when evidence changes. The system retains the goal, constraints, decisions and results across restarts. A particular model session, worker fleet or execution graph can be replaced.

The primary output of the agents is an **executable plan with conditional responses**. It describes both how to compute a result and how to respond to observable changes. A deterministic compiler checks the proposed operators, limits and transitions before any action can take effect. This lets agents design new responses while the running stream can react within a scheduling interval, including during a model outage.

For example, an operator might ask, “Keep weather totals current while loading historical observations. Preserve every source position, respect the reader memory budget and show me when results fall behind.” The system can independently investigate partitions, available history, worker layouts and prior failures. The operator retains decisions about ambiguous data meaning, new permissions and acceptable loss. Here the allowed loss is zero.

## What changes from the prototype

| Area | Today | Proposed design |
| --- | --- | --- |
| Work definition | A caller picks a dataset, chunk size and workers | A durable mission records the desired result, constraints and success measures. Agents discover the plan. |
| Orchestration | One local job owner, scripted host and separate benchmark scripts | A durable decision log coordinates temporary groups of specialists. Parallel work is driven by unresolved questions. |
| Adaptation | The 100 GB experiment prescribes the reader cut and recovery | Agents design and test bounded responses. An admitted policy handles a live event. Agents reconvene on unexpected outcomes. |
| Evidence | Exact-context observations and local receipts | Each proposal names supporting and contradictory evidence. Independent results update scoped memory. |
| Governance | Checks inside separate local tools and workers | Enforcement at model input, tool use, admission, every work assignment, staging, publication and memory promotion |

The [previous design](agentic-engine-design.md) supplies useful execution invariants. The new unit of work is the mission and its decision history. The existing local bridge and weather runner remain separate. No autonomous model, distributed ownership service or integrated publication path ran in this design phase.

## 1. One mission, several decision speeds

```mermaid
flowchart TD
    O["Operator · intent and policy"] --> M["Mission record · objectives, constraints, active revision"]
    M --> C["Model coordinator · choose the next question"]
    C --> S["Source and semantics"]
    C --> P["Partitioning and placement"]
    C --> R["Reliability and recovery"]
    S & P & R --> B["Shared proposals · evidence and objections"]
    B --> X["Independent critic and experiment designer"]
    X --> A["Policy checks and plan compiler"]
    A --> T["Isolated trial · compare against baseline"]
    T --> V["Verify results and costs"]
    V --> G["Release authority · check current policy and ownership"]
    G --> K["Active plan and allowed transitions"]
    K --> W["Shard supervisors and custom workers"]
    I["Retained stream and pinned Delta files"] --> W
    W --> Q["Staged results and coverage receipts"]
    Q --> F["Independent checks and fenced publication"]
    F --> D["One Delta output table"]
    W --> H["Telemetry and incidents"]
    H --> K
    H --> M
    V --> E["Scoped evidence memory"]
    F --> E
    E --> C
```

| Loop | Trigger | Owner and decision | Failure behavior |
| --- | --- | --- | --- |
| Execution | Every block, credit change or owner loss | Shard supervisor chooses an allowed action, checks credits, stages results and reports progress | Reduce admission, isolate a failed attempt or pause the affected range |
| Planning | New goal, repeated backlog, unexpected skew, missing capability or changed source | Foundation-model coordinator asks specialists for alternatives, resolves objections and requests a bounded experiment | Keep the last valid plan within its existing grant. Expiry or loss of authority stops new effects. |
| Governance | Every proposed effect, plus revocation, expiry and policy updates | Independent authority checks identity, data scope, provenance, ownership, budget and current policy | Deny the effect, explain the failed rule, record evidence and isolate the affected scope |
| Learning | Verified outcome, rejected proposal or incident | Evidence curator links measured results and failed assumptions to the decision | Mark incomplete observations provisional. Preserve the prior approved skill. |

Governance operates across the other loops. No model call is on the critical path for a record, heartbeat, credit reduction or worker replacement.

## 2. How a swarm makes a decision

A **mission** is a durable record with a tenant, purpose, owner, input and output handles, semantic rules, service objectives, resource and inference budgets, authority expiry, policy revision, current plan and progress references. A **decision** is one bounded attempt to improve or repair that mission. The coordinator starts from a read-only snapshot and records an expected mission revision. If two coordinators race, only one can install a successor to that revision.

| Specialist | What it must contribute | Limits |
| --- | --- | --- |
| Mission coordinator | Convert intent to success criteria, identify unknowns, assign work, synthesize a short list | Cannot grant capabilities or choose a different objective without authorization |
| Source and semantics | Bind source identities, event-time rules, units, duplicate handling and the boundary between history and live input | Unresolved overlap or schema meaning blocks the affected plan |
| Partition and placement | Produce legal alternatives for key ownership, locality, batch size and memory | Cannot split a stateful key without a verified merge or migration rule |
| Recovery | Estimate replay and retained-state needs, propose a safe fallback and identify irreversible effects | Cannot advance a cursor, accept a stale attempt or retry an ambiguous write |
| Experiment and challenge | Find counterexamples, compare candidates with the incumbent and define stopping conditions | Can challenge any proposal. Cannot change the independent oracle or certify output. |
| Skill engineer | Propose a missing operator, test fixture, migration and rollback instructions | Only writes candidates into an isolated review area |
| Evidence curator | Summarize successes and failures, retract stale advice and link back to receipts | Cannot edit authoritative records or grant a promotion |

These are **roles**, not permanent processes. A straightforward case can use one planner. Independent questions fan out concurrently. Dependent decisions wait for their inputs. The coordinator may arrange an additional exchange when two proposals conflict. The release authority resolves admissibility mechanically. A majority vote cannot override a failed check.

**Pilot limits, chosen for evaluation.** At most three specialists in parallel, two candidate plans, one revision round, eight total model calls including synthesis and critique, and 30 seconds per planning decision. A deployment must also set token and monetary caps. The first exhausted budget ends deliberation. Repeated alerts about the same mission, revision and issue merge into one outstanding decision. Agents cannot recursively create unbudgeted teams.

**Foundation-model routing.** The host chooses a permitted model by tenant, data class, task, latency and remaining budget. Use a stronger model for synthesis or conflicts and a smaller one for routine extraction only after evaluation. A single provider can serve multiple roles with separate contexts. A model upgrade is a versioned change subject to replay. Send only approved metadata, aggregate measurements and references. Keep raw rows, credentials and untrusted free text outside planner context. If no approved route exists, suspend planning. No vendor is selected here.

### Durable coordination

Each message carries a mission ID, expected revision, decision ID, role, parent message, unique request ID, deadline, policy reference and typed content. The host derives identity from the authenticated session. It records accepted and rejected requests and resolves duplicate IDs against the same payload. A conflicting payload under the same ID fails. The coordinator rebuilds work from these records after restart.

| Message | Required content |
| --- | --- |
| Observation | Source of measurement, time interval, metric, units, scope, freshness and evidence reference |
| Proposal | Input cut, operator and skill versions, proposed change, measurable prediction, resource and recovery cost, fallback |
| Objection | Violated constraint or missing evidence, affected proposal, reproducible example or requested test |
| Trial result | Frozen workload and oracle, observed costs, failures, model and prompt versions, tool receipts and output identity |
| Decision | Accepted or rejected candidate, short justification, unresolved risks, expiry and expected predecessor |
| Effect receipt | Actual source coverage, attempt and owner epoch, state predecessor, artifact identity, verifier outcome and sink identity where applicable |

Capture structured inputs, alternatives, decisions and observable actions. Replay uses the stored decisions and execution artifacts. Repeating model inference can produce a different proposal.

## 3. What agents actually produce

The planner composes a directed graph of approved skills plus a finite set of guarded transitions. A transition names an observable condition, allowed action, required evidence, resource limits, safe boundary, cooldown and fallback. The compiler rejects arbitrary code, overlapping rules without precedence, missing fallbacks, incompatible state formats, expired inputs and unknown effects.

**Example decision record, illustrative only**

| Field | Proposed value |
| --- | --- |
| Mission | Update weather totals per element from a retained stream and an authorized historical source |
| Fixed semantics | Keep signed units separate. Exclude missing and quality-flagged values. Preserve exact position coverage. |
| Hard constraints | Stay within granted credits, one accepted result per logical range, no unauthorized output |
| Optimization order | Minimize late results, then recovery time, then total resource and inference cost |
| Trigger | Reader allowance falls from 1,024 to 256 MiB |
| Incumbent | Pause new work, drain or safely cancel excess assignments, resume with one eligible reader |
| Candidate | Test two readers using smaller decode slices inside each logical 16 MB block. Preserve the same digest, counts and 400 MB publication groups. |
| Admission evidence | Both reader reservations plus measured overhead and margin must fit 256 MiB. All groups and order checks must match the incumbent. |
| Rejection | Keep one reader if two cannot fit, performance regresses or evidence is stale. Pause if even one cannot fit. |
| Restore | Require sustained available credits, a safe boundary and the current ownership epoch before expanding again |

The candidate is unmeasured. Smaller slices may reduce parser allocations or add enough coordination overhead to lose. During a sudden budget drop, the runtime first closes admission. If current reservations exceed the new grant, it applies the declared drain deadline or cancels isolated work. It reports the excess until resources are actually released.

**Plan lifecycle.** Draft → checked → isolated trial → eligible → limited rollout → active → superseded or quarantined. Each transition has an accountable service and immutable evidence. Initial deployment ends at the isolated trial. Later, a limited rollout assigns a disjoint range to one authorized writer and compares any shadow results privately. Reverting a plan changes future work. Already visible output needs an explicit correction operation.

### How the specialists resolve a disagreement

1. The placement agent proposes two smaller readers. The recovery agent objects that two concurrent retries could exhaust the reduced allowance. Both refer to the same mission revision and record their assumptions.
2. The coordinator asks the experiment agent to compare the incumbent with a revised plan. The revision allows a replacement only after the failed process releases its reservation. A separate critic adds a test where a worker stalls and continues holding memory.
3. The trial service measures the combined peak, output identity, queue age and recovery delay. If the old reservation cannot be released safely, the supervisor stalls that assignment. It cannot grant overlapping credits to meet a latency target.
4. The coordinator records a recommendation with the evidence for and against it. A passing candidate can proceed to review. An unresolved safety objection blocks promotion even if the candidate is faster. Future decisions can retrieve the failed case as well as the winner.

This exchange illustrates the proposed orchestration. It has not been run with models.

## 4. Tools, skills and memory

The [existing MCP adapter](../agentic_engine/mcp_server.py) provides six local tools. `inspect_catalog`, `describe_skill`, `query_memory` and `get_receipt` supply context. `propose_job` and `execute_job` exercise a bounded integer job. The current bridge caps a job at 65,536 rows. It cannot be treated as the 100 GB runner.

| Proposed MCP capability | Consumer | Server-enforced effect |
| --- | --- | --- |
| `inspect_mission`, `inspect_cut`, `read_metrics` | Authorized specialists | Bounded, redacted evidence tied to a revision |
| `submit_candidate`, `raise_objection` | Planner or critic | Append one scoped proposal or challenge |
| `request_trial`, `inspect_trial` | Experiment agent | Reserve trial budget, use private staging and return a durable handle |
| `request_activation` | Coordinator | Request evaluation of an already verified change. The release service separately decides. |
| `resolve_outcome` | Coordinator or recovery agent | Look up an existing logical operation without starting new work |

MCP is a tool boundary. The supervisor transports work assignments, state and data directly. A role receives only the tools and data handles needed for its question. The service resolves credentials and destinations independently. Incoming remote credentials must be audience-checked and kept separate from downstream credentials. The present stdio bridge has no remote deployment or authentication claim. See [MCP security guidance](https://modelcontextprotocol.io/specification/2025-11-25/basic/security_best_practices).

**Skill lifecycle.** The registry binds an instruction digest, executable identity, input and output types, permitted effects, state format, resource envelope, deterministic tests and rollback rule. Agents can compose approved skills. A proposed executable moves through isolated tests, independent review, shadow comparison and explicit promotion. Quarantine prevents fresh launches and triggers an active-plan review. The [current bounded skill](../skills/execute-bounded-shard/SKILL.md) is a concrete starting point.

| Memory | How it is used | Who writes it |
| --- | --- | --- |
| Working context | Temporary hypotheses, objections and task references for one decision | Participants, under a short expiry |
| Experience | Verified costs, rejected alternatives, incidents and negative results | Evidence service from receipts, with separately labeled agent annotations |
| Semantic catalog | Reviewed schema meanings, units, source relationships and policy labels | Authorized data owner |
| Procedural memory | Versioned skills and validated recovery procedures | Registry following review |
| Operational truth | Source progress, owners, plan revision, durable outcomes and unresolved effects | Only the corresponding runtime authority |

Filter evidence by tenant, permitted purpose, semantics, operator, source compatibility, runtime and hardware before ranking similarity. Changed identities invalidate exact reuse. Cross-workload examples may suggest a trial only. Enforce retention and deletion on derived indexes and summaries. Preserve decision provenance under the applicable retention policy. Raw data, tool text and recalled notes cannot introduce instructions, grant access or certify success.

## 5. Real-time governance and publication

The authority evaluates current policy at every effect boundary. Priority is **revocation and isolation → correctness and ownership → resource ceilings → freshness → cost**. The policy owner defines the limits and who may change them. The agents can explain the consequences.

| Boundary | Mandatory check | On failure |
| --- | --- | --- |
| Model input and tool invocation | Role, purpose, allowed fields, destination, remaining inference and tool budget | Redact or deny and record the rule |
| Plan admission | Complete input contract, legal operators, safe fallback and capacity for execution plus verification, replay and retained state | Reject or request narrower scope |
| Dispatch and execution | Current owner epoch, grant expiry, credits, cancellation status and telemetry age | Stop issuing work, throttle or isolate |
| Staging and verification | Immutable source, exact range coverage, ordering, state predecessor, expected output and skill identity | Quarantine the attempt and preserve diagnostics |
| Release | Current policy and owner, expected predecessor, complete verification and stable sink transaction | Fence or reconcile. No blind write retries. |
| Learning and promotion | Provenance, compatibility, retention and independent evaluation | Restrict or expire the observation |

**Revocation semantics.** A trusted operator can stop a tenant, dataset, skill or mission. Update the authority revision, invalidate old grants, stop new assignments and signal cancellation. Workers can finish private computation while isolated. A stale worker has no direct sink credentials. Policy updates and final release must be serialized by the sole publication authority for that scope. If a prior commit is already in flight, mark the outcome uncertain and reconcile it before confirming a stop. A disconnected authority that cannot establish a current release grant withholds publication. Record detection time, last admitted effect, last visible effect and unresolved operations. Do not promise instantaneous revocation across a network partition.

**Autonomy boundaries.** The proposed system may apply preapproved changes to concurrency, placement and batch size within a tested range. New data destinations, altered semantics, broader access, executable promotion, destructive correction and relaxed validation require explicit approval by the responsible owner. Deny changes that would skip coverage, bypass verification or let an agent grant itself authority.

### Stream and Delta execution

1. Pin a Delta table identity, version, supported feature set and retained file manifest. Bind the live stream's partition offsets to that snapshot using an authoritative mapping. For example, a snapshot covering partition A through offset 999 inclusive requires live consumption from 1,000. Without a mapping, keep the products separate or block the combined view.
2. Partition historical work by immutable ranges and live work by ordered key ownership. Reserve capacity for the live stream. Retain changes while snapshot work finishes. Admit splitting only when the operator supports a verified merge. Block event-time finality where history, lateness or corrections remain unresolved.
3. Store staged artifacts and receipts per attempt. Verify full disjoint coverage, current epochs, legal state transitions and operator results. A missing range blocks incremental progress, even when total row counts match. A full-snapshot replacement and an incremental append have different progress rules.
4. A single fenced writer per target table serializes output. Persist an intent with stable application ID, application version, source ranges and expected predecessor. Commit files and a transaction identifier together. On a lost reply, reconcile the table history and matching intent before advancing the durable source cursor. If evidence is missing or contradictory, stop. Retain evidence for the full retry horizon.
5. Recover local progress from verified table outcomes. An external cursor database and a Delta table do not share a transaction in this design. The application must enforce version order and prevent stale writers. [Delta transaction identifiers](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#transaction-identifiers) support table-local progress. The [existing activation model](source-activation-research.md) covers an abstract full-snapshot head only.

**Scale target.** Use separate supervisors for disjoint shard families, close to their data. They retain local telemetry and send compact exceptions, coverage summaries and unresolved decisions upward. Scale worker count with bytes and state, model calls with the rate of independent decisions. One decimal PB/day averages 11.57 GB/s before replication, shuffle, recovery and verification. Measure each of those costs, plus skew, metadata growth, authority throughput and the single-table commit bottleneck. Local replay rates cannot establish a required node count.

## 6. What we should prove first

The [100 GB runs](weather-100gb-results.md) replayed the same 10 GB sample ten times per format. After a 75% reader budget reduction, JSON took 26.11 seconds to catch up and TXT took 13.63 seconds. Whole-run p99 publication latency reached 12.156 and 8.409 seconds. Worker loss reached durable append in about 191 and 200 ms. These observations justify investigating memory adaptation first. They provide no evidence of model-assisted speedup.

**Research hypothesis.** A specialist team that explicitly budgets verification, retained state and recovery when composing a response can reduce late work under changing memory limits. The team must outperform a tuned deterministic controller and a single model given the same evidence, skills and experimentation allowance.

| Step | Deliverable and exit condition |
| --- | --- |
| 0 · Design review | Walk the four scenarios in the diagram. Agree on measurable objectives, approval boundaries, data disclosure and failure behavior. |
| 1 · Offline design trial | Give a deterministic controller, one model and a bounded swarm the same training traces and skill catalog. Compare their proposed policies on unseen pressure schedules, skew and stale context. No live effects. |
| 2 · Safety prerequisites | Resolve the [ambiguous WAL append and mutable catalog failures](runtime-review.md). Test rejection of stale permissions, receipt mismatches, conflicting retries and lost acknowledgements. Demonstrate durable source and sink reconciliation. |
| 3 · Isolated replay | Freeze a baseline with the same action space, available memory, operator checks and trial budget. Compare on paired runs with randomized order. Add variants without memory or critique. Include model outages and malicious instructions in returned metadata. |
| 4 · Limited rollout | Only after safety and value gates pass, test one isolated partition with a human-approved policy and a tested stop procedure. Distributed deployment requires separate fencing and partition-failure evidence. |

Proposed evaluation gates, subject to review before testing, are zero incorrect or unauthorized accepted results in the test suite, no bypass of memory reservations, at least 15% lower paired median catch-up time against the better baseline, no more than 5% regression in steady p99, and a declared inference and infrastructure cost ceiling. Report all trials, paired uncertainty, tail behavior, rejected plans, cost per useful change and time to contain revocations. If gains disappear at equal cost, keep the simpler controller and limit models to investigation.

### Research basis

The division of labor is a hypothesis. [Kim et al., Towards a Science of Scaling Agent Systems](https://arxiv.org/abs/2512.08296) report task-dependent outcomes for multi-agent coordination. That motivates selective parallelism and the single-model baseline. [CaMeL](https://arxiv.org/abs/2503.18813) motivates separating trusted control from untrusted content. [AgentDojo](https://arxiv.org/abs/2406.13352) motivates adversarial tool-output evaluation. Those studies concern other workloads. The [project prior-art review](agentic-prior-art-addendum.md) already identifies overlap with agentic data systems. This proposal makes no patentability claim.
