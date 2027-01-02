# Research disclosure draft · Preserving replay during a change of execution plan

**Subsequent validation** — [Evidence audit](evidence-audit.md). The 252 ms timing assumption failed on this local path. The existing ordered layout did not meet the necessary condition for a sharing advantage. Keep the live-performance claim open pending genuinely different recovery layouts and measured timing under load.

**January 1, 2027 · Internal technical working paper · AI-assisted proposal · No filing**

**Recommendation.** Investigate how an engine can change plans under memory pressure without losing its last recoverable copy of an expiring input. Stop pursuing ordinary read merging as a differentiator. The remaining research question is whether a compiler can use evidence from two real plan versions to determine **what must be copied before they diverge, how late it is safe to choose, and which copies can be cancelled after that choice becomes durable**.

[Claim and paper comparison](handoff-prior-art.md) · [Reproducible results](handoff-results.md) · [Agent-native architecture](agent-native-architecture.md) · [Contribution record](invention-evidence-record.md)

## Why this matters

In our [100 GB weather replays](weather-100gb-results.md), reducing reader credits created as much as 7.744 GB of unpublished JSON input immediately after a commit. The test files remained available. A source with a short guaranteed lifetime introduces a different failure mode. A replacement plan might accept the summaries already in the log, while a rollback plan needs original bytes for some of those same positions. Picking the faster plan and discarding the originals can strand a later recovery. Retaining everything can exceed available storage or copy time.

The first trace study found little headroom for selecting smaller copies under long backlog. It also showed that beginning a contiguous transfer earlier can eliminate the modeled deadline failures under one assumed bandwidth. That cheap alternative must be tested before designing a more complex system.

## Candidate mechanism

### A. Derive recovery requirements from real artifacts

Limit the first investigation to deterministic, associative signed integer reductions with a pinned append-only source and one ordered output. Split the unpublished input at **the combined boundaries** of both plans' recorded coverage, state transitions and physical retention units. Track the smallest independently verifiable ranges. If a compressed source or a summary cannot be split, charge the enclosing physical unit or reject the split.

For each range and each still-authorized plan, require a machine-checkable recovery recipe. The recipe identifies the immutable source, logical positions, semantic rules, state predecessor, verifier version, held artifacts, source expiry, physical location, access scope, latest safe use and recovery cost. It must reconstruct the required state and result under the named plan. A digest alone cannot reconstruct a missing value. Include dependencies on earlier state, validators and raw audit requirements. Reject circular or unsupported recipes.

A range can leave the raw requirement set only when the service independently verifies a durable substitute, confirms its retention through the recovery horizon and confirms the chosen plan may consume it. Receipt metadata or agent memory alone cannot release source protection. When the same approved summary works under both plans, use it once. When the source cannot legally be copied or the alternative is inaccessible, refuse that option.

### B. Compute a latest safe decision point

For each legal handoff boundary, derive two raw requirement sets A and B after accounting for substitutes. Compare continued execution under the incumbent with a proposed replacement. Reserve physical bytes, copy bandwidth and verification work on the same schedule as live readers. Count a failed or cancelled worker's allocation until its release is confirmed. Model deadlines for actual storage units, scratch space, clock uncertainty, verification, durable writes and publication reconciliation.

The schedule has a common first part and two possible continuations. All copies begun before the decision must be identical across the two possible futures. A reserved slot after the decision may cover different data for A and B **only if the authority will irrevocably exclude one branch in time**. Check both continuations. If both may remain eligible, add a third continuation covering their union. Shift the handoff earlier, extend authorized retention or decline the change when capacity is insufficient.

### C. Bind the schedule to the effect that ends rollback

1. The agent swarm proposes an execution change and fallback. A trusted compiler derives the obligations and independently verifies the schedule. It binds a decision ID to the source, both revisions, the policy revision, owner epoch, retained artifacts, capacity reservations, last safe choice time and expected output predecessor.
2. An independent service durably reserves the common work and both allowed continuations. It rejects concurrent proposals that would double-spend the same physical resources. Shared capacity is valid only for proven mutually exclusive continuations.
3. Before the cutoff, the publication authority checks evidence again and serializes the plan choice with the fencing of the losing revision for these ranges. A rollout preference, an agent vote or a lost reply provides no such proof. If rollback must remain possible after deployment, continue to protect it.
4. The copy scheduler converts reserved work to the chosen continuation only after observing the durable outcome. If the outcome could remain unknown, admit only with a feasible union continuation or an independently enforceable fallback established before the deadline. A pause by itself cannot stop a source expiring.
5. Verify completion and coverage before releasing the displaced representation. Publishing to one Delta table and updating an external control record require explicit reconciliation. Keep staged objects private and resolve an uncertain sink operation under its existing identity. Never infer a commit from a worker receipt.

This describes a proposed local authority protocol. A distributed transaction across the scheduler, storage and sink has not been built. If the authority cannot enforce a timely choice, use the unresolved case. If none of the plans has a feasible protection path, refuse admission **before** taking responsibility for new input. Existing at-risk input requires immediate escalation and an authorized source extension or protected copy. Never silently advance across a gap.

## Worked example

Suppose three ranges share one expiry. Plan A needs raw ranges 1 and 2, while plan B needs 1 and 3. Each has already verified a usable substitute for its other range. One transfer can finish before the choice and one afterward.

| Moment | If A wins | If B wins | If the choice remains unknown |
| --- | --- | --- | --- |
| Before the decision | Copy range 1 | Copy range 1 | Copy range 1 |
| After the decision | Copy range 2 | Copy range 3 | Need both 2 and 3 |
| Feasibility | Two slots suffice | Two slots suffice | Three slots required in total |

Moving the same two slots entirely before the decision is unsafe. The scheduler cannot anticipate which second range will be needed. Conversely, if B only needs a subset of A's ranges, simply preserve A's ranges. **Nested requirements offer no capacity advantage** in this model. The observed weather traces do not establish that real competing plans have the required non-nested dependencies.

## What could distinguish this from ordinary scheduling

The only lead worth testing is the connection between storage evidence and a runtime decision. A proposed compiler would derive branch-specific raw requirements from actual verified substitutes, vary the handoff boundary, and make resource reclamation depend on a durable, fenced plan choice. The general ideas of retention, conditional scheduling, checkpointing, coalescing and shared backup capacity all have substantial prior art. The [technical comparison](handoff-prior-art.md) identifies the most relevant challenges. No novelty or non-obviousness conclusion follows from the toy example.

A foundation model can suggest layouts and an investigation agent can search for cases that invalidate a recovery recipe. A separate verifier owns all eligibility decisions. Run exactly the same candidates through a conventional planner to isolate any contribution from agents. If the deterministic version wins, report that result.

## Next experiment and stopping criteria

**First gate.** Capture real recovery manifests from two semantically equivalent layouts with different physical partition boundaries and verified partial state. Prove each substitute by actually rebuilding the result from the permitted artifacts, including the state predecessor. Check whether the raw requirements are ever non-nested. If all relevant cases are nested or equivalent, close the capacity-sharing hypothesis for that workload.

**Second gate.** Under identical available bandwidth, memory, retention rights, storage geometry and verification cost, compare early whole-segment copying, source retention extension where permissible, exact per-range union, a conventional contingent scheduler with the same evidence, and the proposed joint boundary selection. Include the cost of creating, retaining and verifying substitutes. Rotate held-out arrival patterns, worker failures, deadline jitter, disjoint and nested histories, lost replies, stale owners, expiry during copy and concurrent proposals.

**Primary measurements.** For each policy report switches completed safely before expiry, requested and actual bytes including read amplification, peak temporary storage, live p99, restore duration, model and compiler expense, false rejections and every missing or duplicate range. Require zero observed unsafe outcomes. As a proposed research gate, seek at least 15% lower peak temporary storage or 15% fewer denied changes at matched safety and capacity, with no more than 5% steady p99 regression. Freeze one primary effect before new trials and report paired uncertainty. These are engineering decisions, not patent standards.

**Stop** if ordinary scheduling with the same evidence matches the candidate, storage granularity prevents the savings, or the safety margin consumes the shared capacity. The [ambiguous WAL and catalog findings](runtime-review.md) block using current receipts as production authority.

## Contribution and disclosure record

| Item | Recorded scope |
| --- | --- |
| User direction | Custom real-time and Delta processing, agent-native architecture, specialized swarms, MCP, memory, skills, continuous governance and patent-oriented validation |
| AI-assisted work in this phase | Proposed recovery mechanism, modeling assumptions, comparison searches, analysis scripts, draft and research gates |
| Human technical conception | Unconfirmed for the specific mechanism. Record each person's pre-existing and subsequent contributions separately with dated supporting evidence. |
| Public disclosures, offers, collaborators, employment agreements and desired countries | Unknown. Review with qualified patent counsel before external distribution. |
| Status | Local working records only. No filing, claim of priority, inventorship determination or rights opinion. |

For each proposed feature, preserve who first described the actual steps, when, what evidence supports the account, what changed after AI suggestions, and which alternatives were rejected. Do not infer inventorship from project ownership, funding, an objective, code authorship or approval of this text.

The [USPTO's revised AI inventorship guidance](https://www.uspto.gov/subscription-center/2025/revised-inventorship-guidance-ai-assisted-inventions) applies the ordinary inventorship standard and limits named inventors to natural persons. The [USPTO provisional application guidance](https://www.uspto.gov/patents/basics/apply/provisional-application) explains written-description requirements and the potential effect of pre-filing disclosures on foreign rights. Review timing and disclosure history with counsel now if a release or filing is contemplated. These experiments are research decisions, not a requirement to delay legal review.
