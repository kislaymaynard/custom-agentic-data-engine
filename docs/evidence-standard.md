# Evidence standard for every research stage

**A result is supported only for the workload, system, failure conditions and metric that the evidence actually covers.** A task can finish while its hypothesis remains open or is rejected. State both outcomes separately. [Current claim register](#current-claim-register) · [First audit under this standard](evidence-audit.md)

## How a conclusion earns support

1. **Before testing**, give the claim an ID. Specify the decision it affects, assumptions, falsifier, comparator, metrics, practical effect threshold, safety limits, workload, repetitions and stopping rule. Freeze these in a dated plan. Label changes made after seeing results as follow-up work.
2. **During testing**, preserve input identities, environment, source versions, configuration, order, seeds, raw samples and all errors. Compare under equal input, compute, verification and durability obligations. Account for model calls, failures, retries, queued work and exclusions. Use fresh paths and retain negative results.
3. **Before promotion**, validate the output with a separately implemented check or a known reference. Include a deliberately broken control that the check must reject. Recompute the metric from raw data. Identify assumptions the check shares with the implementation.
4. **For performance claims**, define the independent experimental unit, justify the number of observations, randomize or counterbalance paired trials, report absolute metrics, variation and tail behavior. Use a suitable uncertainty interval at the independent-unit level for comparative claims. If independence, coverage or power is insufficient, keep the result descriptive. Repeating rows or reusing a trace does not create independent experiments.
5. **For replication**, distinguish rerunning a script, independently recomputing a result, repeating a measurement and reproducing it on a different host or by a different team. Require a held-out workload and an independent repeat before generalizing. Document any disagreement and reopen the claim when its code, data, contract, hardware or failure model changes materially.
6. **At each decision**, record the strongest supported statement, counterevidence, scope, next test and whether dependent work can proceed. A failed correctness or recovery requirement blocks the affected release. An inconclusive experiment permits further investigation. Archive a snapshot of the evidence used for each consequential decision.

## Requirements by stage

| Stage | Evidence needed for a positive conclusion | What prevents advancement |
| --- | --- | --- |
| Problem and assumptions | Reproduce the problem on representative input. Measure important constants where they are consumed. | An estimate is being used as a production limit. |
| Architecture and design | Exercise concrete scenarios and boundaries with a model or prototype. Test counterexamples, operator availability and resource feasibility. | A diagram or a simulation is the only basis for claiming live operation. |
| Algorithm | Compare against an independently calculated oracle and the strongest simple comparator with matching information. Record bounds and broken controls. | A proposed novelty ties a simpler method or relies on future knowledge. |
| Implementation | Verify the pinned build, full outputs, invariants, malformed inputs and failure paths. Preserve the failing regression before fixing it. | Known corruption, contradictory provenance or an untested critical path. |
| Agent decisions | Compare deterministic, single-model and swarm policies on unseen missions under identical limits. Measure errors, cost, latency and denied actions. | A scripted host, cherry-picked task or model self-evaluation supplies the only evidence. |
| Governance and recovery | Inject stale permissions, conflicting attempts, network partitions, resource cuts, lost acknowledgements and storage failures. Reconcile visible effects. | Uncertain ownership or recovery, omitted crashes or hidden queues. |
| Capacity and rollout | Measure sustained arrivals, publication, backlog, state growth and recovery on the target topology. Include cold and warm conditions and adverse skew. | Extrapolating from a single node or from a rate-limited replay. |
| Invention research | Map concrete steps to the closest references, compare an equally informed alternative, preserve human contributions and identify the tested technical effect. | Empirical success alone cannot settle novelty, inventorship or patentability. Track professional review separately. |

## Current claim register

January 1, 2027. This is a scoped inventory. Historical entries refer to their original evidence. The [new audit](evidence-audit.md) rechecked the handoff arithmetic, recorded histories and transfer assumption. Other entries remain historical or open.

| ID | Current finding and evidence | Status and next decision |
| --- | --- | --- |
| F1 | [Six 10 GB local scans](weather-10gb-results.md) matched the reference. | **Measured locally.** Few repetitions. Keep speedups descriptive. |
| F2 | [Two paced 100 GB runs](weather-100gb-results.md) on ten repeats of one sample recovered a lost reader with a surviving writer. | **Measured locally.** No general throughput, worker fleet or writer failover claim. |
| F3 | [MCP tool calls and receipts](agentic-fabric.md), [local crash probes](control-recovery-results.md) and [narrow Delta reads](delta-source-results.md) have separate integration evidence. | **Measured for these interfaces.** No integrated autonomous processing claim. |
| F4 | [The runtime review](runtime-review.md) reproduced an ambiguous log retry and mutable catalog provenance. | **Release blocked on these paths.** Require negative regressions and successful repair tests before use as publication authority. |
| H1 | [All 144 modeled cases](evidence-audit.md) matched independent calculations. The range planner tied ordinary merging. | **Modeled.** Drop the claimed range-planning advantage under these costs. |
| H2 | [44,448 bounded cases](evidence-audit.md) reproduced the timing-dependent result. | **Modeled.** The 2,156 favorable cases are counts, with no production prevalence estimate. |
| H3 | [The 252 ms end-to-end allowance](evidence-audit.md) failed in 99 of 100 measured trials. | **Rejected for this host and procedure.** Recalibrate under load before scheduling real expiry. |
| H4 | [No crossing recovery requirements](evidence-audit.md) appeared under the current prefix layout. | **Unsupported for this layout.** Require two real legal recovery plans with different independently restorable coverage before claiming savings. |
| A1 | [Foundation-model coordination, skills and continuous governance](agent-native-architecture.md) are design proposals. | **Open.** Run the matched offline comparison and policy-failure tests first. |
| S0 | [Local scale audit](scale-audit-results.md) found 48.37% of the sample rows under a single key. Four-worker placement would send 51.87% to one reducer under the stated rule. | **Measured sample and offline counts.** Compare raw exchange and local combination on real workers. No network measurement. |
| S1 | [Distributed execution, scaling and petabyte service](distributed-validation-plan.md). | **Open.** Require verified host placement, real exchange and independent output checks before testing speedup. Define the target and demonstrate the full workload before claiming capacity. |
| P1 | [Patent research](handoff-research.md) includes a technical hypothesis, targeted prior-art review and model checks. | **Open.** No demonstrated live benefit, filing or patentability conclusion. |

## Required record for the next decision

Copy this block into the next study plan. Link it from the register and fill in the observations after the run.

```text
Claim ID, statement and scope
Decision and dependencies
Unverified inputs and how to measure them
Comparator, independent oracle and deliberately broken control
Inputs, environment, seeds, ordering and independent unit
Success, rejection and stopping rules fixed before testing
Raw evidence, commands, source identities and exclusions
Observed metrics, uncertainty, failures and counterexamples
Replication level and limits
Verdict, blocked conclusions and next test
```

Run the tests and preserve the evidence in a fresh directory with `python -m experiments.validate --output artifacts/empirical/validation-new` in the locked environment with validation and agentic extras. The tests check specific recorded assertions. The full scientific review also requires assessing experimental design, representativeness and the scope of each conclusion.
