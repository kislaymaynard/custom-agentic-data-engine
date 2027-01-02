# Sprint 3 · Let available workers take the next shard

**Use a shared work queue as the baseline for the next distributed experiment.** In the final comparison, the queue beat round robin in all 18 paired rounds. It also beat an informed planner in 15 of 18. When the slower worker switched mid-job, the queue took a median **528 ms** and the informed planner took **1,257 ms**. The planner had committed most of the remaining work to the newly slowed worker.

This study ran **222 jobs** on two Linux worker VMs and a coordinator VM sharing one Mac. All 222 produced verified Delta outputs. This is evidence about a synthetic scan on this allocation. Real network contention, sustained streaming, independent physical machines and petabyte capacity remain open.

[Offline replay and lab guide](../deploy/sprint1/placement-lab.md) · [Validation record](../artifacts/empirical/validation-23/evidence.json) · [VM shutdown and removal](../artifacts/empirical/sprint-3-queue-01/teardown.log)

## What changed the decision

| Question | Observation | Decision |
| --- | --- | --- |
| Can we reuse measured costs? | In fixed conditions, six uses recovered the planning cost in all three uneven cases. | Test how quickly those estimates go stale. |
| Can this model pick a good allocation? | It picked round robin four times and added 1.48–7.27 seconds per decision. | Keep this model out of per-job placement. |
| Does refreshing measurements help? | Timing two useful shards beat frozen and lagged plans during frequent reversals. | Compare against workers taking one shard at a time. |
| Does that advantage survive the stronger comparison? | Sampling lost on charged total time in all three conditions. | Use the queue as the control. Keep sampling as a research comparator. |

### 1 · Stable conditions and a model advisor

[Plan](sprint-3-plan.md) · [Audit and individual times](../artifacts/empirical/sprint-3-guests-01/audit.json) · [Four recorded model exchanges](../artifacts/empirical/sprint-3-guests-01/decisions.json)

The [planner](../agentic_engine/placement.py) measured compute time and residual service time per worker. Residual time includes SSH, hashing, pacing, acknowledgements and scheduling. Each candidate estimated how long its slower worker would take. Stripe alternates shard IDs, CPU balances estimated compute, and joint balances compute plus residual time. Both selectors saw the same numerical estimates before the sweep. All three candidates ran in all six orders. A selector gets the time of its chosen candidate, so these are paired observations.

| Case | Stripe median | CPU median | Joint median | Joint wins vs stripe | Net saving for one use¹ | Net saving for six uses |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Uniform | 285 ms | 289 ms | 286 ms | 4/6 | −317 ms | −267 ms |
| Uneven compute | 486 ms | 395 ms | 397 ms | 5/6 | −241 ms | +64 ms |
| B paced | 1,011 ms | 1,724 ms | 475 ms | 6/6 | −61 ms | +2,634 ms |
| A paced and smaller frames | 1,493 ms | 2,191 ms | 477 ms | 6/6 | +310 ms | +5,345 ms |

¹ Median of paired savings less calibration and planning, charged once. The six-use column sums all paired savings and deducts those fees once. The difference of two medians can differ from the median paired difference. On uneven compute, one joint run lost by 59 ms. On uniform input there was no convincing gain. The A case changed two factors together, so it cannot isolate the effect of the frame limit.

The deterministic rule picked joint every time and got the lowest observed median in two cases. The [local advisor](../experiments/placement_advisor.py) used the installed `llama2-uncensored:latest`, with a pinned digest and one structured response per case. The first call took 7.27 s including 4.64 s of reported model load. Warm calls took 1.48–1.59 s. All returned valid choices. Stripe had the lowest median only on uniform input. The model always selected the first option in the schema. Four observations with a fixed option order cannot separate ordering effects from reasoning error. The advisor had no authority to change the worker budget, data, commands, or publication. Model choice was evaluated by replay against the measured candidates. No multi-agent coordination was tested.

### 2 · Conditions change between jobs

[Follow-up plan](sprint-3-reversal-plan.md) · [Sequence totals and allocations](../artifacts/empirical/sprint-3-reversal-01/audit.json)

Each six-job sequence paced B, B, A, A, B, A. Replay started with the original B-paced calibration. A prefix consists of two useful cheap shards, one on each worker. Their results count toward the output exactly once. The planner used their observed residual times to allocate the rest. It paid for a second SSH launch. Four rotations gave each policy each position once.

| Policy | Same slower worker² | Newly slower worker | Median six-job total including fees |
| --- | ---: | ---: | ---: |
| Stripe | 1,034 ms | 1,264 ms | 6.858 s |
| Original plan | 478 ms | 1,888 ms | 7.700 s |
| Previous job's measurements | 467 ms | 1,876 ms | 7.621 s |
| Two current shards | 712 ms | 728 ms | 4.968 s |

² Includes the initial job in the calibration state. Each per-job median covers 12 observations. The groups differ in which worker is paced. They describe this sequence and cannot isolate a causal effect of changing workers. Sampling won all four paired sequence totals against each comparator. With stable conditions, the previous job's information saved the time of another launch.

### 3 · Conditions change during a job

[Stronger control plan](sprint-3-queue-plan.md) · [All paired differences and allocations](../artifacts/empirical/sprint-3-queue-01/audit.json) · [Transport and dispatcher](../experiments/placement_queue.py)

We removed the extra launch for sampling. Each policy now uses one connection per worker per job. Both queue and sampling start with the same cheap shards. The queue advances whenever a worker returns a checked result. Sampling waits for both observations and locks in the remaining placement. Stripe retains its alternating IDs.

| Delay regime | Stripe | Current sample | Shared queue | Queue wins vs sample | Range of paired queue savings vs sample |
| --- | ---: | ---: | ---: | ---: | ---: |
| No added delay | 483 ms | 397 ms | 387 ms | 4/6 | −17 to +17 ms |
| B paced | 1,021 ms | 536 ms | 518 ms | 5/6 | −0.3 to +29 ms |
| B then A paced | 708 ms | 1,257 ms | 528 ms | 6/6 | +692 to +739 ms |

The switch occurred after 16 dispatches. Sampling assigned 27 of 32 shards to A in all six switched jobs. The queue assigned 14–15. Sampling's six-job totals exceeded queue by 0.617, 0.694 and 4.938 seconds respectively after the original 0.596 s calibration charge. Even before charging calibration the queue had a lower median in each condition. Unpaced differences were small and changed sign within pairs. The queue won against stripe in every pair, with minimum savings of 66, 489 and 157 ms in the respective regimes.

## What the checks cover

- **Input and work.** The coordinator held 32 generated 1 MiB shards, repeatedly using seed 101. Each worker counted a one-bin or 48-bin weighted byte histogram. Eight shards were costly except on uniform input. The 222 jobs moved 6.9375 GiB of repeated application payload, plus 48 MiB for calibration. Unique input was 32 MiB. This is coordinator-to-worker streaming over SSH. The [earlier worker-to-worker shuffle](sprint-2-results.md) was a different operator.
- **Resource controls.** Pacing added 40 ms per MiB on the specified sender path. Frame ceilings of 1 MiB or 64 KiB bounded one input frame, excluding buffers and Python overhead. First-sweep peak worker RSS reached 15.25 MiB. No OS memory exhaustion, network saturation or physical link speed was measured.
- **Timing.** The clock covers dispatch, worker startup, transfer, compute, output verification, merge, local Delta publication and readback. Source generation, reference preparation, VM setup, external audit and experiment orchestration are outside the job clock. Reported calibration and model costs are separate. The first job includes cold process effects. No runs were removed.
- **Verification.** The coordinator checked returned SHA-256 digests and totals against a separate histogram before writing the actual worker results. The Mac rechecked 1,569 exported guest files against manifests, regenerated each shard, tallied bytes with an independent loop, replayed placement, compared VM identities and NIC deltas, and inspected every active Delta file and commit count. Checksums detect accidental changes. They do not provide third-party attestation. [Tests](../tests/test_placement.py) inject false totals, modified telemetry, timeouts, bad memory limits, duplicate work and overlapping assignments.
- **Limits.** All three sweeps share one allocation. The follow-ups were designed after seeing earlier results. The recorded plans and digests are local records without independent timestamps. This does not establish confidence intervals across machines. The coordinator owns the queue, the source, verification and sink. A coordinator bottleneck, failure during a shard, malicious workers, concurrent clients and sustained backlog remain untested.

## Architecture and invention implications

Keep the [agent control plane](agent-native-architecture.md) responsible for proposing experiments and choosing among validated capabilities. Put verified worker availability in the dispatch loop. This result covers one bounded advisor and deterministic scheduling skills. It leaves model-generated plans, agent memory across missions and distributed governance open.

[SLearn](https://arxiv.org/abs/2108.10464) describes task sampling for job scheduling. [Scalable Loop Self-Scheduling Schemes](https://www.cs.utsa.edu/~atc/pub/C44.pdf) discusses assigning work to available workers. The measured effect does not support a novelty claim for either idea. The [separate recovery hypothesis](handoff-research.md) still needs a live test.

The next discriminating experiment would cap outstanding work by bytes, vary the number of independent physical workers and interrupt a worker after assignment. Compare queue throughput, coordinator saturation, tail latency, reassigned bytes and duplicate output against fixed partitions. Require the same checked output and explicit evidence of host placement before drawing scaling conclusions.
