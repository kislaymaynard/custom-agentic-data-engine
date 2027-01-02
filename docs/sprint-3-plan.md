# Sprint 3 · Can a planner earn its cost?

**S3.1** Determine whether measured service times improve placement over round robin in a bounded two-worker scan. **S3.2** Determine whether one local model call adds value over the deterministic minimum predicted completion time. This extends [Sprint 2](sprint-2-results.md) with a different operator. Results will apply to this experiment alone.

## Motivation

[Skew and variance](https://arxiv.org/abs/1610.05121) motivates separating record frequency from processing cost. [DynDL](https://www.mdpi.com/2076-3417/8/11/2216) considers transfer cost in scheduling. [Decima](https://arxiv.org/abs/1810.01963) studies learning from workload outcomes. These are prior art. Here we test how a constrained general-purpose model uses fresh measurements without training it. No claim of patent novelty follows.

## Frozen protocol

One Linux coordinator and two Linux workers on one Mac. The coordinator streams 32 deterministic 1 MiB shards over two live SSH channels. Each shard contributes one weighted prefix histogram total. The worker counts each byte value in the requested prefix separately. Cheap shards use one bin, costly shards use 48. Shard IDs determine cost independently of size. Reuse identical bytes across plans. Use seed 101. Prepare the source in RAM before timing.

| Case in execution order | Bins | Added sender delay per MiB | Live input frame ceiling |
| --- | --- | --- | --- |
| uniform | 1 | none | 1 MiB each |
| compute | 48 for every fourth shard starting at 0, otherwise 1 | none | 1 MiB each |
| slow-b | as compute | B 40 ms | 1 MiB each |
| tight-a | as compute | A 40 ms | A 64 KiB, B 1 MiB |

Delay is deliberate pacing. Frame ceilings apply to retained application input. Neither is evidence of organic congestion or exhausted RAM. Measure process peak RSS separately. No physical-host or PB inference.

1. For each case measure three cheap and three costly transfers per worker. Use medians of worker compute time by class and residual elapsed time across classes. The latter includes pacing, acknowledgement, hashing and scheduling. Collect all calibrations before model decisions. Bind memory to the profile, boots and observations. Freeze decisions before timing. Do not refit during the sweep.
2. Stripe alternates IDs. CPU and joint plans assign most expensive shards first, choosing the worker with lower projected finish time. CPU counts measured compute alone. Joint adds residual time. Score each candidate by its predicted slower worker under the full model. The deterministic planner picks the minimum. The model sees only the same candidate estimates and resource summaries, with one constrained choice and a 30 s budget per case. Invalid or late output falls back to the deterministic plan. Record raw responses, failures, load and elapsed time. See [structured outputs](https://docs.ollama.com/capabilities/structured-outputs).
3. Run all six permutations of the three candidates in lexicographic permutation order of the tuple (stripe, cpu, joint) for each case. Each candidate occupies each position twice. One paired round is one comparison unit. The two selectors share the run of a chosen candidate. No duplicated independent observations. Capture worker time, bytes, frame peak and end-to-end time from launch through verified coordinator Delta commit. Record calibration and planning separately. No dropped outliers. Retain failed attempts separately and stop on integrity failures.
4. Check per-shard membership, worker boot, transmitted and received digests, bytes, and totals against a separate single-pass histogram. Merge worker results, then verify visible Delta rows and one data commit. Require NIC deltas covering the transferred inputs. Recheck on the host. Deliberately violate frame limits, corrupt totals, substitute decisions and feed the model invalid output in tests.

## Decision rules

Report all paired differences, median and range. Compare each selector's paired savings over stripe and the model's savings over the deterministic selector. For single-use estimates charge each informed selector the full probe and planning cost, plus model latency when applicable. Also report the observed six-use total charging each fee once. Stripe pays no calibration. Keep a more expensive selector for further testing only if it wins at least five of six rounds before fees and has a lower six-use total in at least two of the three heterogeneous cases, with no integrity failure. Apply the same rule to model versus deterministic. No significance claim from dependent repeats on one allocation. Publish negative findings and costs. A successful result still requires workload holdouts, changes during execution, multiple independent machines and repeated allocations.
