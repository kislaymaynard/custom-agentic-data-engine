# Sprint 3 follow-up · When is placement memory stale?

Written after [the first sweep](../artifacts/empirical/sprint-3-guests-01/audit.json), before testing a reversal. The apparent gain relied on six uses of one calibration. The practical risk is that the slower worker changes before the next job. This separate test asks whether two useful input shards can refresh the decision cheaply enough. It is an exploratory extension, with no novelty claim.

## Fixed conditions and policies

Reuse the prior allocation, input, independent oracle, SSH channels, 1 MiB frame ceiling and [slow-b calibration](../artifacts/empirical/sprint-3-guests-01/cases/slow-b/calibration.json). Each sequence has six jobs. Inject 40 ms of delay per MiB on worker **B, B, A, A, B, A**, respectively. This is controlled inter-job drift. Only the sender sees the pacing configuration. Use four paired sequences, rotating the tuple (stripe, frozen, lag, prefix) by one position per sequence. Interleave policies within each job. Reset memory between sequences. Preserve all trials. Do not pool these results with the first sweep.

- Stripe alternates IDs for the whole job.
- Frozen uses the original joint plan unchanged.
- Lag uses the original joint plan for its first job. Later jobs replace each worker's residual by the median elapsed time minus compute time per shard on that worker in its own previous job. Compute estimates remain fixed.
- Prefix sends one cheap input shard to each worker (IDs 1 and 2), retains the results and uses each elapsed time minus compute as its residual for this job. Dispatch the remaining 30 shards once. Charge the additional SSH launch, barrier and planning. Use the same greedy joint assignment as lag, with both workers free at the barrier.

Preload the common source and reference. Measure from placement through verified publication. Charge the original calibration and planning once per six jobs for every informed policy, and zero to stripe. Include all other planning within the job. A prefix win requires lower total cost than **each** comparator in at least three of four paired sequences and no integrity failure. Report stable versus changed jobs separately, including losses. A changed job has a different paced worker from the preceding job. Job one starts in the calibration state. Treat each full sequence as one dependent comparison, without statistical inference.

Verify boots, bytes, digests, membership, ownership from the observations available at decision time, ordered timings, NIC coverage, all worker results and visible Delta values. Reject altered telemetry and reused prefix shards. Stop on failed validation and save failures. Limits include correlated tasks, synthetic pacing, one allocation, fixed probe IDs, case selection after the previous experiment and a fixed cost model. Neither physical scale nor continuous adaptation within a transfer is tested.
