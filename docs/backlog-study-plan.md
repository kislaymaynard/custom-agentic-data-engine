# Study plan for reading a backlog of Delta versions

December 31, 2026. Research only. The question arose during a review of the existing reader. This is a local design record written before measuring this experiment. The choice of problem and baselines is informed by the earlier results.

## Decision

When an operator already has a queue of specific historical cuts, should deterministic workers capture each cut separately, share one capture, or group nearby requests? A second question is whether a simpler cache already removes the benefit. This is a backlog with all requests present at time zero. It cannot measure live arrivals, cross-owner reads, publication, or autonomous planning.

Use a single immutable local append-only table per block. Version zero has no rows. Request **every** version 1 through 32 in order. Each request must deliver its own cursor, exact full snapshot and change range from the prior cursor. No skipped versions. All source files remain available and immutable throughout the block. Never combine tables, tenants or reader contracts. Require a full raw-fixture comparison and independent Delta reader at each cut. Reject any mismatched cursor, row or range. Exercise corrupt history and an incorrect predecessor separately, outside timing. A failed later capture must not authorize an earlier result from that failed capture.

## Comparators and objective

Use the existing reader without changing it. One group ending at version k reads through k and derives its requested earlier versions with the existing prefix operation. Check the previous cursor before each handoff. There is no cross-group cache unless specified. Include these policies in randomized order within every block.

| Policy | Rule |
| --- | --- |
| individual | Capture each version with the existing changes API |
| cached | Same, with an unbounded in-memory cache of encoded Parquet bytes for this immutable block only. Logs are always reread. Charge new bytes once and report resident cache bytes and repeated decoding |
| all | Capture the highest requested version once and derive every prefix |
| doubling | Group through the furthest cut whose cumulative Parquet size is at most twice the size of the first unserved prefix |
| constrained | Choose the minimum total Parquet bytes among contiguous groups meeting the work limit below |

For prefix i, write B[i] for encoded Parquet bytes from version 1 through i. Define the work limit as cumulative Parquet bytes fetched from the source by the time cut i is available, at most 4 × B[i]. This is a transparent research parameter related to doubling. It is **not a latency guarantee**. Charge JSON reads separately, including a planning pass over the log for the two size-aware plans. Only valid, positive-addition fixtures use this cost model. The reader still checks the files. Treat file sizes as hints for scheduling only.

The dynamic program starts at D[0] = 0. For endpoint k consider each preceding boundary j where D[j] + B[k] ≤ 4 × B[j+1]. Choose minimum D[j] + B[k], breaking ties by smaller j. Verify small cases against exhaustive enumeration. Report bound violations even for fast baselines. Optimality is limited to the stated fresh-capture action set. A cache, incremental metadata reader or external validator is outside that set.

## Measurements and rejection rules

- Five paired, previously unused seeds 1601–1605. For each, use 32 × 256 rows with 64 keys, signed values and per-row payloads. Compare uniform payload size with a late large append at version 25. Add a single-request control on the same tables with only version 32 requested from zero. No future-version information beyond the queue. Generate and check the independent reference outside timing. Run sequentially on one workstation with warm files.
- Measure source data/log bytes returned by the reader, files read, decoded rows, planning and service time through the first and final outputs. Keep all per-cut readiness times. Include cursor and range construction. Exclude independent post-run correctness checks and evidence writes. These are source-stage costs. Physical I/O, memory pressure, compute, orchestration, persistence and durable delivery need other measurements. Report medians and paired directions, with no significance or capacity inference.
- Reject a result on any incorrect cut. Reject the constrained planner if infeasible, above the limit, or more expensive in data bytes than feasible doubling. Record if caching matches or dominates it. A reduction against individual capture alone does not establish a technical contribution. Exercise a deliberately wrong cut and compare cases where sharing has no opportunity. Retain raw results, parameters, implementation hashes and any failures in fresh destinations.

The review also rechecks old measurements and separately reproduces two observed failure paths. Those observations precede this plan and are exploratory. No pre-registration, new runtime guarantee, agent benefit, filing or novelty is implied.
