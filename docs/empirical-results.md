# Empirical results: first custom-engine hypothesis

Date: December 30, 2026. These are actual local runs, not simulated performance estimates. They test a narrow scheduling rule, not the proposed full engine, a distributed deployment, or petabyte capacity. **The candidate did not demonstrate a consistent meaningful advantage over the independently adaptive policy.** Retaining this negative result is part of the invention evidence record.

## Evidence and reproducibility

| Evidence | Scope |
| --- | --- |
| [Validation record](../artifacts/empirical/validation-01/evidence.json) | 30 unit/regression tests and four bounded protocol-model runs; captured commands, output and source hashes |
| [Primary manifest](../artifacts/empirical/primary-01/manifest.json), [results](../artifacts/empirical/primary-01/summary.json) | 75 trials: five policies × three workloads × five seeds |
| [Replication manifest](../artifacts/empirical/replication-01/manifest.json), [results](../artifacts/empirical/replication-01/summary.json) | Identical 75-trial repeat, same code/configuration, no overlapping test job |
| [Checkpoint-delay manifest](../artifacts/empirical/checkpoint-tail-01/manifest.json), [results](../artifacts/empirical/checkpoint-tail-01/summary.json) | 25 state-heavy trials with an explicitly synthetic 40 ms delay at each checkpoint |
| [Recovery diagnostic](../artifacts/empirical/recovery-scaling-01.json) | Nine additional cases; retained history varies while replay suffix remains 128 records |
| [Smoke results](../artifacts/empirical/smoke-01/summary.json) | Two 512-record preflight trials, excluded from main comparisons |

The three matrices contain **175 trial executions and 1,433,600 event executions**. Repeated policies/seeds operate on repeated synthetic logical inputs; these are not that many distinct production events. Each matrix trial admitted, processed and published all 8,192 offered events. An independent Delta reader checked every original field in the final and recovered output snapshots; integer aggregate state matched the reference. No missing/duplicate output was observed in these checks. Final publication/checkpoint debt was zero.

Each matrix directory preserves individual trial metrics, compressed latency samples, configuration, runtime/package versions, and source hashes. Logical-work hashes match across policies within a workload/seed block. Temporary engine directories were deleted only after verification; the raw table files themselves are not archived. The manifests identify the exact code used; later documentation or new experiments do not retroactively belong to those runs.

Machine: macOS ARM64, eight logical CPUs, 16 GiB RAM, Python 3.12.4; PyArrow 27.0.0; deltalake 1.2.1 as validation reader. No Kafka, Spark or Flink runtime executed the workload. This is a shared workstation, not an isolated performance laboratory.

### Execution chronology and amendments

1. Paper/protocol review, candidate definition, and local [experiment plan](empirical-validation-plan.md).
2. Engine, policy, oracle and crash/model tests; two preflight trials. Measurement clarifications and a policy-test fixture correction preceded the full matrices. The correction changed the fixture to exceed the configured checkpoint threshold, not the candidate policy.
3. Primary 75-trial matrix. A validation job overlapped approximately its first three seconds. This contamination is disclosed rather than deleting unfavorable results.
4. Identical 75-trial replication after the validation job finished. This is same-machine repeatability, not independent replication. Main detailed comparisons below use this cleaner repeat, with primary means also reported.
5. Optional checkpoint-delay stress, specified before the primary run, executed subsequently.
6. Recovery-history diagnostic added after observing recovery costs. It is exploratory, not preregistered confirmation.

No policy was tuned between the primary and replication matrices. This is a local source-hashed record, not independently witnessed preregistration or proof of research priority.

## What the measurements mean

- **Publication p99:** per-trial 99th percentile from scheduled open-loop arrival to successful publication return. The tables average those five trial p99s, not pooled event percentiles. The independent reader checks final snapshots; it does not continuously poll each event's visibility.
- **Accounted write bytes:** encoded WAL, checkpoint and commit bytes plus produced Parquet sizes, including initialization/final checkpoint. This is not device/NAND I/O. Read I/O, filesystem write amplification, storage maintenance and compaction are not measured.
- **Warm recovery:** same-process reopen/replay from a coherent directory copy before the final checkpoint. Includes retained-WAL and committed-output verification. Excludes failure detection, process/interpreter startup, copy creation, cold cache and remote storage. It is not production RTO.
- **Targets:** 200 ms publication p99 and 50 ms warm recovery are laboratory choices, not user SLAs. A mean below a target does not imply every trial passed. Counts below preserve individual failures.
- **Load:** 8,192 records offered over 1.2 seconds, 64-record durable ingress groups, bounded unprocessed admission queue. Upstream waiting is included in latency. This finite microbenchmark does not establish sustainable throughput or backlog stability.

## Replication: every workload and policy

Values are five-trial means. Bytes are rounded to the nearest byte; latency/recovery are milliseconds. Pass columns count trials meeting the laboratory target, out of five.

| Workload | Policy | Publication p99 ms | Write bytes | Warm recovery ms | Freshness passes | Recovery passes |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| steady | fixed-small | 44.09 | 2,066,718 | 41.23 | 5 | 5 |
| steady | fixed-balanced | 105.86 | 1,915,941 | 45.56 | 5 | 5 |
| steady | fixed-large | 199.84 | 1,877,456 | 46.58 | 3 | 4 |
| steady | independent | 108.45 | 1,913,333 | 46.46 | 5 | 4 |
| steady | joint | 108.00 | 1,913,248 | 45.50 | 5 | 5 |
| bursty | fixed-small | 51.22 | 2,911,828 | 46.84 | 5 | 4 |
| bursty | fixed-balanced | 100.67 | 2,747,933 | 48.06 | 5 | 4 |
| bursty | fixed-large | 187.77 | 2,717,691 | 50.35 | 5 | 2 |
| bursty | independent | 45.10 | 2,735,607 | 49.80 | 5 | 2 |
| bursty | joint | 43.57 | 2,735,225 | 51.40 | 5 | 1 |
| state-heavy | fixed-small | 46.53 | 3,661,953 | 49.91 | 5 | 2 |
| state-heavy | fixed-balanced | 104.78 | 3,145,355 | 51.93 | 5 | 0 |
| state-heavy | fixed-large | 198.88 | 3,047,969 | 51.43 | 3 | 1 |
| state-heavy | independent | 108.66 | 3,171,157 | 52.32 | 5 | 0 |
| state-heavy | joint | 109.27 | 3,167,707 | 52.42 | 5 | 0 |

### Primary matrix, retained for comparison

Same units/order as above; full raw values and pass counts are in its linked summary.

| Workload | Policy | Publication p99 ms | Write bytes | Warm recovery ms |
| --- | --- | ---: | ---: | ---: |
| steady | fixed-small | 48.64 | 2,066,719 | 41.47 |
| steady | fixed-balanced | 114.51 | 1,915,243 | 46.19 |
| steady | fixed-large | 198.66 | 1,877,593 | 46.25 |
| steady | independent | 111.20 | 1,913,322 | 44.06 |
| steady | joint | 111.55 | 1,913,297 | 46.45 |
| bursty | fixed-small | 50.79 | 2,911,977 | 45.76 |
| bursty | fixed-balanced | 107.52 | 2,746,507 | 51.19 |
| bursty | fixed-large | 190.64 | 2,717,718 | 49.25 |
| bursty | independent | 47.20 | 2,735,607 | 48.55 |
| bursty | joint | 47.31 | 2,735,226 | 51.74 |
| state-heavy | fixed-small | 46.41 | 3,661,956 | 48.98 |
| state-heavy | fixed-balanced | 114.37 | 3,145,743 | 52.07 |
| state-heavy | fixed-large | 208.82 | 3,047,067 | 51.71 |
| state-heavy | independent | 116.42 | 3,171,873 | 52.83 |
| state-heavy | joint | 113.73 | 3,170,616 | 52.58 |

### Paired comparison against independent adaptation

Replication joint-minus-independent differences, paired by seed. Negative means lower cost/latency. Intervals are exploratory 95% Student-t intervals over five differences, assuming approximate normality; comparisons are not multiplicity-corrected. They are not a broad significance or equivalence claim.

| Workload | p99 difference ms [95% interval] | Byte difference [95% interval] |
| --- | ---: | ---: |
| steady | -0.45 [-4.03, 3.13] | -85 [-129, -42] |
| bursty | -1.54 [-3.69, 0.61] | -382 [-447, -317] |
| state-heavy | +0.61 [-0.70, 1.92] | -3,450 [-3,462, -3,439] |

Every p99 interval crosses zero. Byte savings are approximately 0.0045%, 0.014% and 0.109%, respectively; this does not demonstrate a practically important general advantage. On state-heavy data the joint policy is also slower than fixed-balanced by 4.50 ms [2.25, 6.74] and writes approximately 0.71% more bytes. Both fail the warm-recovery target in all five trials. Choosing only fixed-small as a comparison would conceal stronger alternatives.

## Controlled checkpoint-delay stress

These 25 trials add **40 ms of artificial delay per checkpoint**, in addition to actual I/O. They do not represent observed remote-storage latency or a measured failure distribution.

| State-heavy policy | Publication p99 ms | Write bytes | Warm recovery ms | Freshness passes / 5 | Recovery passes / 5 |
| --- | ---: | ---: | ---: | ---: | ---: |
| fixed-small | 92.77 | 3,661,950 | 47.71 | 5 | 4 |
| fixed-balanced | 149.69 | 3,141,087 | 52.32 | 5 | 0 |
| fixed-large | 196.90 | 3,048,714 | 50.73 | 4 | 2 |
| independent | 155.71 | 3,171,157 | 50.08 | 5 | 2 |
| joint | 152.19 | 3,171,342 | 50.07 | 5 | 3 |

Paired joint-minus-independent p99 is -3.51 ms [-8.32, 1.29], again crossing zero. Bytes increase by 186 [173, 198]. This stress case does not rescue a robust performance-improvement claim.

## Recovery-history diagnostic

Three seeds per size; 257 aggregate keys and **128 replay records at every size**. Every case passes full output and state checks.

| Retained records | Mean warm reopen/replay ms |
| ---: | ---: |
| 1,024 | 4.86 |
| 8,192 | 33.60 |
| 32,768 | 135.98 |

Thirty-two times the retained history costs approximately 28 times the warm startup time despite a constant replay suffix. This is consistent with the implementation's full WAL/output-history validation, not an isolated causal profile of each component. A replay-count-only recovery proxy is inadequate here. Persistent manifests, selective validation, reclamation and bounded state/history must be addressed before a PB-scale design is credible; weakening validation without preserving integrity would not be an acceptable fix.

## Correctness evidence and boundaries

The 30 tests include twelve engine tests, nine abstract-model tests, five benchmark/oracle tests and four policy tests. Engine subprocesses exit in WAL, initial-creation, checkpoint and Delta-publication windows, including an ambiguous completed commit. Additional checks cover corruption, negative deltas, history, ownership locking and full-field oracle failures.

For three events and at most two crashes, the correct abstract protocol exhausts **7,892 states and 43,470 transitions**, checking 7,892 healthy drains, 15,132 stale requests, 2,988 reclamation states and 1,864 ambiguous-commit states. Deliberately broken protocols produce counterexamples for changed transaction identity after ambiguous commit, treating staged data as committed, and missing ownership fencing. See the captured model outputs in the validation directory for bounds and witnesses.

The model assumes atomic durable transitions and idealized fencing/reclamation. The local engine does not implement its distributed ownership or garbage-collection mechanisms. This is not a refinement proof, distributed-consensus proof or unrestricted exactly-once guarantee. Actual tests cover local process exits under the filesystem assumptions; not power loss, arbitrary media corruption, network partitions or external table writers. Producer retries require durable-prefix reconciliation and are not transparently idempotent.

## What to change next

1. **Do not promote the current scheduling rule to a proven invention.** Compare any replacement against equally tuned multivariable controls informed by Demeter and readiness-based publication informed by Napa, as documented in the [prior-art review](prior-art-search.md).
2. Separate recovery-history cost from replay cost and test cold/object-store storage. The current fully resident WAL and aggregate dictionary are unbounded.
3. Exercise the batch-size dimension properly: ingress groups keep actual mean execution batches around 63–66 records across replication policies despite limits of 128–1,024. This experiment mainly probes publication/checkpoint timing, not the full batching cost surface.
4. Add long steady-load runs, admission/backpressure accounting, maintenance, state migration, skew, distributed failure and independent reproduction before extrapolating throughput or cost. Scale storage, computation and coordination independently.
5. Evaluate the agentic rethink as a new hypothesis with explicit contracts, scoped memories, versioned skills and a deterministic publication authority. Neither role labels nor MCP provide a technical novelty or correctness result by themselves. Keep new evidence distinct from these runs.

The [invention evidence record](invention-evidence-record.md) distinguishes these supported observations from untested capacity, novelty, inventorship and patentability statements.
