# Empirical validation plan

Stage: initial local evidence, preceding distributed implementation. Written before benchmark results are inspected. Each run records the exact plan/code/configuration hashes; this is a local reproducibility record, not independently witnessed preregistration or proof of patent priority.

## Question and limits

Does a narrow deadline-aware joint scheduling policy improve physical write cost or p99 source-arrival-to-Delta visibility over fixed policies and an independently adaptive policy? All policies use the same custom integer-aggregate engine, durability calls, input, admission rules, and Delta writer. No Kafka, Spark, Flink, or external execution framework runs the workload. PyArrow is a file-format library; delta-rs/deltalake is used only as an independent output-validation oracle.

This experiment tests a scheduling slice of the proposal. It does not implement the full multivariable optimizer, distributed consensus, remote state, network shuffle, automatic elasticity, general SQL, or universal Delta compatibility. Results cannot establish petabyte capacity or patentability.

## Policies frozen for the initial run

| Policy | Execution | Checkpoint | Publication |
| --- | --- | --- | --- |
| fixed-small | Up to 128 rows | Every 512 processed rows | 256 pending rows or 40 ms |
| fixed-balanced | Up to 512 rows | Every 2,048 processed rows | 1,024 pending rows or 80 ms |
| fixed-large | Up to 1,024 rows | Every 4,096 processed rows | 4,096 pending rows or 160 ms |
| independent | Batch target based on observed processing cost | Replay budget from a fixed per-record recovery estimate | Pending rows or half the visibility budget |
| joint | Same estimates, with batch bounded by replay/deadline headroom | Same replay target | Publish before an anticipated checkpoint consumes visibility slack |

The fixed policies provide a sensitivity grid, not an exhaustive optimal baseline. The independent policy gives checkpoint precedence; the candidate changes precedence when visibility is threatened and caps execution batches at the replay boundary. These policy definitions are explicit limitations on the mechanism being tested. An observed gain cannot be attributed to an unimplemented general joint optimizer.

The initial visibility target is 200 ms and recovery target 50 ms, chosen as laboratory parameters rather than user requirements. Recovery prediction uses 10 microseconds/record with a safety factor and a 4,096-record cap; it is deliberately a proxy, not a calibrated RTO guarantee. Actual warm recovery is measured separately. A future experiment must calibrate and validate the model on held-out states and cold storage.

## Work and measurement

- Five predefined seeds: 101, 202, 303, 404, 505. Randomize policy order inside each workload/seed block. Each trial runs in a fresh subprocess and local temporary directory.
- Three synthetic workloads: uniform keyed updates; 5x bursts with a hot key and variable payload; high-cardinality state. Each has 8,192 integer deltas offered over 1.2 seconds by a fixed open-loop schedule.
- Append fixed groups of 64 records with real WAL persistence. Bound unprocessed admitted input at 4,096 records; upstream waiting remains part of latency from scheduled arrival. Do not drop overloaded records or hide waiting by resetting their timestamps.
- Execute keyed integer sums and append original change rows to actual Parquet files and a minimal Delta transaction log. Verify every output row independently with deltalake and compare state with a reference calculation.
- All offered records must be admitted, processed and published; include final checkpoint persistence. Record pending publication/checkpoint debt. There is no compaction subsystem in this slice, so do not compare it with a maintained production lake.
- Record per-record ACK/publication-completion samples, p50/p95/p99, operation bytes/files/fsync calls, state and output correctness, queue peaks, and peak process RSS before and after verification. The visibility proxy ends at successful `publish()` return; independent readers validate final snapshots rather than polling every event. Recovery is a same-process, warm-cache engine reopen/replay from a coherent local copy at the pre-final-checkpoint cut. It includes full retained WAL/output-history verification, state reconstruction, and reconciliation, but excludes interpreter startup, failure detection and copy creation. Actual process-crash correctness tests are separate.
- Optional checkpoint-delay injection is explicitly synthetic and recorded in the run manifest. The primary run uses no injected delay.

The byte metric accounts for encoded WAL/checkpoint/commit bytes and produced Parquet file sizes, including table initialization and final checkpointing. It excludes filesystem/device write amplification and is not NAND traffic; total read I/O is not instrumented. The input-byte denominator counts 32 bytes of integer fields plus UTF-8 payload; JSON log encoding overhead is therefore included in amplification. Generation, verification, directory copying and the recovery probe are excluded from normal-work wall time and reported separately where applicable. Kernel caches, APFS, fsync semantics, Python overhead and shared-desktop noise are limitations. Syscall persistence and process-exit tests do not demonstrate survival of total power loss.

## Analysis and rejection criteria

Preserve raw trial metrics and compressed latency samples. Report every workload/policy, including regressions and budget failures. Compare joint-minus-baseline paired differences by seed, with exploratory 95% Student-t intervals and their approximate-normality assumption. Five local repeats and uncorrected multiple comparisons are insufficient for a broad significance claim.

Do not claim improvement merely by beating fixed-small if another feasible fixed policy or the independent policy performs as well. A policy missing the freshness/recovery target cannot be declared a constrained-cost winner based only on fewer writes. Report all results even if the candidate loses. The general hypothesis remains unvalidated if this experiment shows no consistent advantage.

## Correctness evidence

Combine actual filesystem/process-crash tests with a bounded explicit state-machine exploration. Include ambiguous output commits, checkpoints older than publication, orphaned data files, gaps/duplicates, and replayed negative deltas. The model must detect deliberately broken protocols, and its idealized atomic-storage assumptions and finite bounds must be reported alongside explored state counts.

## Next evidence required

Wider independently tuned baselines; held-out workload/state calibration; stronger memory and retention bounds; cold-cache and remote-object-store tests; multiple machines and failures; long maintenance-enabled runs; independent reproduction. A technical element-to-prior-art review and a human contribution record are separate from performance validation.
