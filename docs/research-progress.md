# Building a custom streaming and Delta engine

**Research through Sprint 4 · January 2, 2027**

[Implementation snapshot](https://github.com/kislaymaynard/custom-agentic-data-engine/tree/638afb63c76c09c84b82d5c0fd0d8228ae50567a) · [Evidence register](evidence-standard.md) · [Reproduction guides](#how-to-check-the-results)

We set out to process live data and historical Delta tables with a custom engine, and to find out where AI agents improve the result. The clearest finding so far is about **when to assign work**. Giving each available worker one more piece of data let the engine respond to changing conditions. Recording each assignment also limited how much work had to be repeated after a failure.

The experiments support keeping a shared queue and a durable record of completed work. They also put limits on what we can claim. A local weather replay sustained the offered rate of 640 MB/s to within 0.1%, yet some blocks waited more than ten seconds for publication. The virtual machines used for distributed tests shared one Mac. **Sustained low latency, independent-host scaling and petabyte capacity remain open questions.**

## What exists today

The project implements its own scheduling, coordination and recovery logic without Spark or Kafka. It uses libraries for specific jobs, including PyArrow for Parquet and SQLite for local state. Three prototypes answer different questions. Each has its own experiments and verification path.

| Capability | Implementation | Evidence and boundary |
| --- | --- | --- |
| Process incoming records | A [durable engine](../custom_engine/engine.py) logs accepted input, checkpoints progress and publishes summaries to Delta. A [native weather parser](../custom_engine/weather_kernel.cpp) handles the benchmark records. | [Weather studies](weather-100gb-results.md) tested local files and scheduled arrivals. A continuously running external producer remains untested. |
| Read an existing Delta table | The [Delta reader](../custom_engine/delta_source.py) pins a table version and checks file identities before resuming from a saved position. | [15 snapshots and 12 append ranges](delta-source-results.md) matched the reference. The contract covers local append-only tables. Updates, deletes and general change feeds are outside it. |
| Direct jobs through agent tools | A [Model Context Protocol server](../agentic_engine/mcp_server.py) exposes six tools for inspecting data and skills, proposing jobs, querying memory, executing and retrieving evidence. | A [scripted client](../artifacts/empirical/mcp-bridge-01/evidence.json) ran 16 tasks over 16,384 rows with two workers. A restart preserved the receipt and scoped observation. Autonomous agent teams remain a [design proposal](agent-native-architecture.md). |

The [agent design](agentic-fabric.md) separates proposals from permission to execute. A skill identifies the operator, instructions and limits. Stored observations can inform future proposals. The runtime checks the proposed work against the approved input and skill. Bulk data stays with the workers. The VM recovery experiments below exercised deterministic scheduling separately from the local MCP bridge.

## What the data tests showed

We encoded the same NOAA weather records as fixed-width text and JSON. Six [10 GB scans](weather-10gb-results.md) checked input bytes and per-element statistics. To study backlog, each [100 GB replay](weather-100gb-results.md) repeated the corresponding 10 GB sample ten times, reduced the reader budget by 75% and later interrupted one worker. Each format produced 101,090 checked summaries with the same output digest.

| Measurement | TXT | JSON |
| --- | ---: | ---: |
| 10 GB scan, four readers, median of two runs | 9.46 s | 10.97 s |
| 100 GB replay, one run per format | 639.70 MB/s | 639.65 MB/s |
| Time from scheduled release to publication, median | 433 ms | 494 ms |
| Time from scheduled release to publication, 95th percentile | 6.57 s | 10.40 s |
| Time to catch up after the reader budget was restored | 13.63 s | 26.11 s |

The replay limited input to 640 MB/s. Both runs caught up, but the average rate hides the backlog during the memory cut. A production target needs both a sustained input rate and a deadline for when a reader can see a result. These tests timed the return of the Delta commit for each block. They did not measure how soon an external reader saw each record.

## How four sprints changed the design

### 1. Prove recovery, then measure what crossed the network

[Local fault tests](sprint-1-results.md) exposed two problems. An ambiguous write could leave the engine unable to reopen, and a mutable catalog entry could change the source version reported on retry. We repaired both paths and reran the failing cases.

In the [three-VM pilot](sprint-1-vm-results.md), a single worker, a healthy pair and a pair interrupted by a VM shutdown all produced the same 64 totals from 62.5 million records. Recovery recomputed the whole input. Early aggregation reduced the healthy exchange to just 2,040 application bytes. That left an important question unanswered. How would placement behave when full records had to move?

### 2. Balance work under uneven key frequencies

The [shuffle experiment](sprint-2-results.md) moved records before aggregation. The largest jobs transferred 1 GiB from 2 GiB of generated input. With a stable dominant key, the busier worker received 87.50% of rows under fixed key routing. Splitting only recently frequent keys lowered its average share to 50.49%. Splitting every key reached 50.00%.

All 24 comparison jobs passed verification. Better row balance produced no consistent time saving. The next experiment varied the processing cost of equally sized shards, or units of work, and the time to send them.

### 3. Give available workers the next shard

The [placement study](sprint-3-results.md) ran 222 verified jobs using repeated 32 MiB inputs. A deterministic planner that used measured compute and transfer costs recovered its setup cost over six jobs in all three uneven workloads. One local model, choosing from the same three plans, selected round robin four times and added 1.48–7.27 seconds per choice. Four decisions with a fixed option order leave the reason for that behavior unresolved.

Sampling the first two shards helped when the slower worker changed **between jobs**. A stronger comparison tested a change **during a job**. The sender added 40 ms per MiB to worker B for the first 16 assignments, then to A. Each policy ran six times.

| Policy | Median time through verified publication | What happened |
| --- | ---: | --- |
| Initial sample | 1,257 ms | The planner assigned 27 of 32 shards to A, which slowed halfway through. |
| Round robin | 708 ms | Each worker received 16 shards regardless of completion time. |
| Shared queue | **528 ms** | Each worker requested more work when free. A received 14 or 15 shards. |

The [queue comparison](../artifacts/empirical/sprint-3-queue-01/audit.json) favored the queue over round robin in all 18 paired trials across three conditions. We kept the queue as the baseline. The delay was imposed by the sender, so the experiment tells us how the scheduler responded to a known change. Natural network congestion remains unmeasured.

### 4. Recover only unfinished assignments

The [shard ledger](../agentic_engine/shard_ledger.py) records who owns each shard and which attempt may return a result. Each of two workers can hold one 1 MiB assignment. The coordinator checks the result before accepting it. A restart issues new tickets for unfinished work and refuses results from retired attempts.

One [recorded coordinator exit](../artifacts/empirical/sprint-4-guests-02/recovery/0-queue-restart/boundary.json) illustrates the difference between work remaining and work repeated.

```text
32 shards at the moment the coordinator stopped
├──  7 accepted      → keep the saved results
├──  2 in flight     → reassign shards 4 and 8 with new tickets
└── 23 still queued  → assign for the first time

After restart, workers completed 25 shards. Only two were retries.
```

[Two sweeps](sprint-4-results.md) verified 112 jobs, including 80 fault injections. Every job produced 32 checked rows in one Delta data commit. The figures below count bytes authorized for another attempt. A killed process may have received only part of its input.

| Failure | Additional work assigned per job |
| --- | ---: |
| Worker exits during transfer, exits after computing, or returns a result after revocation | 1 MiB |
| Coordinator exits with two assignments outstanding | 2 MiB |
| Coordinator exits after the data commit and before acknowledgement | 0 MiB |

In the [observer repeat](../artifacts/empirical/sprint-4-guests-02/audit.json), all eight already committed tables were readable before restart. The transaction logs and Parquet files retained identical hashes afterward. Recovery depended on the original source and coordinator disk surviving. The supervisor knew where failures were injected.

## Which research ideas survived?

The [first scheduling hypothesis](empirical-results.md) did not consistently beat its simpler adaptive comparator. [Reusing verified intermediate results](reuse-results.md) saved repeated computation, while more elaborate bookkeeping showed no consistent total-time advantage. These results are why each new policy faces a simple baseline with equivalent output checks.

The [invention research](handoff-research.md) asks whether choosing a recovery plan before input expires can reduce the data that must be retained. A [bounded model](handoff-results.md) found conditional savings. A [physical copy test](evidence-audit.md) then showed that only one of 100 local 400 MB copies completed verification within the assumed 252 ms. Existing logs also lacked the competing recovery requirements needed to show a benefit. The [prior-art review](handoff-prior-art.md) and experiments leave novelty and patentability unresolved.

## What to test next

1. **Coordinator contention.** Increase simultaneous jobs and measure time waiting for the ledger, queue depth, verified throughput and tail latency. The first healthy queue sweep spent a median 61 ms in journal transactions during a median 576 ms job. That observation alone cannot establish saturation.
2. **Independent failures.** Repeat fixed partitions and the queue on separately verified physical hosts. Isolate a worker, allow reassignment, then restore the original worker. Test loss of coordinator storage separately.
3. **Sustained service.** Use an independent producer and reader. Agree on a volume, arrival rate and publication deadline before running. Count growing backlog, late records, duplicates and cost per verified terabyte. Follow the [distributed validation plan](distributed-validation-plan.md) before making capacity claims.

## How to check the results

The [validation record](../artifacts/empirical/validation-24/evidence.json) covers 188 tests and four bounded fault-model checks. The [placement](../deploy/sprint1/placement-lab.md) and [recovery](../deploy/sprint1/recovery-lab.md) guides include offline replay commands. For a focused check from the repository root, install the locked dependencies and run the tests that replay the saved outputs.

```sh
uv sync --locked --extra validation --extra agentic
.venv/bin/python -m unittest discover -s tests -p test_placement.py -v
.venv/bin/python -m unittest discover -s tests -p test_shard_recovery.py -v
```
