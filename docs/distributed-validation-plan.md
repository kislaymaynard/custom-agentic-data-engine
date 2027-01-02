# How we will test distributed processing

**January 2 update.** [Sprint 4](sprint-4-results.md) exercises a subset of D2 on three VMs sharing one Mac. It covers process exits, rejection of a held response and reconciliation of an already committed Delta table. A real network partition, loss of the coordinator host or storage, sustained backlog and physical scaling remain open.

**S1 · Proposed infrastructure and decision rules · January 1, 2027.** A [subsequent study](sprint-1-vm-results.md) ran three Linux guests on one Mac. Separate physical machines remain untested. The [historical audit](scale-audit-results.md) supports local replay and exposes a hot key. It supplies no distributed capacity estimate. The [evidence standard](evidence-standard.md) applies to every stage. The pilot sizes below are proposed starting points, with no approved provider, budget or service objective.

## First milestone

Prove that **two different machines** process disjoint partitions, exchange data and publish one correct result even when a worker disappears. First show this on small inputs. Then measure how much useful work additional workers buy. Scaling an incorrect job would waste the budget.

Use the division of responsibilities in [Spark's cluster overview](https://spark.apache.org/docs/latest/cluster-overview.html) as a reference. An executor is a process. One host can run several. Grouping by key can require a [shuffle across machines](https://spark.apache.org/docs/latest/rdd-programming-guide.html#shuffle-operations), with separate network, disk and serialization costs. Build our own executor and exchange. Neither Spark nor Kafka is a runtime dependency.

```text
Operator goal → planning agents → policy checks → coordinator + durable ownership log
                                                    │ leases and receipts
                                      ┌─────────────┴─────────────┐
                             worker A ←───── key exchange ─────→ worker B
                                ↑  ↓                              ↓  ↑
                 source split A ┘  └→ immutable staged files ←────┘  └ source split B
                                                    ↓
                               fenced commit service → Delta → independent reader
```

- **Control.** Agents propose plans through bounded MCP tools. Memory records scoped evidence. The coordinator grants limited work and observes progress. First run a fixed planner. Compare a single model and a swarm later with identical resources and fault schedules. Count model time, tokens, governance rejections and total cost.
- **Execution.** Long-lived workers read immutable ranges or versioned stream offsets. Start with many more tasks than workers. Bind every task to the source cut, partition, plan version and ownership epoch. Move data directly between workers with bounded buffers, backpressure, spill limits and retryable chunks. Never pass records through the model or driver.
- **Publication.** Workers stage immutable attempt files. A single commit authority must enforce current ownership at the durable commit boundary, reconcile ambiguous outcomes by stable transaction ID, and advance source progress only after verified visibility. A pre-write lease check alone permits a stale writer. Require a storage or catalog primitive that serializes the ownership check with publication, or fail closed. Prove the contract for the chosen backend before claiming recovery.
- **Readiness.** [Sprint 1](sprint-1-results.md) repaired the two local runtime defects and added a bounded exchange pilot. The original [weather replay](../experiments/weather_stream.py) still uses multiprocessing. The new pilot has one publication authority and one coordinator disk. Remote qualification requires the [three-machine runbook](../deploy/sprint1/README.md).

## Obtain real nodes without buying a petabyte cluster

1. Borrow distinct machines on a private network if available. A research group with an approved project could use [CloudLab bare metal](https://docs.cloudlab.us/cloudlab-manual.html). Otherwise use disposable on-demand VMs. Keep provider, region, zone, CPU family, memory, link class and disk class fixed in each comparison.
2. For the first exchange use one coordinator and two matching workers. For scaling reserve four matching workers and activate 1, 2 and 4 in randomized order. A practical starting request per worker is 4 dedicated vCPUs, 16 GiB RAM and 150 GB scratch, subject to measured spill and network limits. Use a separate producer/observer for streams. Keep immutable remote storage and the ownership service outside the worker failure domain.
3. Require a provider inventory export or physical asset records, per-host instance and boot IDs, placement evidence and task receipts. Separate VMs establish VM-level distribution. Require host separation evidence for a physical-node claim. For example, [EC2 spread placement](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/placement-strategies.html) can place instances on distinct hardware. Test zone loss separately. Container names, process IDs and loopback traffic cannot establish any of these claims.
4. Limit the first shakedown to two hours. Three machines consume up to **6 VM-hours** in that window. One coordinator plus four workers consume **10 VM-hours**, or **12** with an independent producer. These are separate example sessions. Full replication, failure tests and soak runs require a new budget. Price each role at its actual rate, plus disks, storage duration, operations, traffic, logs, model calls and teardown. Include idle capacity in cost per verified TB.
5. Before launch, set an approved spending ceiling and expiry, tag resources with the run ID, and schedule teardown independently of the coordinator. Use private networking, scoped access and synthetic or permitted public inputs. Save evidence and verify deletion of billable test resources after each session. No infrastructure was provisioned and no workload data was transferred for this plan.

## Run the cheapest test that can disprove each claim

| Step | Work and comparison | Evidence required to advance |
| --- | --- | --- |
| D0, instrumentation | Measure per-host compute, disk, pairwise network, aggregate remote reads and commit service separately. Exercise the independent oracle with a missing range, duplicate range, wrong reducer value and stale attempt. | All corruptions detected. Match task receipts to hosts. Demonstrate the producer and observer can sustain the offered rate independently. |
| D1, real exchange | Start with 1 GB and two worker machines. Require both to own input and send data to the other. Trace the same job on one worker. | Complete partition coverage, matching sender and receiver chunk IDs and bytes, independent network counters, exact reference output and no double publication. Reject a co-located control for a physical-host claim. |
| D2, recovery | Kill a whole worker VM mid-exchange. Separately isolate a worker, reassign its task and restore the old worker after the new commit. Kill the coordinator at commit and drop a commit acknowledgement. | An external reader sees each intended effect once. Stale attempts are denied. No acknowledged input is lost. Measure backlog, time to resume and time to catch up. If a service halts safely, record safety and availability separately. |
| D3, scaling | Run 1, 2 and 4 matched workers. First hold 100 GB fixed. Then hold 25 GB per active worker fixed. Repeat at 8 only if budget and the previous bottleneck analysis justify it. | Report strong and weak scaling, cost, tail latency, utilization and failures by workload. A flat or declining curve is a finding. Investigate it before expanding. |
| D4, sustained service | Drive an independent open-loop producer at increasing predeclared rates. Include 30-minute fixed-rate windows, bursts, late events, throttled storage, hot keys, restart and catch-up. Extend successful cases to hours and then a full day. | Verify offered versus durably visible bytes, latency objective, end backlog, state growth and recovery. A session with a growing queue cannot qualify as sustained capacity. |
| D5, target volume | Run the chosen full target on representative storage, data and topology, then repeat on a fresh deployment with held-out inputs. | Report only the tested workload, volume, rate, duration and failure conditions. Smaller experiments guide sizing. They cannot certify the target. |

**Inputs and controls.** Generate deterministic, independently seeded partitions with unique source identities and expected counts and sums. Prepare a manifest outside the engine. A locally generated input is suitable for isolating CPU or exchange. Repeat end to end with remote reads and writes included. Keep cold and warm runs separate. Time preparation separately. Include the original NOAA regression, held-out data with realistic widths and compression, uniform keys and deliberate skew. Never multiply effective volume by counting a retry, replica, repeated sample or second encoding of the same observations.

**Workload matrix.** Report each separately. Run the original block summaries, a global integer aggregation by element with and without local combination, a forced row redistribution with per-row output, a raw Delta append, and a pinned Delta snapshot read plus incremental append range. Check the table version and contents through an independent reader. Keep unsupported Delta features out of the claims. For the [weather comparison](scale-audit-results.md), freeze the source and reducer placement first and reconcile actual item counts. Then vary the partitioner. Correctness is a prerequisite for any timing comparison.

## How to decide whether more nodes help

- Measure elapsed time from common job release to independently verified durable visibility, including retries and drain. Also report verification cost separately. For a fixed input, speedup is T₁/Tₙ and efficiency is speedup divided by n. For a fixed input per worker compare T₁(B) to Tₙ(nB). Use the same remote storage, per-worker resource limits and durability in the one-worker baseline. Report separately when caching changes.
- Record useful input bytes once per verified source identity, raw and compressed reads, local and remote shuffle bytes, spill, retries, output bytes, CPU, memory, commit rate, file count, queue depth and busiest worker. Reconcile worker counters with provider or OS counters, allowing for documented protocol overhead. [Spark monitoring](https://spark.apache.org/docs/latest/monitoring.html) provides useful metric definitions.
- For streams, timestamp scheduled release and first independent visibility on the same observer clock when possible. Otherwise measure clock error and include it in the result. Report p50, p95, p99 and worst latency from raw samples, including waiting time. Keep unfinished items visible. Define the latency limit, recovery deadline, allowed backlog and per-TB cost ceiling **before** the qualifying run. Without these, report curves only.
- Use a shakedown to estimate variance and select an independent deployment count for a predeclared useful effect and interval precision. Exclude that exploratory data from confirmation. Randomize paired trial order within fresh deployments. Report all pairs and a 95% interval on paired speedup using deployment-level resampling when adequately replicated. Count deployments as independent units. Blocks and repeated measurements on the same allocation are correlated. Require a lower bound above 1 for evidence of speedup and above the agreed practical threshold to justify scaling. Check the held-out replication separately.
- Retain code and image digests, configuration, seeds, workload manifest, independent expected output, inventory, per-attempt traces, network evidence, injected fault logs, visible Delta versions, receipts, costs, failures and exclusions. Stop on a safety violation, bad oracle, missing telemetry, time expiry or budget cap. Keep the failed attempt in the record.

## What qualifies as petabyte evidence

Decimal units. Choose the target before provisioning. These arithmetic requirements say nothing about achievable throughput.

| Claim | Minimum evidence |
| --- | --- |
| 1 PB retained | Inventory at least 10¹⁵ logical bytes across the actual table layout. Measure metadata planning, pruning, reads and maintenance. State how many bytes each query really touched. |
| 1 PB in one hour | Finish a full verified 10¹⁵-byte job in 3,600 s including publication, averaging at least 277.78 GB/s rounded. |
| 1 PB/day streaming | At least 10¹⁵ distinct logical input bytes durably processed in 86,400 s, about 11.574 GB/s or 92.6 Gbit/s of aggregate input before overhead. Meet the declared latency and backlog limits across the window. Verify the final offsets and disclose any drain time. |

For example, ten minutes at the daily target rate covers only 6.94 TB. Call it a ten-minute rate test. For sizing, bound useful throughput by the slowest measured stage after converting each stage to useful input bytes per second. Divide available network bandwidth by observed wire bytes per useful byte, and sink throughput by observed output bytes per useful byte. Recheck these ratios under skew and failure. Never divide the target by the paced laptop rate to promise a machine count.

**Decision today.** The next deployment decision is D0–D1 on separate physical machines with independently matched receipts. A successful exchange would establish distributed execution only. Recovery, scaling, agent benefit, petabyte capacity and any invention claim each need separate evidence.
