# What the evidence supports after a second look

December 31, 2026 · Local research on the custom engine, its agent tools and its Delta source

**Keep the strict reader as the reference. Develop bounded reuse of decoded files next.** On 32 historical requests, reusing decoded rows while rechecking old bytes took roughly a quarter of the current reader's time. Trusting old files unconditionally was faster still, but missed a deliberate change. The next research question is when a storage system can justify skipping a read and how much evidence to retain for that decision.

Two [open runtime failures](runtime-review.md) take precedence over integrating the prototype. After an ambiguous WAL write, a retry can return success and leave the engine unable to reopen. A direct Python caller can change a catalog entry and cause a completed receipt to report the wrong Delta version. These failures are reproduced locally. No existing engine, authority, MCP tool or skill was changed during this review.

## What survived reanalysis

The [audit](../experiments/research_audit.py) checked all six earlier archive digests and their individual entries. It then recomputed the following from retained files. See the [machine-readable report](../artifacts/empirical/research-audit-02/audit.json). This is same-workspace verification. Earlier temporary performance tables are gone, so their original independent row checks cannot be rerun from the timing files alone.

| Workstream | Checked again | Decision |
| --- | --- | --- |
| [Streaming and publication](empirical-results.md) | 175 trials, 1,433,600 event executions. Recalculated ACK and publication p50/p95/p99 from compressed samples, tallied bytes, matched live/recovery oracle records and logical inputs | All repeat joint-minus-independent p99 intervals still span zero. Stop tuning that scheduling rule on this workload. The original replay suffix of 128 also failed to predict recovery over growing history. |
| [Coordination](agentic-probe-results.md) | 20 trials, matched inputs and outputs, observed worker counts, nine rejection records | Median sequential time was 129.43 ms versus 167.77 ms with two spawned workers. A process per short job has no demonstrated benefit here. The probe includes startup and full verification. |
| [Dependency reuse](reuse-results.md) | Two matrices of 100 trials each, 2,800 cuts, 11,100,160 reference row executions. Checked cut and output identities across strategies and repeated runs | All five repeat intervals for total time still span zero. The earlier reduction in counted bookkeeping does not establish a service-time gain. |
| [MCP, memory and skills](agentic-fabric.md) | Recomputed output groups and checked artifact hashes in both bridge runs and both Delta jobs. Inspected twelve [crash records](control-recovery-results.md) and recomputed groups on the nine retained artifacts | Keep the deterministic authority and scripted host as controls. Neither model-driven planning nor a benefit from agent memory has been measured. |
| [Delta source](delta-source-results.md) | Read all 15 retained snapshots against the writer WAL and reconstructed all 12 ranges | The reader correctly returned these changes. Each call still decoded the full retained prefix. |
| [Activation](source-activation-research.md) | Reran all ten recorded model cases including five broken protocols. Added three targets with up to two crashes | The additional search exhausted 27,315 states and 74,454 transitions, with a healthy completion schedule from every state. These counts overlap smaller configurations. Atomic activation remains an assumption of the model. |

All 128 tests and the four earlier model commands passed in [validation 10](../artifacts/empirical/validation-10/evidence.json). Six new tests cover scheduling, gapped requests, prefix equality, file and row accounting, caps and historical mutation sensitivity. The two runtime failures are separate demonstrations, so the test count does not imply they are resolved.

## New evidence from 280 source-stage trials

The three studies delivered **7,410 requested outputs** across repeated strategies. Every requested version had its own cursor, full snapshot and appended rows. We compared the original five columns against generated events and checked all 33 versions of each of 50 measured fixture tables with the independent `deltalake` reader. These are 1,650 independent-reader comparisons. Strategies reused the same reference per block. The cursor itself was compared against the existing custom reader because the digest format is ours.

All requests were known at the beginning of each run. Each table had an empty version zero, 32 subsequent versions, one new file per version and 256 events per file. The uniform case used 64-character payloads. The late spike used 4,096 characters per row at version 25. Payloads were generated as hexadecimal text. The spike changes the random stream, so only comparisons **within** a shape and seed are paired.

The machine was a shared macOS ARM64 workstation running Python 3.12.4, PyArrow 27.0.0 and deltalake 1.2.1. The experiments ran sequentially, with randomized policy order inside each block and warm local files. Timing starts before per-policy planning and ends after building the requested snapshots, cursors and change tuples. It excludes fixture generation, independent checks, result serialization, worker execution, durable output and MCP. Completed objects are retained for comparison. The reported numbers are descriptive medians of whole queue runs, with no production throughput or latency inference.

### 1. Is it enough to schedule shared reads?

[Plan](backlog-study-plan.md) · [Program](../experiments/backlog_study.py) · [Manifest](../artifacts/empirical/backlog-study-01/manifest.json) · [Raw trials](../artifacts/empirical/backlog-study-01/trials.jsonl) · [Summary](../artifacts/empirical/backlog-study-01/summary.json)

Five seeds per shape, five policies, a full backlog and a one-request control gave 100 trials. The work limit for request i was four times the Parquet bytes needed to read that version alone. It measures bytes fetched by the time i becomes available, excluding separately recorded logs. It has no direct time interpretation.

| Policy | Uniform first / total ms | Spike first / total ms | Uniform / spike median rows decoded | Work limit on the full queue |
| --- | ---: | ---: | ---: | --- |
| Individual reads | 0.73 / 301.31 | 0.79 / 314.41 | 135,168 / 135,168 | Exceeded late |
| Encoded-byte cache | 0.80 / 290.77 | 0.81 / 294.17 | 135,168 / 135,168 | Met |
| One shared capture | 17.40 / 18.80 | 18.45 / 19.89 | 8,192 / 8,192 | Exceeded early |
| Doubling | 2.47 / 41.84 | 2.73 / 56.35 | 18,688 / 22,016 | Met |
| Constrained grouping | 3.17 / 27.52 | 2.61 / 39.57 | 11,776 / 16,896 | Met |

The encoded cache reduced data fetches but the reader still decoded 256 × (1 + … + 32) rows. Capturing only the last version and deriving 32 prefixes minimized total time while delaying the first request. The constrained scheduler finished sooner than doubling in all ten paired backlogs but delayed the first response in all five uniform pairs. With just version 32 requested, all strategies decoded the same 8,192 rows. Size-aware planning added a metadata pass and no data savings.

**Why the optimizer works in this narrow model.** For an ordered block ending at k, the charge is B[k], its cumulative data size. Every request in the block sees the same cumulative fetched bytes. The earliest request has the smallest allowance. Among schedules ending just before the block, retaining only the cheapest feasible one suffices because increasing prior work cannot help a later constraint. The [recurrence](backlog-study-plan.md) checks every boundary in quadratic time and uses linear working space. It matched enumeration of all partitions for 1,286 small nondecreasing size sequences. For doubling, the first unserved sizes grow by more than twofold, while each charge is at most twice that group's first size. The geometric sum bounds cumulative work by four times the current first size. Neither result covers arbitrary overlapping tables, cache eviction or wall time.

### 2. A stronger baseline changes the decision

[Follow-up plan](progressive-study-plan.md) · [Program](../experiments/progressive_study.py) · [Manifest](../artifacts/empirical/progressive-study-01/manifest.json) · [Raw trials](../artifacts/empirical/progressive-study-01/trials.jsonl) · [Summary](../artifacts/empirical/progressive-study-01/summary.json) · [Mutation controls](../artifacts/empirical/progressive-study-01/controls.json)

The first study suggested retaining decoded files rather than grouping repeated reads. This post-hoc follow-up reran all five policies plus progressive assembly on 10 new seeds per shape, for 120 trials. The fixture adapter uses the existing parser on the initial commit and each incoming append. It restores the original version and extends the retained file and log lists. It assumes immutable history for the full run. It supports only the narrow fixture. The test harness substitutes a reader class during each sequential trial, with real file reads, Parquet decoding and checks.

| Policy | Uniform first / total ms | Spike first / total ms |
| --- | ---: | ---: |
| Individual reads | 0.80 / 307.33 | 0.81 / 318.87 |
| Encoded-byte cache | 0.83 / 289.74 | 0.80 / 300.06 |
| One shared capture | 17.63 / 19.08 | 18.79 / 20.29 |
| Doubling | 2.54 / 47.64 | 2.68 / 46.78 |
| Constrained grouping | 3.17 / 27.84 | 2.80 / 40.43 |
| Progressive assembly | **0.87 / 24.09** | **0.86 / 25.62** |

Progressive assembly read each Parquet file once. It beat constrained grouping on both first and final response time in **20 of 20 pairs**. Single shared capture still finished earlier in 19 of 20 pairs, with a slower first result in all 20. Under the immutable assumption, a scheduler based on repeated full captures has little justification on this workload.

**The counterexample matters.** After capturing version 1, the probe changed a byte in that file and requested version 2. The progressive reader returned the earlier in-memory data. The strict reader rejected the changed file. This violates the fixture's immutability assumption and exposes exactly which protection would be lost by silently replacing the current API.

### 3. Can we retain historical checks and still save time?

[Follow-up plan](recheck-study-plan.md) · [Program](../experiments/recheck_study.py) · [Manifest](../artifacts/empirical/recheck-study-01/manifest.json) · [Raw trials](../artifacts/empirical/recheck-study-01/trials.jsonl) · [Summary](../artifacts/empirical/recheck-study-01/summary.json) · [Seven rejection cases](../artifacts/empirical/recheck-study-01/controls.json)

Ten further seeds per shape, three strategies and 60 trials. The new arm compares historical log hashes twice and rechecks the length and hash of every earlier data file on each request. The existing parser validates the new append and initialization. The arm retains decoded events and previous metadata. These choices also change parsing, hashing and allocation work, so this comparison cannot isolate a CPU cost per decoded row.

| Reader | Uniform first / total ms | Spike first / total ms | Uniform / spike median Parquet MB | Rows decoded per queue |
| --- | ---: | ---: | ---: | ---: |
| Existing individual | 0.86 / 305.96 | 0.78 / 314.93 | 12.25 / 20.62 | 135,168 |
| Incremental, trusted immutable | 0.87 / 24.35 | 0.85 / 25.34 | 0.74 / 1.79 | 8,192 |
| Incremental, rechecked history | 0.86 / **74.06** | 0.86 / **77.57** | 12.25 / 20.62 | 8,192 |

The rechecked arm finished sooner than the strict reader in all 20 pairs. Median within-pair time ratios were **4.15× uniform and 4.05× late spike**. First-response time improved in only 5/10 and 3/10 pairs. The strict and rechecked readers issued identical counts of data and log reads and fetched identical bytes in each pair. Both rejected every tested bad cursor, repeated path, changed initial log, corrupted incoming file, corrupted or absent prior file, and changed historical append log. These seven cases do not prove full equivalence.

The rechecked arm still exceeded the fourfold work limit on 25–26 of the 32 requests. It keeps decoded history in memory. Old-file validation, prefix hashing and retained history still grow. Neither warm timings nor bytes returned to Python measure storage-device traffic, cold reads, memory limits or network cost. In particular, the fastest result and the strongest checking contract belong to different experimental conditions.

## Research and prior art

These are focused readings of selected sections, with no reproduction of published benchmarks or complete legal search. Two patent leads use indexed claims. They remain separate from the earlier [eight-document review](prior-art-search.md) and [agent-oriented search](agentic-prior-art-addendum.md).

| Evidence read | What it changes here |
| --- | --- |
| [Delta Lake, Armbrust et al., PVLDB 2020, time travel and §4.5](https://people.eecs.berkeley.edu/~matei/papers/2020/vldb_delta_lake.pdf) | Immutable table and log objects already support caching and earlier versions. The extra requirement to detect historical changes on every call comes from this project's strict reader. |
| [Cooperative Scans, Zukowski et al., VLDB 2007, §5.2](https://ir.cwi.nl/pub/12225/12225B.pdf) and [Scheduling Shared Scans, Agrawal et al., PVLDB 2008, objective and §4](https://www.vldb.org/pvldb/vol1/1453960.pdf) | Sharing scans, scheduling and balancing throughput against waiting have direct precedent. Measure the earliest response separately. |
| [Incremental Medians via Online Bidding, Chrobak et al., Algorithmica 2008, §2](https://www.cs.ucr.edu/~neal/Chrobak08Online.pdf) | Fourfold work from geometric bidding is established. Our thresholds are known in advance. The online lower bound does not transfer to this offline queue. |
| [Incoop, memoization discussion](https://www.mpi-sws.org/tr/2011-003.pdf) and [DBSP, incremental view maintenance](https://docs.feldera.com/vldb23.pdf) | Reusing earlier work and maintaining a result from changes are established alternatives. A mechanism must beat a correct incremental baseline under matching obligations. |
| [Rebello et al., USENIX ATC 2020, failure experiments and lessons](https://files.usenix.org/s3fs-public/cdn/atc20-rebello.pdf) | File-system errors and process exits exercise different failure paths. The Linux study does not establish macOS behavior or validate our injected errors as device faults. |
| [US8631000B2, claims 1–3](https://patents.google.com/patent/US8631000B2/en) | Describes query groups, shared column scans and dynamic sizing from active scan information. Our static prefix grouping uses known sizes and no live predicate scheduling. |
| [US20240378204A1, claims 1 and 7–12](https://patents.google.com/patent/US20240378204A1/en) | Describes table-state and statistics caches, pruning, historical information and refresh for cloud data. Our experiment reads every required row and performs no predicate pruning. |

The indexed documents were found with searches for shared scan scheduling in databases and incremental snapshots and metadata caching in data lakes. The search did not check prosecution, families, current legal status or complete claim sets. Differences in these examples do not establish patentability. Existing [agentic literature](agentic-data-and-mcp-research.md) also overlaps the broad combination of agents, tools, memory and skills. No model or extra processing framework ran in these trials.

## Next experiment and decision rule

1. **Repair the two concrete failures** and add regressions before exposing activation. Keep the complete receipt and predecessor checks in the deterministic authority. A planner must never be able to convert an observation into a committed source position.
2. **Separate immutable storage from mutable storage.** If old bytes can change without a trustworthy notification, two histories differing only in an unread byte can give the reader identical observations. A cached digest alone cannot prove what is on storage now. Require verifiable version identity and retention for any skip, or recheck the affected history. Test expiration, removal, wrong table, a reused path, restart and lost responses.
3. **Bound memory in bytes.** Compare strict rereads, a byte-limited decoded-file cache with ordinary LRU eviction, a pinned immutable incremental reader, and a policy that admits a decoded file only when expected avoided work exceeds its validation and eviction cost. Keep guarantees matched within each comparison. Charge cold reads, metadata, failures and retained memory. Exercise many more versions than fit in cache, a changing hot set and state skew.
4. **Isolate the agent contribution.** Let the MCP planner propose admission and placement using verified per-file cost observations. Keep the skill version, storage guarantees, byte limit and output checker fixed. Evaluate the same planner without memory and a tuned deterministic policy on unseen traces. Reject any unsafe result. Require lower total cost at matched p99 freshness and recovery targets across repeats before claiming a planning benefit.

For the PB objective, specify retained volume, arrival rate, backfill deadline and failure budget separately. One decimal PB/day alone averages 11.57 GB/s before replication or shuffle. The next distributed test must measure sustained offered, admitted and completed work, lag growth, remote reads and recovery. Multiplying these tiny local timings by a worker count would not answer that question.

## Reproduction and corrections

Use fresh directories. Run each measurement separately from tests and other benchmarks. Historical audit inputs are in `artifacts/empirical`. The studies use temporary tables and retain measurements and digests. Random table identifiers and timestamps make byte-for-byte reproduction of a new table unlikely.

```sh
uv sync --locked --extra validation --extra agentic
uv run --locked --extra validation --extra agentic python -m experiments.research_audit --output artifacts/empirical/research-audit-new
uv run --locked --extra validation --extra agentic python -m experiments.backlog_study --output artifacts/empirical/backlog-study-new
uv run --locked --extra validation --extra agentic python -m experiments.progressive_study --output artifacts/empirical/progressive-study-new
uv run --locked --extra validation --extra agentic python -m experiments.recheck_study --output artifacts/empirical/recheck-study-new
uv run --locked --extra validation --extra agentic python -m experiments.validate --output artifacts/empirical/validation-new
```

The first audit compared tuples to JSON arrays and stopped on the broken-model witnesses. [Normalizing the representation](../artifacts/empirical/research-audit-01/development.txt) resolved the mismatch. A new test initially expected a cost of 43 for prefix sizes 1 through 32. The correct minimum is 44. The penultimate endpoint must be at least 10 because the last charge alone is 32 and prior cost is at least the endpoint. Reaching 10 requires at least 2 extra units for an earlier group. Endpoints 2, 10 and 32 attain 44. Only the test expectation changed. All experiments are local, AI-assisted exploratory records. No independent replication, filing or priority attestation is implied.
