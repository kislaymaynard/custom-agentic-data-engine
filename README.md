# Custom streaming, Delta and agentic engine research

**[Start here · Research progress through Sprint 4](docs/research-progress.md)** — What we built, how the experiments changed the design, and what remains unproven. Follow a real coordinator restart from its last saved assignments to the verified Delta output.

**Sprint 4 · Recovery after process loss** — [Measured results](docs/sprint-4-results.md) · [Replay and lab guide](deploy/sprint1/recovery-lab.md). All 112 jobs produced one verified Delta data commit each. Reassignment was 1 MiB after worker loss, 2 MiB after a mid-job coordinator exit and zero after a lost commit acknowledgement. The observer verified that all eight already committed tables retained identical files after restart. The experiment used one Mac and a surviving coordinator disk.

**Sprint 3 · Scheduling under changing conditions** — [Results and counterexamples](docs/sprint-3-results.md) · [Offline replay and lab guide](deploy/sprint1/placement-lab.md). All 222 jobs on three VMs sharing one Mac produced verified Delta outputs. In the final study, assigning the next shard to an available worker beat round robin in 18 of 18 paired trials. With a mid-job delay reversal it took 528 ms at the median, versus 1,257 ms for placement based on two initial samples. One local model chose round robin in all four advisory decisions. Physical scaling remains open.

**Sprint 2 · Raw row exchange** — [Load balance, timing and counterexamples](docs/sprint-2-results.md) · [Reproduction](deploy/sprint1/shuffle-lab.md). All 24 comparison jobs passed independent checks. The 2 GiB jobs transferred 1 GiB each. Selectively splitting hot keys improved average balance and produced fewer partial groups than striping every key. Timing did not establish a speed advantage.

**Three Linux VMs on one Mac** — [1 GB results and VM loss](docs/sprint-1-vm-results.md) · [Reproduction guide](deploy/sprint1/lima-lab.md). The healthy and recovery runs matched the one-worker result for all 62,500,000 records. The coordinator reassigned the job after worker B stopped. The two workers exchanged 2,040 application bytes through early aggregation. Sprint 2 extends this earlier study to bulk traffic on the same type of virtual network.

**Research sprint 1** — [Protocol and measured results](docs/sprint-1-results.md) · [Three-machine pilot](deploy/sprint1/README.md). Both runtime repairs passed regression tests. Two local 12-case studies matched the reference after direct worker exchange, process loss and delayed results. SSH registration refused two sessions on the same host. The VM study above extends this earlier local work.

**Distributed validation** — [Cluster pilot and qualification criteria](docs/distributed-validation-plan.md) · [Audit of local runs and key skew](docs/scale-audit-results.md). One weather element represents 48.37% of the rows in the original sample. The next test requires independent physical hosts. Multi-node speedup and petabyte capacity remain unmeasured.

**Evidence standard for every stage** — [Research rules and claim register](docs/evidence-standard.md) · [Measured counterexamples](docs/evidence-audit.md). Define the comparison and failure criteria before testing. Link every conclusion to its evidence, scope, uncertainty and open questions. The latest audit found that only 1 of 100 local 400 MB copies completed synchronization and verification within 252 ms. The current ordered logs did not exhibit the recovery pattern needed for the proposed sharing benefit.

**Patent research track** — [Technical disclosure draft](docs/handoff-research.md) · [Patent and paper comparison](docs/handoff-prior-art.md) · [Results and reproduction](docs/handoff-results.md). The candidate concerns preserving recoverability when an agent proposes a plan change before input expires. The first proposed range optimization tied a simple baseline. A bounded model identified when a timely decision can free copy capacity. The effect remains unverified on a live engine.

**Agent-native architecture proposal** — [Interactive decision walkthrough](docs/agent-native-architecture.html) · [Design and evaluation gates](docs/agent-native-architecture.md). A foundation model turns an operator's goal into a mission, assembles specialists and proposes testable responses to changing conditions. Independent services enforce permissions and validate output. The walkthrough covers a new mission, memory pressure, source drift and revocation. This is a design for the next phase.

**100 GB per format** — [Paced stream and worker recovery](docs/weather-100gb-results.md) · [Interactive chart](artifacts/empirical/weather-100gb-01/replay.html). Ten cycles of the original 10 GB NOAA sample formed each file. Both runs averaged about 640 MB/s at that offered rate. After the reader budget dropped by 75% and was restored, JSON caught up in 26.11 seconds and TXT in 13.63 seconds. A separate worker exit in each run triggered one 16 MB retry. The independent audit verified all 101,090 Delta summaries per format.

**10 GB per format** — [NOAA JSON and TXT benchmark](docs/weather-10gb-results.md). All six full scans matched the original block hashes and the independent aggregate reference. The four-reader medians were 9.46 seconds for TXT and 10.97 seconds for JSON. The engine writes checked summaries to Delta. The original files remain local under `artifacts/local-benchmarks/ghcnd/inputs/`.

**Saved benchmark outputs** — [Download the weather output archive](artifacts/empirical/weather-outputs-01/weather-outputs.zip) · [SHA-256 manifest](artifacts/empirical/weather-outputs-01/manifest.json). This archive preserves the generated Delta tables, write-ahead logs, checkpoints, retry records, smoke-test results and fixture metadata. Extract it into an empty directory to inspect the original relative paths. The raw NOAA download, large input files, build products and runtime locks stay local. See the reports above to regenerate inputs.

**Latest review** — [Research audit and 280 new Delta read trials](docs/research-audit.md). On two warm local backlogs, the experimental reader that reused decoded rows and rechecked history finished about four times faster than the current reader. Both fetched the same bytes. The [original runtime review](docs/runtime-review.md) identified two failures. [Sprint 1](docs/sprint-1-results.md) repaired and retested the affected local paths.

This repository contains a custom single-node experimental engine, reproducible benchmarks, a bounded recovery model, and a focused paper/patent review. The candidate scheduling policy has not demonstrated a consistent advantage over the independently adaptive baseline. See the [evidence report](docs/empirical-results.md) for results and limitations.

The [agentic rethink](docs/agentic-fabric.md) separates planning/investigation agents from deterministic parallel data workers. A local MCP bridge now executes bounded jobs with persistent scoped observations, content-bound skills and checked receipts. It is not an autonomous LLM planner, distributed/PB system or patentability finding.

## Research records

- [Literature review](docs/custom-engine-literature-review.md): 25 foundational and recent papers.
- [Research proposal](docs/custom-engine-research-proposal.md): larger custom-engine hypothesis.
- [Prior-art search](docs/prior-art-search.md): eight selected patent documents, additional papers, and technical overlap matrix.
- [Experiment plan](docs/empirical-validation-plan.md): policy definitions, measurements, and rejection criteria.
- [Empirical results](docs/empirical-results.md): raw-evidence links and conclusions, including negative results.
- [Invention evidence record](docs/invention-evidence-record.md): supported/unsupported statements and contribution-record requirements.
- [Agentic engine design](docs/agentic-engine-design.md): roles, source-cut contracts, memory, skills, Delta coordination and falsifiable hypotheses.
- [Agentic data and MCP research](docs/agentic-data-and-mcp-research.md): primary papers and pinned protocol/extension contracts.
- [Memory and skills research](docs/agentic-memory-and-skills-research.md): reuse mechanisms, failure cases and validation requirements.
- [Agentic prior-art addendum](docs/agentic-prior-art-addendum.md): established parallelism/lineage mechanisms and two lower-verification patent leads.
- [Project validation skill](skills/validate-data-cut/SKILL.md): bounded research workflow, not a global installation or execution authority.
- [Coordination probe results](docs/agentic-probe-results.md): 20 verified local trials, nine rejection cases, and no observed parallel speedup.
- [Reuse literature](docs/reuse-prior-art.md) and [frozen plan](docs/reuse-validation-plan.md): dependency reuse, root retention and fair baselines.
- [Reuse ledger results](docs/reuse-results.md): 200 trials / 2,800 verified cuts; less counted liveness work, no consistent total-time advantage over correct memoization.
- [Agent-directed fabric and MCP bridge](docs/agentic-fabric.md): architecture, runnable stdio tools, persistent observations/receipts and measured integration scope.
- [Control-plane crash results](docs/control-recovery-results.md): twelve actual process exits across receipt/artifact/memory boundaries, with explicit interrupted-attempt handling.
- [Pinned Delta source results](docs/delta-source-results.md): fifteen independently checked snapshots, twelve append ranges, source-bound MCP jobs and rejection of unsupported features.
- [Source activation research](docs/source-activation-research.md): close transaction/streaming prior art, 9,081 exhaustively checked abstract states and five replayable broken-control witnesses; not a runtime activation guarantee.

## Run locally

Python 3.12+ and a POSIX filesystem with `flock`, hard links, and `fsync` are required. The recorded runs use macOS ARM64. The lock file pins dependencies. PyArrow supplies Arrow/Parquet serialization; `deltalake` is an independent validation reader/fixture writer and does not execute jobs.

```sh
uv sync --locked --extra validation
uv run --extra validation python -m experiments.validate --output artifacts/empirical/validation-new
uv run --extra validation python -m experiments.benchmark run --output artifacts/empirical/matrix-new
uv run --extra validation python -m experiments.recovery_probe --output artifacts/empirical/recovery-new.json
uv run --extra validation python -m experiments.agentic_probe --out artifacts/empirical/agentic-probe-new
uv run --extra validation python -m experiments.reuse_safety --output artifacts/empirical/reuse-safety-new.json
uv run --extra validation python -m experiments.reuse_benchmark --output artifacts/empirical/reuse-new
```

Every output destination must be new so earlier evidence is preserved. The default matrix is five policies × three workloads × five seeds. Run performance experiments sequentially, with tests and other substantial local activity stopped. Raw metrics, compressed latency samples, source/configuration hashes and runtime versions are retained; temporary engine data is removed after verification.

The separate coordination probe compares sequential with one/two/four local worker processes under an in-process contract/coverage/reference gate. It has exact-context advisory notes but no persistent coordinator, model calls, MCP transport, streaming or Delta sink. Its benchmark is not a distributed agent-system test. Final probe evidence is `artifacts/empirical/agentic-probe-02`; pre-fix evidence remains in `agentic-probe-01`.

`agentic_engine/reuse.py` adds a separate trusted-local integer DAG ledger with exact dependency caching, generation/epoch activation checks, reader/recovery pins, collection and a logical artifact-count handoff budget. It is not integrated with the durable engine or a real Delta source. The reuse phase recorded **84 passing tests** at `artifacts/empirical/validation-03`. Randomized reuse safety evidence and both unchanged benchmark matrices are preserved separately.

For the optional MCP bridge:

```sh
uv sync --locked --extra validation --extra agentic
uv run --extra validation --extra agentic python -m experiments.mcp_bridge_demo --output artifacts/empirical/mcp-bridge-new
uv run --extra validation --extra agentic python -m experiments.control_recovery_probe --output artifacts/empirical/control-recovery-new
uv run --extra validation --extra agentic python -m experiments.delta_source_probe --output artifacts/empirical/delta-source-new
uv run --extra validation --extra agentic python -m experiments.source_activation_model --output artifacts/empirical/source-activation-model-new
```

The latest combined validation with both extras is [**171 passing tests**](artifacts/empirical/validation-22/evidence.json), including checks of the offline routing counts, copy timing, log integrity and independent reproduction of the handoff model. The [research audit](docs/research-audit.md) includes separate commands for the three source experiments and failure demonstrations. Earlier stdio demos verify 16,384 rows on two observed worker processes and preserve receipts/observations through restart. The Delta source probe checks fifteen snapshots against an independent reader and executes source-bound MCP jobs at two exact versions. A separate twelve-case crash probe validates local receipt/memory transaction boundaries and refuses blind reruns of interrupted attempts. The activation specification and audit cover six finite configurations and five deliberately broken controls. Runtime cursor activation remains unimplemented. Planning remains scripted. No existing big-data processing framework executes jobs.

To reproduce the controlled delay experiment separately:

```sh
uv run --extra validation python -m experiments.benchmark run --output artifacts/empirical/tail-new --workloads state-heavy --checkpoint-delay-ms 40
```

## Implementation boundaries

`custom_engine/engine.py` implements a checksummed, retained JSONL WAL; integer keyed sums; atomic checkpoints; and an append-only Delta Reader 1/Writer 2 output table containing original change rows. Publication and checkpoints advance independently. Recovery reconciles committed source ranges and restores aggregate state. Tests kill subprocesses during creation, append, checkpoint, and publication windows.

This engine owns and validates only the narrow tables it creates. It does not yet read arbitrary existing Delta tables/CDF, mutate tables, implement compaction/GC, distribute state, or enforce bounded resident WAL/state memory. Recovery scans retained history. Repeated producer sequences are rejected; callers must reconcile durable progress after a lost append response. This is not a transparent retry protocol.

The separate `custom_engine/delta_source.py` connector reads a narrow compatible append-only subset, including a tested independently written fixture. Explicit versions and content-bound cursors connect materialized cuts to the MCP catalog. It rejects mutations, unsupported features and missing history. It is not general Delta/CDF ingestion, a continuous watcher or an atomic consumer-offset/output commit. See the source report for the supported matrix and runnable operator configuration.

The failure contract covers the tested local process-exit windows, assuming the filesystem honors the operations used. It excludes power loss, media corruption, distributed ownership and external writers. An unterminated WAL tail is treated as uncommitted; corruption of previously acknowledged history is outside that recovery assumption. There is no PB-scale or production-readiness claim.

The abstract recovery model includes idealized fencing and WAL reclamation that are not implemented by the local engine. Its bounded search complements the process-crash tests and is not a refinement proof of the implementation.
