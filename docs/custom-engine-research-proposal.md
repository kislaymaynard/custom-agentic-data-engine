# Research proposal: a custom streaming and Delta engine

Date: December 30, 2026. Stage: research with a narrow single-node experimental prototype. The [empirical results](empirical-results.md) test a scheduling slice; the full distributed architecture remains unimplemented. See the [focused prior-art review](prior-art-search.md) before treating the objective as a potential invention.

The subsequent [agentic design](agentic-engine-design.md) rethinks the control plane using planning/investigation agents, scoped evidence memory, versioned skills and MCP boundaries. This document retains the original data-plane and recovery requirements; the agentic direction does not retroactively validate the earlier scheduling hypothesis.

## Direction

Build a custom distributed engine with its own ingress log, operator execution, scheduler, state management, recovery, and Delta reader/writer. Kafka, Spark, Flink, Beam, Timely, Velox, and similar processing runtimes are excluded from the proposed implementation. The [25-paper review](custom-engine-literature-review.md) supplies mechanisms and competing designs, rather than runtime dependencies.

Working assumption: low-level networking, compression, object-storage SDKs, and Arrow/Parquet format libraries can be reused. This keeps the research focused on engine behavior. The dependency boundary remains a design choice; no libraries have been selected or installed for the implementation.

## Candidate contribution

Investigate this question:

> Can joint control of execution, state persistence, and Delta publication reduce storage work under freshness, memory, and recovery budgets beyond independently optimized controls, while preserving a verifiable source-progress history?

The candidate mechanism is a controller that observes pending bytes, operator cost, state changes, checkpoint/replay cost, storage tails, and output-file formation. It chooses worker batch sizes, flush/checkpoint timing, and publication timing against explicit budgets. These operations may use different cadences; sharing progress accounting does not require synchronizing every batch with a checkpoint and Delta commit.

This is a hypothesis. Adaptive batching, consistent cuts, shared logs, and queryable timestamps already exist. Napa and Drizzle are particularly close prior art; a new name or a combination of known components is insufficient evidence of novelty. [Napa](https://vldb.org/pvldb/vol14/p2986-sankaranarayanan.pdf), [Drizzle](https://cs.nyu.edu/~apanda/assets/papers/sosp17.pdf)

Before building the full controller, measure whether these controls actually interact enough to justify joint optimization. The first repeated local experiments do not establish a consistent advantage over the independent policy. Demeter also supplies close prior art for multi-parameter optimization under latency and recovery constraints. If independent policies perform as well, the research claim fails and the simpler policy should win. [Demeter](https://arxiv.org/abs/2403.02129)

## Proposed architecture

```mermaid
flowchart LR
    Producers[Applications and source adapters] --> Ingress[Custom ordered ingress logs]
    Ingress --> Workers[Custom vectorized workers]
    DeltaInput[Existing Delta snapshot and changes] --> Workers
    Workers <--> State[Owned state shards: memory, NVMe, durable files]
    Workers --> Stage[Staged output segments]
    Stage --> Publish[Delta publication coordinator]
    Publish --> DeltaOutput[Delta tables]
    Workers --> Live[Versioned result subscriptions]
    Control[Ownership, progress and recovery metadata] --> Ingress
    Control --> Workers
    Control --> Publish
    Policy[Experimental joint controller] --> Workers
    Policy --> State
    Policy --> Publish
```

### Ingress and ownership

Expose a direct append API with producer identity/incarnation, retry sequence, payload, schema identity, and event time. Route to virtual shards whose ownership is versioned independently from worker count. Each shard has an ordered durable history and explicit deduplication retention.

Begin distributed durability with a known consensus specification, independently implemented and tested. A simple per-shard replicated-log design is a baseline to measure; a small separate metadata log records ownership and publication decisions. Avoid imposing one total order on every payload in the cluster. Distributed log ordering, fencing, and control/data separation are established techniques, not the proposed research contribution. [CORFU](https://www.usenix.org/system/files/conference/nsdi12/nsdi12-final30.pdf), [Raft](https://www.usenix.org/system/files/conference/atc14/atc14-paper-ongaro.pdf)

Specify when data reaches durable media, the tolerated failures, and behavior during partitions before promising durable acknowledgements. Fence append, state, manifest, compaction, and migration writes at their authoritative write boundary. Detecting an expired lease only inside a worker is insufficient.

### A common change model

Represent a logical update as a row/key, signed multiplicity, source identity/position, schema version, and plan version. Keep source progress, processing epoch, and event time distinct. Translate snapshots into initial collections and subsequent changes into inserts/retractions. Use bag semantics and a small algebraic reference interpreter to specify operator behavior.

Start with projection, filtering, keyed count/sum, bounded event-time windows, and ordered entity updates. Add joins only with an explicit state/retention model. Deletions, partial updates, nulls, numeric overflow, and reproducibility need stated semantics; arbitrary user functions and unrestricted recursion substantially enlarge the recovery contract. [Differential dataflow](https://www.cidrdb.org/cidr2013/Papers/CIDR13_Paper111.pdf), [DBSP](https://www.vldb.org/pvldb/vol16/p1601-budiu.pdf)

### Execution and state

Use bounded columnar batches, cooperative workers, explicit byte accounting, and credit-based backpressure. A scan/backfill uses the same operator interfaces as live input, with separate scheduling budgets. Bound queues, serialization buffers, dirty state, spill work, checkpoint work, and network in-flight bytes. Admission must slow or reject input once durable buffering reaches its declared limit.

Assign state to virtual shards with a single ordered mutation owner. Evaluate memory/NVMe indexes plus immutable remote state files and local caches. Shared indexes are optional and require reader retention tracking. A cache miss can suspend an operator, but per-key operation ordering must survive suspension. One hot non-decomposable key can remain serial; more workers do not remove that limit. [Shared Arrangements](https://www.vldb.org/pvldb/vol13/p1793-mcsherry.pdf), [disaggregated state](https://www.vldb.org/pvldb/vol18/p4846-mei.pdf)

### Progress and recoverable publication

Expose distinct contracts:

| Position/cut | Meaning |
| --- | --- |
| Durable input | Source records are committed under the declared storage/failure model |
| Execution progress | All work and inter-operator messages preceding a consistent cut are accounted for |
| Recovery checkpoint | Durable state plus retained input/in-flight information can reconstruct that cut |
| Delta publication | Specified output tables have committed versions associated with a source cut |

Offsets are comparable within a source incarnation and topology. A vector of offsets becomes a valid cut only after cross-shard work and dependencies are accounted for. Event-time watermarks are separate lateness policies. Publication and checkpoint positions need not advance together; recovering a published output from an older checkpoint requires retained replay data and stable output identities. [Distributed Snapshots](https://lamport.azurewebsites.net/pubs/chandy.pdf), [FoundationDB](https://www.foundationdb.org/files/fdb-paper.pdf)

Replaying retained input must reconstruct equivalent state, including after already-published output is suppressed. Require deterministic operator/order semantics or persist the determinants of multi-input interleavings, timers, and external responses. Identify adaptive decisions that can change observable results and preserve their required effects across recovery. Stable output IDs alone do not solve state divergence. Test restart with deliberately changed scheduling. [Clonos](https://asterios.katsifodimos.com/assets/publications/clonos-sigmod2021.pdf)

Start with an acyclic graph and an explicit aligned epoch protocol or recorded in-flight messages. Persist the identities of referenced input intervals, state snapshots, plan/schema versions, and staged outputs. Attempt Delta commits with stable transaction identities, then record their completion durably. Recovery must resolve the case where Delta committed but the coordinator lost its acknowledgement. A failed attempt must not consume a new logical output identity.

Our writer must serialize transaction versions per application/table, resolve an ambiguous earlier version before publishing a later one, and preserve deterministic retry contents. Retain transaction/history evidence through the allowed recovery horizon. Test delayed recovery after commit, expired evidence, and attempted out-of-order publication. [Delta idempotent writes](https://docs.delta.io/delta-streaming/)

Multi-table publication is an explicit additional contract. An engine manifest can describe a consistent set of table versions to cooperating readers; it does not make independent Delta readers observe all tables atomically. External effects and live subscriptions likewise need their own replay/deduplication contract. The protocol and crash state machine must be written and checked before implementation.

## Delta interoperability

Implement a connector against a pinned protocol and a published feature matrix. Build snapshot reads first, then append output with retry-safe transaction identity, then change-data ingestion and mutation support. Keep the engine's private log/state outside standard Delta table contents unless the protocol explicitly permits it.

Initial compatibility is deliberately limited. Tables requiring unsupported column mapping, deletion vectors, checkpoints, catalog coordination, types, or writer features must be rejected explicitly. CDC interpretation must follow transaction actions, including versions whose changes are inferred rather than stored in dedicated CDC files; maintenance rewrites must not become duplicate business updates. [Delta protocol](https://github.com/delta-io/delta/blob/v4.5.0/PROTOCOL.md)

For an existing table, pin snapshot version `v`, preserve its required files, and consume changes after `v` without overlap or gaps. Verify change availability and schema compatibility before bootstrap. While bootstrap is unfinished, buffer/version live changes and prevent event-time finalization from discarding unprocessed snapshot input; alternatively, complete batch initialization before applying the later changes. A current-state entity snapshot cannot reconstruct historical event windows without retained event history or an explicit initialization policy. If history has expired, stop with a recoverable error or initiate an explicit rebuild. Authoritative entity updates require source ordering and retained delete versions; event-time lateness alone cannot safely discard them.

Writing a new materialized output and mutating a source table in place are different capabilities. The first experiments should use isolated output tables. Conformance should use version-pinned fixtures and an independent format reader, with reference-engine interoperability checked separately from production runtime dependencies.

## Evaluation that can reject the idea

Use the same custom engine and durability settings for these policy comparisons:

1. Fixed, independently tuned execution/checkpoint/publication intervals.
2. Independently adaptive controls.
3. A publication policy inspired by Napa's readiness/freshness tradeoff.
4. The proposed joint controller, with each control disabled in ablation runs.

Test append filtering, keyed aggregates, ordered CDC, bounded joins when implemented, and concurrent snapshot backfill. Vary record sizes, key cardinality, hot-key skew, mutation rates, event lateness, state-to-memory ratio, burstiness, storage-tail latency, and query/reader retention. Report warm and cold state separately. Reference implementations may be used for isolated experiments only if consistent with the user's framework constraint; the core policy comparisons require no external engine.

Measure arrival-to-durable-ACK and arrival-to-readable-Delta-commit p50/p95/p99 separately from query response time. Also measure queue delay, throughput, RSS, retained state, physical bytes read/written per accepted input byte, request counts, checkpoint duration, replay bytes/time, recovery time, file counts, and metadata overhead. Compare at equal durability, resource limits, workload, and latency budgets. Use an open-loop generator that records scheduled arrival time so overload does not disappear from latency measurements.

Report offered, admitted, rejected, and completed work separately. Compare policies at equal admitted throughput and completed logical work. End bounded trials at the same source cut, include drain time, and report outstanding publication, checkpoint, and maintenance debt. Reject apparent savings obtained by admitting less work or deferring its cost beyond the measurement window.

The joint-control hypothesis fails if it does not improve measured cost or storage work at equal freshness/recovery budgets, or if gains disappear once persistence and maintenance are enabled. If offered load is infeasible, report admission/backlog behavior rather than claiming an SLA through unbounded buffering. Numerical targets remain workload requirements to establish.

At 1 PB/day, average decimal input is about 11.57 GB/s before replication, state, shuffle, and output. Model each measured resource multiplier separately. Scaling evidence must include distributed runs, skew, sustained ingestion, maintenance, and recovery; multiplying a single-worker result is a capacity estimate, not a PB benchmark.

## Correctness work before a performance prototype

- Specify safety invariants for acknowledged input survival, monotone ownership, legal cuts, replay equivalence, sink identity, and reference-safe garbage collection.
- Build a deterministic event simulator with controlled disk completion, time, network delay, dropped/duplicate messages, partitions, crashes, and restarts. Model-check bounded commit/ownership transitions where practical.
- Exercise incomplete replication, lost ACKs, old owners resuming, partial segment uploads, crash after Delta commit, checkpoint loss, corrupted/torn records, migration with pending work, and compaction racing recovery.
- Test duplicate and out-of-order update/delete/reinsert, partial updates, bootstrap plus live changes, schema changes, retention expiry, and changed transformation versions.
- Establish liveness after failures cease and required resources return. Simulation complements real filesystem/network tests and performance measurements.

## Research-to-implementation gates

1. Refine the workload and dependency boundary, trace the closest papers' related work, and select one measurable contribution.
2. Write the operator semantics, log/ownership specification, Delta feature matrix, publication state machine, and falsifiable experiment plan.
3. Build a reference interpreter and failure simulator before optimizing the runtime.
4. Implement a crash-tested single-node slice; then add replicated ingestion and distributed state ownership.
5. Implement fixed/independent policy baselines, then the joint controller and scale experiments.

Rust is a candidate for the runtime because explicit ownership and native execution suit this design, but language selection remains open. A prototype should begin with a small operator set and isolated Delta outputs. General SQL, unrestricted UDFs, automatic elasticity, and universal Delta compatibility require separate evidence and design work.
