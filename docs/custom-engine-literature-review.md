# Literature review for a custom streaming and lake engine

Research date: December 30, 2026. Scope: 25 primary research papers plus the Delta transaction protocol. This replaces the earlier framework-selection exercise.

The review examined selected full-text design, semantics, recovery, evaluation, and limitation sections, as identified below. It did not reproduce experiments, audit complete implementations, or establish an exhaustive novelty search. Paper results belong to their stated workloads and hardware; none validates the proposed engine's petabyte capacity.

The intended implementation owns ingestion, execution, scheduling, state, recovery, and Delta integration. Reading papers about existing systems does not select those systems as runtime dependencies.

## Execution and incremental semantics

### P01. Naiad: A Timely Dataflow System

Murray et al.; SOSP 2013. Read: §§2–3.5 and §§5–6. [Proceedings PDF](https://sigops.org/s/conferences/sosp/2013/papers/p439-murray.pdf)

- Established mechanism: asynchronous partitioned operators, logical timestamps, and progress frontiers permit selective coordination and iteration.
- Boundary: the prototype assumes its working set fits aggregate RAM; coordinated recovery and checkpointing affect latency. The evaluation is not a PB deployment.
- Design implication: explicitly track outstanding work and ownership. Frontier tracking is prior art; external-memory state and durable publication need additional design.

### P02. Differential dataflow

McSherry et al.; CIDR 2013. Read: §§3–5. [Proceedings PDF](https://www.cidrdb.org/cidr2013/Papers/CIDR13_Paper111.pdf)

- Established mechanism: signed changes over partially ordered versions, indexed traces, consolidation, and specialized incremental operators.
- Boundary: arbitrary operators can reconstruct whole collections; joins and deletion-aware aggregates can retain substantial state. Safe compaction requires progress information.
- Design implication: represent inserts and retractions directly and budget retained indexes. Incremental iteration and product-order versions are established ideas.

### P03. The Dataflow Model: A Practical Approach to Balancing Correctness, Latency, and Cost in Massive-Scale, Unbounded, Out-of-Order Data Processing

Akidau et al.; PVLDB 8, 2015. Read: §§1.1–2.3 and §3. [Proceedings PDF](https://www.vldb.org/pvldb/vol8/p1792-Akidau.pdf)

- Established mechanism: separate the computation, event-time windows, emission triggers, and interpretation of revised results.
- Boundary: heuristic watermarks can advance prematurely or stall. Worked semantics and production experience do not supply a universal throughput bound.
- Design implication: distinguish event time from execution progress and durability; make late-data corrections part of the operator contract.

### P04. DBSP: Automatic Incremental View Maintenance for Rich Query Languages

Budiu et al.; PVLDB 16(7), 2023. Read: §§2–4.4, recursive-query construction/cost discussion, and §8. [Proceedings PDF](https://www.vldb.org/pvldb/vol16/p1601-budiu.pdf)

- Established mechanism: algebraic incrementalization using streams, integration/differentiation, and integer-weighted collections.
- Boundary: a correct incremental plan need not be efficient; joins may retain full relations, and general recursion need not terminate. Full system evaluation is deferred.
- Design implication: use an algebraic reference model for operator correctness, then measure physical plans separately. Automatic incrementalization is prior art.

### P05. Shared Arrangements: practical inter-query sharing for streaming dataflows

McSherry et al.; PVLDB 13(10), 2020. Read: §§3–6.1. [Final proceedings PDF](https://www.vldb.org/pvldb/vol13/p1793-mcsherry.pdf)

- Established mechanism: partitioned multiversioned indexes, immutable batches, shared reader handles, and reader-constrained compaction.
- Boundary: sharing reduces isolation; slow readers retain history. The evaluation uses a single 40-core, 512-GB NUMA machine.
- Design implication: account for index sharing, reader lifetimes, and maintenance work explicitly. This is the final publication, rather than the earlier SOSP submission.

### P06. Flo: A Semantic Foundation for Progressive Stream Processing

Laddad et al.; PACMPL 9, POPL, Article 9, 2025. Read: §§3–6. [Author PDF](https://www.shadaj.me/papers/flo.pdf)

- Established mechanism: local operator contracts for eager execution and streaming progress, composed across dataflow graphs and bounded subcomputations.
- Boundary: semantic progress does not imply a numerical latency deadline, recovery guarantee, or capacity measurement.
- Design implication: require operator results to remain correct under different input chunkings and schedules; identify operators that legitimately require bounded input.

## Durability, snapshots, and recovery

### P07. Distributed Snapshots: Determining Global States of Distributed Systems

Chandy and Lamport; ACM TOCS 3(1), 1985. Read: §§2–4, including the model and correctness discussion. [Author-hosted PDF](https://lamport.azurewebsites.net/pubs/chandy.pdf)

- Established mechanism: markers capture process state and in-flight messages to form a consistent global cut without a common clock.
- Boundary: ordered reliable channels and eventual delivery are model assumptions. The algorithm does not itself provide durable storage or consensus.
- Design implication: independent shard snapshots and wall-clock timestamps cannot establish a recoverable cross-shard state.

### P08. MillWheel: Fault-Tolerant Stream Processing at Internet Scale

Akidau et al.; PVLDB 6(11), 2013. Read: §§6.1.1–6.2 and relevant §7.1 discussion. [Primary PDF](https://research.google.com/pubs/archive/41378.pdf)

- Established mechanism: persist deduplication identity, state, timers, and pending outputs atomically; acknowledge after commit; fence obsolete writers at storage.
- Boundary: the guarantees rely on atomic backing-store operations and controlled output delivery. Arbitrary external effects need cooperation.
- Design implication: define a recoverable state/output envelope and enforce ownership at the write boundary, including delayed requests.

### P09. Lightweight Asynchronous Snapshots for Distributed Dataflows

Carbone et al.; arXiv:1506.08603, 2015 preprint. Read: §§4–8. [Author preprint](https://arxiv.org/pdf/1506.08603)

- Established mechanism: align input barriers, snapshot operator state, and resume; cyclic graphs additionally log selected back-edge traffic.
- Boundary: FIFO blockable channels are assumed. Alignment can stall channels and increase buffering; asynchronous coordination does not eliminate blocking.
- Design implication: specify bounded alignment or in-flight logging. Do not label unrelated local checkpoints as a consistent snapshot.

### P10. Clonos: Consistent Causal Recovery for Highly-Available Streaming Dataflows

Silvestre et al.; SIGMOD 2021. Read: §§2.2–2.3, §§4–5, and §6.1. [Author PDF](https://asterios.katsifodimos.com/assets/publications/clonos-sigmod2021.pdf)

- Established mechanism: input and causal logs preserve determinants such as interleavings, timers, and external responses for local recovery.
- Boundary: unavailable determinants can require broader rollback. Exactly-once external delivery needs a cooperating sink protocol.
- Design implication: restrict operators to reproducible computation or persist relevant decisions. Recovery cannot simply rerun wall-clock reads and external lookups.

### P11. CORFU: A Shared Log Design for Flash Clusters

Balakrishnan et al.; NSDI 2012. Read: §§3.1–3.4. [Proceedings PDF](https://www.usenix.org/system/files/conference/nsdi12/nsdi12-final30.pdf)

- Established mechanism: sequencing, write-once storage, replication, hole resolution, and epoch sealing build a shared ordered log.
- Boundary: reserving a position does not durably append its payload. Flash-cluster assumptions are not an object-store protocol.
- Design implication: distinguish allocated, durable, and consumable positions; handle partial replication, failed appenders, and obsolete mappings.

### P12. FoundationDB: A Distributed Unbundled Transactional Key Value Store

Zhou et al.; SIGMOD 2021. Read: §§2.3–2.4.4 and §4. [Project PDF](https://www.foundationdb.org/files/fdb-paper.pdf)

- Established mechanism: separate transaction processing, replicated durable logging, and asynchronously updated storage; use epoch recovery and deterministic simulation.
- Boundary: transaction-system recovery does not eliminate log application work. Simulation does not establish real hardware performance or validate every OS contract.
- Design implication: distinguish durable ingest from materialization, and make controlled failure simulation an architectural requirement.

## Worker execution, state, and elasticity

### P13. Morsel-Driven Parallelism: A NUMA-Aware Query Evaluation Framework for the Many-Core Age

Leis et al.; SIGMOD 2014. Read: §§3–5. [Author PDF](https://db.in.tum.de/~leis/papers/morsels.pdf)

- Established mechanism: pinned workers execute bounded morsels, favor local NUMA work, and steal work when necessary.
- Boundary: single-server analytical execution; stateful operators still need concurrency-aware structures. Morsel size trades responsiveness against overhead.
- Design implication: use bounded cooperative work units as a scheduling baseline. Stream priorities and remote-state misses require additional policies.

### P14. FASTER: A Concurrent Key-Value Store with In-Place Updates

Chandramouli et al.; SIGMOD 2018. Read: §§6–7. [Research PDF](https://www.microsoft.com/en-us/research/wp-content/uploads/2018/03/faster-sigmod18.pdf)

- Established mechanism: a hash index and mutable/read-only/stable log regions combine hot in-place updates with colder log storage and asynchronous misses.
- Boundary: the unflushed tail can be lost; the evaluation excludes checkpointing, garbage collection, and recovery costs. Recovery monotonicity restoration is left as future work in this paper.
- Design implication: compare hybrid and sorted state layouts under real durability costs. A fast embedded store is not a stream commit protocol.

### P15. Megaphone: Latency-conscious state migration for distributed streaming dataflows

Hoffmann et al.; PVLDB 12(9), 2019. Read: §§3–5. [Author PDF](https://publications.systems.ethz.ch/files/publications/vldb19_magaphone_hoffmann.pdf)

- Established mechanism: timestamped ownership changes and progress frontiers enable migration of key bins with configurable granularity.
- Boundary: pending future work must migrate with state; the controller and general fault tolerance are separate concerns. Evaluation uses four machines.
- Design implication: define virtual shards, routing epochs, and handoff conditions before implementing elasticity. Fine-grained migration is established prior art.

### P16. Velox: Meta's Unified Execution Engine

Pedreira et al.; PVLDB 15(12), 2022. Read: execution/resource management in §4 and evaluation in §5. [Proceedings PDF](https://www.vldb.org/pvldb/vol15/p3372-pedreira.pdf)

- Established mechanism: encoded vectors, selection masks, lazy reads, memory accounting, spill continuations, and reusable operator structures.
- Boundary: an execution component does not supply distributed scheduling, recovery, optimization, or lake transactions. Warm-cache experiments are workload-specific.
- Design implication: define a small custom operator/data-plane interface with explicit memory and continuation contracts; do not adopt Velox as our runtime.

### P17. Disaggregated State Management in Apache Flink 2.0

Mei et al.; PVLDB 18(12), 2025. Read: §§3–6. [Proceedings PDF](https://www.vldb.org/pvldb/vol18/p4846-mei.pdf)

- Established mechanism: remote state, local caching, asynchronous access with per-key ordering, and durable-file references shared across checkpoints.
- Boundary: cache misses and asynchronous scheduling add cost. The logistics evaluation uses approximately 290 GB of state on six compute instances, not petabytes.
- Design implication: treat remote state as a measured tradeoff. File sharing requires precise ownership, reference tracking, and garbage collection.

### P18. Enjima: A Resource-Adaptive Stream Processing System

Fernando et al.; PACMMOD 3(6), Article 325, December 2025. Read: §§3–5 and conclusion. [Author PDF](https://cs.uwaterloo.ca/~kdaudjee/Daudjee-Enjima.pdf)

- Established mechanism: cache-aligned blocks, variable batching, bounded workers, and scheduling informed by cost, selectivity, backlog, and latency.
- Boundary: a single-machine engine; comparison settings disable Flink checkpointing and largely report average/event-marker latency. Distributed recovery is not established.
- Design implication: use adaptive batching as a baseline, then measure p99 latency with persistence, backfill, and failures enabled.

## Storage, materialization, and control

### P19. Delta Lake: High-Performance ACID Table Storage over Cloud Object Stores

Armbrust et al.; PVLDB 13(12), 2020. Read: §3, relevant §§4–5, and §6 metadata experiments. [Proceedings PDF](https://www.vldb.org/pvldb/vol13/p3411-armbrust.pdf)

- Established mechanism: immutable Parquet data plus a versioned action log, checkpoints, optimistic concurrency, and file statistics.
- Boundary: table correctness depends on the log and storage protocol; scanning every Parquet object is insufficient. Historical object-store assumptions must be checked against current storage semantics.
- Design implication: implement Delta as an interoperability protocol and budget metadata/file formation alongside computation. Use the current protocol for implementation details.

### P20. Boki: Stateful Serverless Computing with Shared Logs

Jia and Witchel; SOSP 2021. Read: §§4.1–4.5, relevant §5, implementation assumptions in §6, and §7.1 setup. [Author PDF](https://www.cs.utexas.edu/~witchel/pubs/jia21sosp-boki.pdf)

- Established mechanism: a compact metalog orders sharded records and coordinates index progress, read consistency, and reconfiguration.
- Boundary: the prototype replicates metalogs in DRAM and assumes a sequencer quorum stays alive. Its guarantees cannot be copied as whole-cluster power-loss durability.
- Design implication: separate bulk data transfer from small coordination records, while explicitly specifying durable media and failure assumptions.

### P21. Noria: dynamic, partially-stateful data-flow for high-performance web applications

Gjengset et al.; OSDI 2018. Read: §§4–5, §7 limitations, and selected §8 evaluations. [Proceedings PDF](https://www.usenix.org/system/files/osdi18-gjengset.pdf)

- Established mechanism: evict derived state, reconstruct it with ordered upstream queries, and reuse operators while changing the graph online.
- Boundary: reconstruction and joins require ordering invariants; lazy state can trigger extra reads. The experiments target read-heavy web workloads rather than lake ingestion.
- Design implication: distinguish evicted state from a legitimate empty result, and measure reconstruction storms before considering lazy state at scale.

### P22. WiscKey: Separating Keys from Values in SSD-conscious Storage

Lu et al.; FAST 2016. Read: §§3.2–3.4 and selected §4.1 experiments. [Proceedings PDF](https://www.usenix.org/system/files/conference/fast16/fast16-papers-lu.pdf)

- Established mechanism: keep keys and value addresses in a sorted index while appending values separately to reduce compaction traffic.
- Boundary: range reads gain random I/O; value garbage collection and crash ordering become explicit obligations. The evaluation uses a particular single-server SSD setup.
- Design implication: measure byte amplification and recovery together, including the cost of moving live values during reclamation.

### P23. In Search of an Understandable Consensus Algorithm

Ongaro and Ousterhout; USENIX ATC 2014. Read: §§5–6 and §8 evaluation framing. [Proceedings PDF](https://www.usenix.org/system/files/conference/atc14/atc14-paper-ongaro.pdf)

- Established mechanism: leader election, ordered replication, election restrictions, and coordinated membership changes preserve replicated-log safety.
- Boundary: a majority holding an older-term entry alone does not establish commitment; storage persistence and client retry behavior remain essential.
- Design implication: implement a known consensus specification and test it independently. Inventing a new consensus protocol is outside the proposed contribution.

### P24. Napa: Powering Scalable Data Warehousing with Robust Query Performance at Google

Agiwal et al.; PVLDB 14(12), 2021. Read: §§2–3, §§5–7, and §9. [Proceedings PDF](https://vldb.org/pvldb/vol14/p2986-sankaranarayanan.pdf)

- Established mechanism: separate ingestion from queryability, use bounded ingestion deltas, and advance a Queryable Timestamp after required background work. Adapt delta counts to resource/freshness tradeoffs.
- Boundary: the discussed p99 concerns chiefly query response latency, which differs from arrival-to-lake visibility.
- Design implication: a progress-based publication boundary is already close prior art. A proposed joint controller must outperform an appropriate Napa-like publication baseline.

### P25. Drizzle: Fast and Adaptable Stream Processing at Scale

Venkataraman et al.; SOSP 2017. Read: §§3.1–3.4 and §§5.1/5.5. [Author PDF](https://cs.nyu.edu/~apanda/assets/papers/sosp17.pdf)

- Established mechanism: separate processing from coordination, group scheduling decisions, and adapt group size from measured overhead.
- Boundary: checkpointing at group boundaries increases replay cost for larger groups; further checkpoint-interval decoupling is identified as future work.
- Design implication: adaptive batches and their recovery tradeoff are prior art. Common progress accounting should allow different execution and persistence cadences.

## S01. Delta protocol reference

Reviewed the pinned Delta 4.5.0 protocol sections for action reconciliation, transaction identifiers, feature negotiation, CDC, and reader/writer obligations. [Protocol](https://github.com/delta-io/delta/blob/v4.5.0/PROTOCOL.md)

A custom connector must reconstruct valid snapshots, respect supported protocol/features, and implement the relevant CDC action rules. Transaction identity can accompany table changes atomically. Unsupported required features must cause an explicit compatibility error; unknown optional fields follow the protocol's forward-compatibility rules. An initial feature subset must be stated and tested rather than advertised as universal Delta support.

## Synthesis and next reading

| Design question | Closest reviewed work | Consequence |
| --- | --- | --- |
| One representation for historical and live changes | P02, P03, P04 | Established foundation; specialize a useful operator subset |
| Exact completion and safe ownership transfer | P01, P07, P15 | Track in-flight work and routing epochs explicitly |
| Fast ingest with recoverable outputs | P08–P12, P20, P23 | Separate durable acknowledgement, recovery, and publication |
| Efficient custom workers | P13, P16, P18 | Vectorization and adaptive batching are baseline techniques |
| Larger-than-memory and reusable state | P05, P14, P17, P21, P22 | Bound retention, cache misses, reclamation, and reconstruction |
| Fresh queryable lake data | P19, P24, P25, S01 | Publication and checkpoint cadence are coupled cost decisions |

The resulting [research proposal](custom-engine-research-proposal.md) defines a candidate contribution and experiments. Further novelty work should trace citations and competing designs specifically around joint execution/checkpoint/publication control, adaptive file formation, and recovery-aware state retention. The reviewed corpus supports a focused hypothesis; it does not establish that the hypothesis is unprecedented.
