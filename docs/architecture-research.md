# Petabyte-scale streaming and Delta Lake: research and proposed design

This framework-based proposal is superseded by the user's requirement for a custom engine. Continue with the [paper review](custom-engine-literature-review.md) and [custom-engine research proposal](custom-engine-research-proposal.md).

Research date: December 30, 2026. Status: proposed architecture; application implementation has not started.

## Recommendation

Start with **Kafka → Spark Structured Streaming → Delta Lake on object storage**, using micro-batches for the lakehouse path. Use the same Spark SQL/DataFrame transformations for continuous ingestion, incremental Delta processing, and bounded historical backfills. Keep backfills on separate compute and coordinate their writes with live processing.

For a strict subsecond operational requirement, evaluate a separate Kafka → Flink or Spark Real-time Mode → serving-system path. Measure its latency separately from the time at which data becomes committed and queryable in Delta. This recommendation is an engineering judgment based on the capabilities and limitations below; achievable throughput requires benchmarks.

Provisional assumptions are seconds-level lake freshness, a distributed deployment, and cloud-neutral storage interfaces. Incoming rate, latency targets, cloud, source systems, mutation patterns, and budget remain open requirements.

## 1. Define the scale and latency

Petabytes stored and petabytes arriving every day imply very different infrastructure. These calculations use decimal units and uncompressed input; they exclude replication, serialization overhead, intermediate data, and output writes.

| Incoming volume | Average input throughput | Events/second at 1,000 bytes/event |
| --- | ---: | ---: |
| 10 TB/day | 0.116 GB/s | 115,741 |
| 100 TB/day | 1.157 GB/s | 1,157,407 |
| 1 PB/day | 11.574 GB/s | 11,574,074 |

At 1 PB/day, 72 hours of Kafka retention with three replicas represents **9 PB of payload copies before compression and storage overhead**. Broker retention must be a deliberate recovery and cost decision. Retained Bronze data can support longer historical replay, provided its event metadata and replay procedures are preserved.

Define separate p95/p99 objectives for producer-to-Bronze commit, producer-to-Silver visibility, operational response latency, and analytical query response time. Event-time lateness is another metric: delayed source events can be old even when processing is fast. Include peak rates, average/p99 record sizes, key skew, update/delete rates, and recovery objectives in sizing.

## 2. Engine choices and verified limits

| Option | Best fit | Main qualification |
| --- | --- | --- |
| Spark Structured Streaming micro-batches | Delta ingestion, SQL transformations, CDC, batch and streaming reuse | Benchmark end-to-end freshness, state, MERGE cost, and commit overhead |
| Spark 4.3 Real-time Mode | Low-latency Kafka processing with supported operators | Direct Delta source/sink and `foreachBatch` are unsupported |
| Flink plus Spark for the lake | Complex low-latency stateful operations alongside Delta processing | Adds another engine and operational surface |
| Managed Spark/Delta platform | Reducing cluster and platform operations | Evaluate provider-specific runtime, cost, governance, and feature availability |

Spark now has an open-source Real-time Mode; it is incorrect to assume all Spark streaming is micro-batched. Its supported sinks include Kafka and `ForeachWriter`, but not Delta. Its Kafka output can duplicate after recovery, so engine processing guarantees do not establish exactly-once delivery to every sink. [Spark 4.3 Real-time Mode](https://spark.apache.org/docs/4.3.0/streaming/real-time-mode.html)

The Delta 4.5 Flink connector is experimental and sink-only. Its tagged implementation uses scan-based primary-key lookup for upserts, with documented risk of near-full scans for UUID-like keys. Writer routing by table partition can also concentrate traffic. Qualify these behaviors before considering direct Flink-to-Delta writes at high rates. [Tagged connector README](https://github.com/delta-io/delta/blob/v4.5.0/flink/README.md), [primary-key lookup](https://github.com/delta-io/delta/blob/v4.5.0/flink/src/main/java/io/delta/flink/sink/mergestrategy/ScanLocator.java), [sink topology](https://github.com/delta-io/delta/blob/v4.5.0/flink/src/main/java/io/delta/flink/sink/DeltaSink.java)

## 3. Proposed data flow

```mermaid
flowchart LR
    Sources[Applications and database CDC] --> Kafka[Kafka]
    Kafka --> Ingest[Spark ingestion]
    Ingest --> Bronze[Bronze Delta: raw events]
    Bronze --> Validate[Validation and normalization]
    Validate --> Quarantine[Quarantine Delta]
    Validate --> Silver[Silver Delta: validated state]
    Existing[Existing Delta tables] --> DeltaRead[Snapshot or Change Data Feed]
    DeltaRead --> Validate
    Silver --> Incremental[Incremental transformations]
    Incremental --> Gold[Gold Delta: analytical datasets]
    Bronze --> Backfill[Isolated historical backfill]
    Backfill --> Reconcile[Stage and reconcile]
    Reconcile --> Silver
    Kafka -. Optional subsecond processing .-> Hot[Flink or Spark Real-time Mode]
    Hot --> Serving[Operational serving system]
```

- **Bronze:** append raw payloads and source positions for reproducible replay. Preserve malformed data with an error reason.
- **Silver:** validated events or current entity state; apply ordered CDC upserts/deletes when the workload needs them.
- **Gold:** query-oriented projections and aggregates, with a defined correction policy for changed input.
- **Existing Delta:** use a snapshot for bounded processing and Change Data Feed (CDF) for incremental mutations. Ordinary Delta streaming reads suit append-only sources; `skipChangeCommits` skips changed commits and cannot substitute for CDC. [Delta streaming](https://docs.delta.io/delta-streaming/)

## 4. Candidate version baseline

The tagged Delta 4.5.0 release explicitly supports Spark 4.3.0, 4.2.0, and 4.1.0. A candidate open-source baseline is **Spark 4.3.0 + Delta 4.5.0**, with Scala 2.13 artifacts. Use the explicit Delta coordinate `io.delta:delta-spark_4.3_2.13:4.5.0`; resolve the Kafka connector for the matching Spark version. These are candidates for integration testing, not a production qualification. [Delta 4.5.0 release](https://github.com/delta-io/delta/releases/tag/v4.5.0), [Spark Kafka integration](https://spark.apache.org/docs/4.3.0/streaming/structured-streaming-kafka-integration.html)

Pin the full runtime, Java version, Hadoop filesystem dependencies, broker release, and enabled Delta table features together. The general Delta compatibility matrix currently trails tagged releases, so dependency decisions must cross-check release notes. [Compatibility matrix](https://docs.delta.io/releases/)

On S3, Delta 4.5 native conditional commits require Hadoop 3.4.2+ and matching `hadoop-aws`. Select one compatible commit-coordination mechanism for every writer to a table; coordinate any migration from older or DynamoDB-backed writers. Validate the corresponding guarantees for Azure, GCS, or other object storage. [Delta 4.5.0 release](https://github.com/delta-io/delta/releases/tag/v4.5.0), [storage requirements](https://docs.delta.io/delta-storage/)

## 5. Correctness contracts

These requirements should drive implementation and failure tests.

1. **Preserve source identity.** Retain event ID, business key, operation, source sequence, source incarnation where relevant, schema ID, event/ingestion timestamps, and Kafka topic/partition/offset. Offsets order one partition; they are not a global business version. Configure initial offsets explicitly and keep data-loss detection enabled. [Spark Kafka source options](https://spark.apache.org/docs/4.3.0/streaming/structured-streaming-kafka-integration.html)

2. **Separate transport retries from duplicate business events.** Stable checkpoints and the native Delta sink support retry-safe ingestion. A producer can still publish the same logical event more than once. Custom `foreachBatch` writes require explicit idempotency. Resetting a checkpoint resets batch IDs; a new transaction application ID avoids skipped writes but does not deduplicate historical replay. [Delta streaming writes](https://docs.delta.io/delta-streaming/)

3. **Make CDC deterministic.** Store the last accepted source version and apply only newer changes. Reduce complete after-images to one deterministic final change per key per micro-batch. Partial updates require applying the changes in order. Multiple source rows matching one target update can make MERGE ambiguous. Never interpret absence from an incremental batch as a deletion. [Delta MERGE semantics](https://docs.delta.io/delta-update/)

4. **Preserve delete ordering.** Recommended current-state representation: retain `is_deleted` and the last source version, exposing live rows through a view. Physically removing all version information lets an older replayed update resurrect a deleted key. Tombstone lifetime must cover the permitted replay/backfill horizon; physical erasure requirements need a corresponding retention policy.

5. **Bound analytical state.** Define watermarks and time bounds for windows, deduplication, and stream joins. Retain a path to correct very late analytical events. Do not silently discard authoritative CDC solely because event time is old. Evaluate RocksDB state storage and checkpoint I/O for large state. [Spark state and watermark APIs](https://spark.apache.org/docs/4.3.0/streaming/apis-on-dataframes-and-datasets.html)

6. **Treat CDF as retained history.** Enable it before required changes occur. Handle inserts, deletes, preimages, and postimages; summing postimages alone double-counts updates. A fresh CDF stream without a starting position first emits the current snapshot as inserts. CDF expires with retention and cleanup; archive changes if permanent history is required. [Delta CDF](https://docs.delta.io/delta-change-data-feed/)

7. **Plan publication across outputs.** The portable open-source baseline uses table-scoped transactions. Silver, quarantine, and Gold can become visible at different times. Where readers require coordinated publication, use retryable writes plus a completion manifest or a deployment-specific transaction feature. [Delta transaction scope](https://docs.delta.io/delta-faq/)

8. **Version transformations and migrations.** Validate schema changes and checkpoint compatibility explicitly. For changed transformation logic, a source-version check alone will reject equal-version reprocessing; use a staged rebuild and publication policy. Backfills must not overwrite newer live CDC. Handle concurrent write conflicts and test overlapping keys. [Delta concurrency](https://docs.delta.io/concurrency-control/)

## 6. Scaling and operations

- **Measure each bottleneck.** Source partitions, broker disks/network, Spark execution, shuffle, state/checkpoint storage, object storage, table commits, and downstream serving can each limit throughput. Add resources based on measured saturation and skew. Choose Kafka partition counts from benchmarks; adding partitions can change key routing. [Kafka operations](https://kafka.apache.org/44/operations/basic-kafka-operations/)
- **Make durability explicit.** A candidate Kafka baseline is replication factor 3, `min.insync.replicas=2`, producer `acks=all`, and idempotence. Test failure behavior and choose retention to cover outage plus catch-up time. Kafka transactions alone do not coordinate arbitrary external sinks. [Kafka topic settings](https://kafka.apache.org/44/configuration/topic-configs/), [delivery semantics](https://kafka.apache.org/44/design/design/)
- **Control admission.** Tune Kafka offset limits and Delta file/byte limits per trigger against sustainable compute. Limits bound work; they do not create capacity. Large CDF commits can remain indivisible rate-limiting units. [Spark Kafka integration](https://spark.apache.org/docs/4.3.0/streaming/structured-streaming-kafka-integration.html), [Delta CDF streaming](https://docs.delta.io/delta-change-data-feed/)
- **Design the table layout.** Choose date partitioning or liquid clustering from query and mutation patterns. Avoid high-cardinality directory partitions. Liquid clustering is incompatible with partitioning and ZORDER on the same table; validate protocol support for every engine. [Partition guidance](https://docs.delta.io/best-practices/), [liquid clustering](https://docs.delta.io/delta-clustering/)
- **Budget maintenance.** Benchmark file-size targets and compact affected data incrementally. Auto-compaction runs synchronously after writes, so measure its ingestion impact. Set log, deleted-file, and CDF retention from recovery requirements before scheduling VACUUM. [Compaction behavior](https://docs.delta.io/optimizations-oss/), [cleanup](https://docs.delta.io/delta-utility/)
- **Keep live capacity available.** Isolate backfill and maintenance compute, then coordinate table writes as well. If effective processing capacity is twice the incoming rate, a six-hour backlog takes approximately six hours to drain. Recovery depends on excess capacity, not total capacity.
- **Observe freshness and correctness.** Track lag age/bytes, p95/p99 visibility latency, batch duration, state size, checkpoint duration, commit conflicts, small-file growth, stale CDC, quarantine counts, and reconciliation failures. Include storage throttling and encryption-service quotas in infrastructure tests. [S3 scaling considerations](https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance.html)

Cost estimates should include compressed broker replicas, all lake layers, retained historical files/CDF, checkpoint writes, shuffle, compaction, cross-zone traffic, and serving capacity. Cloud and workload choices are needed before estimating dollars or worker counts.

## 7. Implementation sequence

1. **Capture the workload contract:** stored volume versus daily ingestion, peak bytes/events, sources and schemas, latency percentiles, append/CDC mix, recovery horizon, cloud, query patterns, and budget.
2. **Build one working slice:** configurable Kafka ingestion → Bronze → validated Silver, plus snapshot/CDF input from an existing Delta table. A provisional language choice is PySpark with Spark SQL/DataFrame built-ins; select Scala/Java if custom JVM stateful processing is required.
3. **Prove correctness:** duplicate replay, out-of-order update/delete/reinsert, partial updates, driver failure immediately after commit, checkpoint reset, expired Kafka/CDF history, schema migration, and live CDC during backfill.
4. **Add operations:** metrics, quarantine replay, staged backfill, incremental Gold processing, maintenance, checkpoint lifecycle, and deployment configuration for the selected platform.
5. **Qualify distributed scale:** ramp representative load, measure peak and sustained throughput, run a sustained soak test, and inject failures while measuring recovery. Publish measured results with hardware, dataset shape, skew, mutation rate, and costs.

A local prototype will establish functionality. Petabyte-scale throughput and its latency target require distributed workload-specific validation; no capacity claim has been established by this research.
