# Delta source and agent-tool integration results

December 31, 2026. The custom engine now has a **bounded local append-only Delta source**, with explicit snapshot versions and resumable append cursors. It is connected to the local MCP job authority through materialized source handles. This completes a narrow source-integration gate, not a general Delta/CDF, continuous-streaming or PB-scale gate.

## Implemented contract

`custom_engine/delta_source.py` parses the numbered JSON log itself and decodes referenced Parquet bytes with PyArrow. It does not use `deltalake` to plan or execute production reads/jobs. `DeltaSource.snapshot(version)` returns an immutable materialized cut. `DeltaSource.changes(cursor, until)` verifies the retained prefix and returns added files after the cursor, plus the ending snapshot. Versions are explicit; there is no implicit latest-version race or background watcher.

Each cursor binds table identity, version, all prefix log hashes and data-file content identities. The digest covers the exact encoded files used for decoding, not just projected aggregation rows. Captured logs are rechecked before returning. Historical log changes, modified old data, another table, backward progress and missing required files reject. A cursor is an integrity/context value in a trusted local process, not an authenticated capability or storage-retention lease.

Supported: Reader 1 / Writer 2, complete JSON history, fixed event schema, unpartitioned immutable Parquet additions with `dataChange=true`, metadata/protocol only at version zero. Unsupported: mutations/removes, CDF, rewrites/compaction, schema evolution, enabled feature fields, remote/absolute/encoded paths, symlinks and checkpoint-only histories. Recognized null optional feature placeholders are treated as absent. The [protocol reading and frozen-scope plan](delta-source-plan.md) records the exact upstream revision and development amendments.

`ControlPlane` accepts a materialized cut as an operator-configured dataset. Its catalog and receipts expose the source cursor; contexts, proposals and advisory-memory scope bind it. Even a later no-op version with identical projected rows gets a different context. The materialized copy is immutable while the server runs; it does not continuously refresh when the source table advances. Existing completed receipts remain historical receipts, not permission to execute a stale plan against a different cut.

## Captured evidence

- [Final probe manifest](../artifacts/empirical/delta-source-03/manifest.json) and [raw evidence](../artifacts/empirical/delta-source-03/evidence.json): three seeds, each with 8,192 synthetic events in four published batches. **15 snapshots** (including three empty cuts) match every raw-fixture column and independent `deltalake` snapshots. **12 append ranges** accumulate to the same exact rows, with identical retry and empty same-cursor checks. The 24,576 unique synthetic rows are a correctness fixture, not a scale benchmark.
- Six deliberately dropped/duplicated-row negative controls are detected by the full-row comparison. Serialized cursors are reloaded between ranges. This is not a crash-safe consumer acknowledgement or atomic cursor/sink transaction.
- Real stdio MCP jobs process version 2 (**4,096 rows / eight tasks**) and version 4 (**8,192 rows / sixteen tasks**), each with two started and two observed data-worker PIDs. All output groups match an independent raw-fixture aggregation; artifact hashes match. Receipts and identical retries survive server restart, version-2 memory does not leak into version 4, and a stale unexecuted version-2 plan rejects against the new catalog cut. The SDK logs that deliberate rejection as an exception and returns the expected error result; the probe checks it explicitly.
- [Final validation](../artifacts/empirical/validation-08/evidence.json): **116 tests pass, no skips**, plus four bounded-model commands. Twenty new source tests include independently written table compatibility, all-column independent reads, unsupported features, absent history/data, duplicate/unsafe paths, changed bytes, capture-time log changes, no-op versions, caps and source-scoped memory. Existing process-crash regressions still pass.

The optional validation package writes one independent fixture in a unit test; it never runs a data-plane job. Earlier runs remain preserved in `delta-source-01` / `validation-06` and `delta-source-02` / `validation-07`, with source copies for both earlier probes. The final probe uses bounded-shard skill version 0.2.0 and additionally binds the engine module that supplies the source schema/event validator into its code digest. No source workload, model or benchmark was tuned to demonstrate a speedup.

## Run it

```sh
uv sync --locked --extra validation --extra agentic
uv run --extra validation --extra agentic python -m experiments.delta_source_probe --output artifacts/empirical/delta-source-new
uv run --extra validation --extra agentic python -m experiments.validate --output artifacts/empirical/validation-new
```

For an MCP host, configure the server with a local table and exact version:

```sh
uv run --extra agentic python -m agentic_engine.mcp_server \
  --workspace artifacts/local-delta-agent-state \
  --delta-table artifacts/empirical/delta-source-03/source-101/delta \
  --delta-version 4
```

The exposed handle is `delta-pinned`. Paths/version are operator-side CLI configuration, not tools that a model can redirect. Choose a fresh workspace/output to preserve evidence; stdio waits for an MCP host, not interactive shell commands.

## Remaining limits

The reader scans the entire required prefix and materializes rows. Default caps are 128 versions, 128 files, 65,536 rows, 1 MiB/log file and 64 MiB total encoded source bytes; these are not hard RSS bounds for hostile compressed data. Logs/data are trusted to follow immutable commit rules. Byte copies and digests are not hostile-filesystem isolation, source retention or authentication. Checkpoint-only history and vacuumed files fail closed rather than being reconstructed.

No persistent consumer offset is atomically committed with an external sink. The job artifact is not a Delta commit. There is no distributed ownership, data-local remote scheduling, source GC coordination, state migration, PB throughput or autonomous planner result. This phase introduces no novelty or patentability conclusion; the mechanisms are established source-cut, versioning and incremental-read techniques.

The next bounded gate is durable source-cursor activation tied to a verified local output receipt, including lost responses and process crashes. Continuous polling/backpressure and bounded-state processing must follow with separate evidence rather than being implied by the append cursor API.
