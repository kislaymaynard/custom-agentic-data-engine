# Pinned Delta source: bounded implementation contract

December 31, 2026. This phase adds a custom local source reader, not Spark, Kafka, Flink or a Delta processing runtime. PyArrow decodes Parquet. The optional `deltalake` package is used as an independent snapshot oracle in tests and evidence runs, not to execute jobs. One added compatibility test also uses its writer solely to construct an independently produced fixture.

## Protocol reading and scope

Reviewed the official protocol's log entries, metadata, add/remove actions, reconciliation, reader requirements and CDF distinction at [revision 4546d99a54fc2f868d316f65c26d4e29ce2720bc](https://github.com/delta-io/delta/blob/4546d99a54fc2f868d316f65c26d4e29ce2720bc/PROTOCOL.md). This is a section-level implementation reading, not a complete conformance review. The reader deliberately supports only the following strict subset:

- Local tables with complete numbered JSON history from version zero through an explicit requested version; Reader 1 / Writer 2 only.
- Fixed five-column engine event schema; unpartitioned Parquet; immutable paths added once; `dataChange=true` only.
- No removes, rewrites, CDF, deletion vectors, column mapping, schema evolution, remote/absolute/encoded paths or checkpoint-only history. A checkpoint file can coexist with complete JSON history but is not consumed.
- Metadata/protocol occur once at version zero. Unknown actions/semantic fields and nonempty metadata configuration reject rather than being guessed safe. Recognized optional feature fields containing JSON null are treated as absent; non-null values reject.

This append-change interface is **not general Delta Change Data Feed**. Existing CDF rules and mutation reconciliation cannot be replaced by treating every Parquet addition as an insert. Rejecting these cases is intentional incompleteness, not protocol conformance for arbitrary Delta tables.

## Source cut and validation

Read immutable byte copies of the required log and data files, validate metadata and physical schema, and hash the exact bytes decoded. Bind table identity, exact version, all prefix log hashes and file identities into a source-cut digest. Recheck the captured log bytes before returning. Later versions do not change a previously materialized cut.

A cursor is the table identity, version and cut digest. Reading changes to an explicit later version verifies the old prefix against that cursor before returning added files after it. Missing history, changed old files/logs, another table or backward progress must reject. A repeated cursor/range yields identical content. This does not persist consumer acknowledgements or atomically commit a cursor with a downstream sink.

Materialize `(key, value)` pairs from a pinned cut into the trusted local control catalog. Bind the original Delta cut into the context, plan, receipt and advisory-memory scope; two versions with identical rows must still have distinct source identities. Bulk rows stay outside MCP arguments/results. Operator-configured local paths are not a model-accessible file tool.

## Validation before scale claims

Compare every complete snapshot and accumulated append range against both raw fixture events and an independent `deltalake` snapshot. Test empty/no-op versions, held historical cuts, multiple adds, missing logs/data, unsupported actions/features, unsafe paths, duplicate adds, changed files/history, wrong/backward cursors and strict caps. Run a real MCP job over a configured Delta cut and verify all output groups independently. Preserve fresh evidence paths and source hashes.

Default caps: 128 log versions, 128 files, 65,536 rows, 1 MiB/log entry file and 64 MiB total encoded source bytes. These are admission limits, not a hard RSS bound against malicious Parquet encodings. This implementation rereads the prefix and materializes rows. It is not a PB memory/recovery design, continuous background watcher, distributed source lease, retention pin or general streaming exactly-once guarantee. Trusted local storage must preserve committed files; digest checks do not supply authentication or prevent hostile concurrent filesystem races.

This contract was written before implementing the connector. It is a development plan, not independent preregistration. Existing negative performance findings and novelty limitations remain unchanged.

Development amendment: an independently written fixture exposed null-valued optional fields emitted by `deltalake`. The implementation now permits those recognized null placeholders only; it still rejects enabled features. The first unit run also caught a receipt-field assertion mismatch, which was corrected by adding an explicit `source_cut` field to receipts. The compatibility tests and the passing probe include these corrections. Updating the bounded-shard instruction to describe pinned Delta cuts is recorded as skill version 0.2.0; earlier evidence and its source copy are retained separately.
