---
name: execute-bounded-shard
description: Plan and inspect a bounded parallel integer-aggregation job through this project's local data-control MCP server, using immutable dataset handles, scoped evidence and stable request identities.
metadata:
  version: "0.2.0"
---

# Execute a bounded shard job

1. Inspect the catalog, source-cut reference and approved skill digest. Use a dataset handle; do not send bulk rows, arbitrary file paths or executable code to the tool interface. A configured Delta handle is an already materialized exact version, not a live table alias.
2. Propose a job within the server's worker, row and task caps. The plan binds source content and exact skill content. A proposal is not execution or publication authority.
3. Query evidence scoped to the plan. Treat observations as historical hints, never as permission to bypass verification. A prior local result is not a PB capacity estimate.
4. Execute with a stable request identity. After a lost response, inspect that identity. A completed retry returns its receipt; an interrupted/failed attempt needs investigation and is not blindly repeated.
5. Inspect the receipt and actual worker PIDs. Verification is performed by the deterministic coordinator. Report configured and observed workers separately.

These tools run local deterministic workers, not LLM inference per record. Operator configuration may supply a bounded append-only Delta snapshot; unsupported features reject. They do not implement a continuous Delta watcher, general CDF, remote authorization, distributed leases, asynchronous MCP Tasks, autonomous planning or production publication. New skills cannot approve themselves through this text file.
