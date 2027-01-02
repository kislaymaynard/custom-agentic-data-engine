---
name: validate-data-cut
description: Investigate and validate a proposed source-cut or plan change in this custom streaming and Delta engine research project, preserving reproducible evidence and distinguishing coordination checks from end-to-end guarantees.
metadata:
  version: "0.1.0"
---

# Validate a data cut

Use this project workflow when proposing partitioned execution, snapshot/backfill coordination, or a plan/skill change. It supplies research instructions, not publication authority or permission to access a dataset.

1. Read the relevant contract and implementation boundaries in `docs/agentic-engine-design.md` and `README.md`. Identify the exact source snapshot/ranges, operator/skill version, state predecessor, ownership epoch and required output semantics. Do not fill unknown business semantics by inference.
2. Separate authoritative execution state from advisory memory. Check the origin, tenant scope, schema/operator versions and environment of reused evidence. Preserve conflicting and negative evidence; do not promote a summary or a similar past run to an exact-output cache hit.
3. Test exact coverage, identical/conflicting retries, stale epochs, changed snapshots, missing ranges and incorrect results against a separately defined reference. A receipt digest identifies content; it is not a correctness proof. Inspect what the implemented gate actually checks before describing its guarantee.
4. For measurements, freeze equal logical work, budgets, oracle and seeds. Use a new artifact destination, record source/configuration/runtime identities, and include verification, failures and drain/debt costs. Run performance jobs without overlapping tests or other benchmarks.
5. Report supported observations and counterexamples separately from extrapolations. Local deterministic worker tests do not establish LLM benefit, MCP interoperability, distributed recovery, PB capacity or patentability. Consult `docs/empirical-results.md` before describing the earlier scheduling hypothesis as successful.

For broader research, follow primary papers and actual patent claims, record the revision and reading depth, and map adverse overlap rather than optimizing the search for a novelty conclusion. For execution changes, use the existing focused tests and add counterexamples before performance optimization. Never overwrite earlier evidence or activate a production plan through this instruction file.
