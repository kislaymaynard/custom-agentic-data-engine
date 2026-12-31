# Control-plane crash-boundary validation

December 31, 2026. This phase tests the existing local agent-tool authority, not a new scheduling algorithm or a patentability claim. It adds test-only constructor fault hooks; MCP clients cannot select faults. No model calls or external processing frameworks are involved.

## Contract and experiment

A request must be persisted before work starts. A checked artifact must be flushed before a completed receipt is committed. The completed receipt and its advisory verified observation must commit in one SQLite transaction. A lost response after that transaction must not cause a second execution. Unfinished attempts become `interrupted` after restart and refuse blind retry, even if an orphan artifact exists.

The implementation uses SQLite WAL with `synchronous=FULL`, an exclusive local owner lock, and file/directory `fsync`. These are established mechanisms, not proposed inventions. New hooks mark four actual implementation boundaries. The subprocess uses `os._exit(73)` without orderly service cleanup:

| Exit boundary | Expected recovered status | Artifact files | Verified observations |
| --- | --- | --- | --- |
| Running request committed, before workers | interrupted | 0 | 0 |
| Verified artifact flushed, before receipt transaction | interrupted | 1 orphan | 0 |
| Receipt and observation written, before transaction commit | interrupted | 1 orphan | 0 |
| Receipt transaction committed, before response | completed | 1 referenced | 1 |

The probe repeats every boundary with seeds 101, 202 and 303. Each job has 2,048 synthetic integer pairs, eight tasks and two local spawned workers, except the first boundary exits before workers start. After each abrupt exit a new owner opens the same workspace, checks request state and memory, and compares every available artifact against a separate sorted/grouped full-source reference. A guard makes any worker re-execution during retry fail the check. Completed retries must return the identical stored receipt without duplicating memory; interrupted retries must reject.

The four-boundary regression test passed before this document was written. These expectations are recorded before the separate twelve-case evidence run, but this is not independent preregistration or a blind experiment. It is a deterministic fault-injection correctness check, not a performance comparison. Existing evidence is preserved in separate directories.

## Evidence

- [Raw twelve-case evidence](../artifacts/empirical/control-recovery-01/evidence.json): all twelve child processes exited with code 73 at their selected boundary. All recovered statuses, artifact counts and observation counts matched the table. Nine artifacts matched the independent full-source reference. All twelve retry guards passed without worker execution.
- The three uncommitted receipt transactions recovered with **zero verified observations**, despite both receipt and observation SQL statements having executed before the abrupt exit. The three committed-but-unanswered requests recovered the original receipt and exactly one observation each.
- [Full validation](../artifacts/empirical/validation-05/evidence.json): **96 tests passed**, with no skips, plus the four bounded recovery-model commands. The new regression covers all four crash boundaries in one test with per-boundary subtests; twelve probe cases are not twelve additional unit tests.
- [Fresh stdio MCP integration](../artifacts/empirical/mcp-bridge-02/evidence.json) also passed after adding the hooks: 16,384 rows, two observed data-worker processes, full-source reference equality and unchanged receipts/memory across ordinary restart. The hooks are not exposed as MCP arguments.

These results support the tested local process-exit contract only. This is not evidence that agent reasoning improves recovery, because no model reasoning occurred.

## Limits and next gate

The hooks kill the control process after worker completion (or before worker launch), not during a worker operation. They do not test SIGKILL at arbitrary instruction boundaries, orphan worker termination, power failure, media corruption, full disks, corrupt SQLite files, distributed leases, remote storage or adversarial multi-user access. An interrupted artifact is deliberately not adopted as committed output, and orphan collection is not implemented. Retrying with a new identity is a new attempt, not an automatic exactly-once guarantee.

The next source-data gate is a narrow, explicitly supported Delta snapshot/change reader with version-pinned source cuts and an independent reader oracle. Model-driven planning separately needs a chosen provider/model, explicit data-access boundaries and equal-budget held-out comparisons. Neither gate is completed by this crash test; no PB capacity, speedup, novelty or patent priority follows from it.

## Reproduce

```sh
uv run --extra validation --extra agentic python -m experiments.control_recovery_probe --output artifacts/empirical/control-recovery-new
uv run --extra validation --extra agentic python -m experiments.validate --output artifacts/empirical/validation-new
```

Use fresh output directories. Runtime SQLite state, artifacts, child stdout/stderr, source hashes and receipts are retained for inspection. Recorded local process exits are not an independently timestamped invention record.
