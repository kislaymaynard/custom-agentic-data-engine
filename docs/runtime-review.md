# Local runtime review

**Historical review.** [Sprint 1](sprint-1-results.md) subsequently repaired both reproduced paths and reran the fault checks. The original findings below refer to the earlier implementation.

**Needs improvement.** Two reproducible failures matter before a verified job receipt can drive durable source progress. The reviewed runtime matches commit `765b41772bcdb58307c79a4d7673f6c2cb7433e5`. The additional activation specification is local. This is a research review of the working tree, with no GitHub review action or changes to runtime code.

## 1. High severity — an acknowledged retry can leave the engine unable to reopen

[DurableEngine.append, lines 185–200](../custom_engine/engine.py#L185-L200) updates its in-memory prefix only after writing and syncing the frame. If either operation raises, the writer stays usable even though some or all bytes may already exist. A retry of the same sequence passes validation. [Recovery, lines 378–401](../custom_engine/engine.py#L378-L401) then encounters an invalid frame or a duplicate.

| Injected after initialization | WAL bytes after error | Reported count | Count after successful retry | Reopen |
| --- | ---: | ---: | ---: | --- |
| Raise on sync after a complete write | 166 | 0 | 1 | Duplicate or gap |
| Write 17 bytes then raise | 17 | 0 | 1 | Corrupt frame |

These are Python-level injections with real temporary files. They differ from the earlier successful process-exit cases. The caller received an exception on the first attempt and a success on the second. There was no physical device fault. The result does not establish what any specific disk persists after a failed sync.

**Smallest correction.** Put the writer into an indeterminate state immediately on any exception after the append can start modifying the WAL. Refuse subsequent writes, checkpoints and publication until an explicit recovery procedure has established a trustworthy prefix. Surface an ambiguous append outcome to the caller. Preserve ordinary pre-write validation errors as recoverable. Test both injections with a previously acknowledged frame and require that the same instance never reports a successful retry. Device-level recovery needs its own failure contract.

## 2. High severity for direct Python callers — catalog edits can change receipt provenance

[ControlPlane.catalog, lines 78–79](../agentic_engine/control.py#L78-L79) returns the very dictionary stored in the authority. [Proposal creation, lines 96–105](../agentic_engine/control.py#L96-L105) copies its then-current value into the stored plan. [Execution, lines 154–158](../agentic_engine/control.py#L154-L158) checks a separate, earlier snapshot context, leaving the mutable source field unchecked. [Receipt construction, line 212](../agentic_engine/control.py#L212) uses that plan field.

The audit loaded version 2, changed only the version in the returned dictionary to 101, proposed a job and executed a real worker. All groups still matched version 2. The completed receipt reported version 101 with version 2's digest. The direct in-process API exposes this alias. A remote stdio client receives serialized data, so this reproduction does not demonstrate a remote attack.

**Smallest correction.** Keep the authoritative cut as a frozen cursor, serialize a fresh value on every outward path, and verify the complete plan binding against that cursor before starting fresh work. Test editing all fields of a returned catalog and ensure a new receipt matches the configured cut. Keep historical retry lookup separate from current execution permission. Reject a contradictory receipt at any future activation boundary.

## Evidence

The [audit program](../experiments/research_audit.py) uses disposable directories and records observations under `open_findings` in the [raw report](../artifacts/empirical/research-audit-02/audit.json). The [combined tests](../artifacts/empirical/validation-10/evidence.json) passed before these repairs exist. Their success provides no coverage of the two desired fixes. The [storage failure study by Rebello et al.](https://www.usenix.org/conference/atc20/presentation/rebello) explains why a simulated error or a successful restart alone gives limited evidence about device recovery.

## [RISK ASSESSMENT]

**High. Verdict — request changes before integration.** Keep this as a research prototype. Have a storage engineer review the ambiguous-write contract and a control-plane reviewer validate the binding of source identity to receipts before any automatic merge or publication path. An aggregate can be numerically correct and still belong to the wrong reported source version.

> **Improve this review?** If feedback seems incorrect or irrelevant, update the
> repository's `.agents/skills/custom-codereview-guide.md` (with the `/codereview`
> trigger), then re-request review. The reviewer reads the guide from the PR head.
>
> **Resolve with AI?** Install the
> [iterate skill](https://github.com/OpenHands/extensions/tree/main/skills/iterate)
> and run `/iterate`.
>
> Was this review helpful? React with 👍 or 👎.
