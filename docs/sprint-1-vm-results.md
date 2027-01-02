# A 1 GB job survived the loss of one worker VM

**January 1, 2027.** Two Ubuntu worker VMs and a third coordinator VM ran the custom engine over SSH and direct TLS. The hypervisor stopped worker B during the assigned job. Worker A recomputed the full input under a new lease. The result matched the single-worker baseline and the healthy pair across all 64 output groups. Each job produced one Delta data commit. **All three virtual machines shared one physical Mac.**

[Study plan](sprint-1-vm-plan.md) · [Amendment](sprint-1-guest-followup.md) · [Machine-readable audit](../artifacts/empirical/sprint-1-guests-03/audit.json) · [Runbook](../deploy/sprint1/lima-lab.md) · [166 tests and four model checks](../artifacts/empirical/validation-21/evidence.json)

## Final revision

| Case | Verified input records | Time through publication and first readback | Committed epoch |
| --- | ---: | ---: | ---: |
| [Paired smoke check](../artifacts/empirical/sprint-1-guests-03/followup/smoke/job/report.json) | 4,096 | 0.60 s | 1 |
| [One worker](../artifacts/empirical/sprint-1-guests-03/followup/one/job/report.json) | 62,500,000 | 27.43 s | 1 |
| [Two workers](../artifacts/empirical/sprint-1-guests-03/followup/paired/job/report.json) | 62,500,000 | 20.24 s | 1 |
| [Loss of worker B](../artifacts/empirical/sprint-1-guests-03/followup/loss/job/report.json) | 62,500,000 | 48.61 s | 2 |

Each full-size job generated the same 1,000,000,000 logical bytes at the workers using seed 101. No archived dataset was uploaded. Timings span the coordinator subprocess, including setup, generation, independent recomputation, retries, local Delta publication and readback. They exclude VM provisioning, inventory collection, the later verifier subprocess and the Mac audit. These are single observations per condition on a shared machine. They provide no reliable scaling ratio or throughput estimate.

**The paired job exchanged only 2,040 application bytes.** Workers reduced their half of the input to integer totals and sent 1,020 bytes each. [TCP observations](../artifacts/empirical/sprint-1-guests-03/paired-tcp.txt) show bidirectional traffic on port 9443. The 14-packet sample includes TLS setup. [Interface counters](../artifacts/empirical/sprint-1-guests-03/followup/paired/counters.json) also include management traffic. These measurements cannot establish raw network throughput, streaming latency or distributed Delta capacity.

## Failure and recovery

1. The [hypervisor observer](../artifacts/empirical/sprint-1-guests-03/hypervisor.jsonl) matched the three boot identities and the active worker process IDs and sessions to epoch 1. It forcibly stopped B and observed the coordinator and A still running.
2. The [coordinator trace](../artifacts/empirical/sprint-1-guests-03/followup/loss/job/trace.jsonl) recorded the SSH disconnect **20.92 seconds after the initial assignment**. This includes the time until injection and SSH liveness detection. It is not a direct measurement from the instant of power-off.
3. A new session on A received epoch 2 **0.29 seconds after disconnect detection**. It took another **26.89 seconds** to recompute and verify the result. No partial work was reused. The host observer measured 59.65 seconds from requesting the stop until the driver exited, including an additional independent verification. The two clocks were evaluated separately.
4. The Mac matched all [82 exported file checksums](../artifacts/empirical/sprint-1-guests-03/export.sha256), regenerated the source, checked both exchange receipts, compared the SQLite authority with the report, and read the local Delta snapshots. The auditor rejected duplicated VM identity and modified exchange byte counts. [Regression tests](../tests/test_guest_evidence.py) also reject an incorrect victim, a still-running guest and a wrong session. [All guests were removed](../artifacts/empirical/sprint-1-guests-03/teardown.log).

## What failed before this run

The [initial network](../artifacts/empirical/sprint-1-guests-01/failure.txt) failed before any assignment. We switched to [Lima user-v2](https://lima-vm.io/docs/config/network/user-v2/) and ran the [original paired job](../artifacts/empirical/sprint-1-guests-02/records/paired/verified.json). A two-pipe regression then showed that waiting for the first worker could hide a disconnection of the second for the whole lease. [The original test failed](../artifacts/empirical/sprint-1-guests-02/disconnect-before.txt). The updated coordinator observes all response channels concurrently. [The regression passed](../artifacts/empirical/sprint-1-guests-03/disconnect-after.txt). We repeated all healthy checks on that build before the VM-loss trial. The [source hashes collected in the coordinator](../artifacts/empirical/sprint-1-guests-03/sources/coordinator-build.txt) match the tested files.

## Recheck without starting VMs

```sh
uv sync --locked --extra validation --extra agentic
D=artifacts/empirical/sprint-1-guests-03
(cd "$D" && shasum -a 256 -c export.sha256)
.venv/bin/python -m experiments.guest_audit "$D" --output /tmp/guest-audit-new.json
cmp "$D/audit.json" /tmp/guest-audit-new.json
```

The [next independent-host experiment](../deploy/sprint1/README.md) should repeat this control with provider placement records and add a separate row-level redistribution workload over remote storage. The current design still depends on one coordinator and a local sink. It does not establish host-level resilience, service under continuous arrivals, agent-planning benefits, petabyte readiness or novelty.
