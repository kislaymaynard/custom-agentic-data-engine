# Sprint 1 · Distributed execution foundation

**Follow-up.** See the later [three-VM study](sprint-1-vm-results.md) for the first guest network and forced VM-stop evidence. The scope below describes the original loopback study.

**January 1, 2027 · Local correctness passed. Remote qualification remains open.** We verified the two runtime repairs, a direct exchange between two worker processes and recovery into a single local Delta table. The next test uses three actual machines. No cloud resources were created.

[Study plan](sprint-1-plan.md) · [First matrix](../artifacts/empirical/sprint-1-local-01/trials.json) · [Repeated matrix](../artifacts/empirical/sprint-1-local-02/trials.json) · [Test record](../artifacts/empirical/validation-20/evidence.json) · [Three-machine runbook](../deploy/sprint1/README.md)

## Findings

| Decision | Observations | Scope |
| --- | --- | --- |
| F4a, ambiguous writes | Both the 17-byte partial write and the sync failure blocked retries. Reopening dropped the incomplete frame and kept the intact frame in the respective runs. The tests also preserved a previously acknowledged frame. | Python fault injections against real local files. Failed hardware and power loss remain untested. |
| F4b, provenance | Editing every exposed cursor field no longer changed the resulting receipt. A contradictory persisted plan was refused before work. An already completed receipt was retrievable after removing the source from the catalog. | Direct Python call and pinned local Delta cut. No retroactive correction to any historical receipt. |
| D0, independent checks | Tests rejected missing and duplicate splits, altered input hashes, invalid epochs, wrong groups, crossed endpoints, fabricated transfer receipts, deadline violations and a report contradicting the journal. | Trusted hosts and pinned code. These checks cannot prove that an actively dishonest host performed the claimed work. |
| D1-local, direct exchange | Three paired runs matched their single-worker references. Each processed 1,048,576 logical rows and produced 64 verified aggregate rows. | One host, two processes, local TCP with mutual TLS. No remote source, bulk transfer or speedup measurement. |
| D2-local, recovery | Three worker exits recovered and three valid but delayed responses were rejected. Three additional coordinator exit tests recovered after the decision, WAL sync or Delta commit. | Reassignment recomputed the full job. One coordinator, one local disk, one data commit per job. No VM or coordinator host failover. |

The [corrected baseline fixture](../artifacts/empirical/sprint-1-before/corrected-fixture.txt) failed four of five tests before repair. The [first fixture](../artifacts/empirical/sprint-1-before/regressions.txt) had two macOS temporary-path setup errors. We resolved the path and reran it before patching. See [repair tests](../tests/test_runtime_repairs.py) and the [repeat of the original audit](../artifacts/empirical/research-audit-03/audit.json). The earlier reports describe the original code.

## What happened on the wire

```text
                   frozen job + lease epoch
             coordinator ────────────────┐
                   │                     │
             worker A               worker B
             first half             second half
                   │   odd key sums  →   │
                   │   ← even key sums   │
              even keys               odd keys
                   └───────┬─────────────┘
                     verify both splits
                    conditional decision
                    local WAL and Delta
                 independent table readback
```

- The [runner](../agentic_engine/pilot.py) starts a fixed [worker](../agentic_engine/pilot_worker.py) in isolated Python, either locally or through an SSH alias. Each process registers a session, boot ID, PID and temporary certificate. An SSH run rejects shared boot IDs. It assigns a disjoint half-open row range to each worker.
- For each row index i, the worker encodes two signed 64-bit integers. The key is (17i + seed) mod 64. The value is seed plus (i + 1), negated on the increment term when i is divisible by three. The input is generated in 64 KiB blocks. The [independent reference](../agentic_engine/pilot_verify.py) advances the key by recurrence and encodes integers separately. Both use the same workload specification and SHA-256.
- Protocol v1 uses one canonical JSON object per newline, capped at 64 KiB per frame. Each worker reduces its own split and sends 32 partials to the peer over a direct socket using [Python TLS](https://docs.python.org/3/library/ssl.html) and the exact peer certificate from registration. The frame binds the job, epoch, sessions, sender and receiver. The verifier reconstructs both frames and checks each sender and receiver digest, byte length and final group.
- The [journal](../agentic_engine/pilot_journal.py) locks a single coordinator workspace. It issues increasing epochs, rechecks expiry under the write lock after verification and records one decision in SQLite. A duplicate acknowledgement returns the same decision. On reopen, any outstanding lease is retired. Only the coordinator writes Delta. Its export reconciles the WAL against the decision before publishing. The SQLite decision and Delta commit are separate operations. Publication can lag a decision after a crash.
- The verifier compares the report against the journal, recomputes the workload, resolves the active file through the independent Delta reader and checks every row with a synchronous Parquet read. A first smoke test stalled at Arrow thread-pool shutdown after printing success. The synchronous single-file read and a separate-process timeout regression addressed that failure for this sink. The reader is deliberately limited to this one-file, append-only contract.

## Results and limitations

The study executed one baseline, one paired job, one worker-exit case and one delayed-result case for each of seeds 101, 202 and 303. Case order rotated. Both sweeps passed all 12 cases. The second added the journal-to-report consistency check. [Final raw evidence](../artifacts/empirical/sprint-1-local-02/summary.json) includes checksums of the reports, journals, traces and tables. Each completed job published Delta version 1. The retry cases required epoch 2. Output group digests matched across the four cases for each seed.

The paired jobs sent **828 and 860 application bytes** in opposite directions per 16 MiB input. These lengths exclude TLS, control messages and framing outside the application protocol. Local generation and early aggregation make this a poor test of raw ingestion or bandwidth. Neither sweep is independent hardware replication. Trial times include orchestration and verification and cannot establish production capacity.

[The SSH control](../artifacts/empirical/sprint-1-checks-01/ssh.json) used a real OpenSSH client and an isolated loopback test server with two authenticated registrations. Both sessions reported one boot ID. The coordinator refused the job before assignment. An initial attempt using the system SSH daemon over a private pipe failed during macOS audit setup. No system service or configuration was changed. The separate [inventory tests](../tests/test_pilot_inventory.py) use mocks. CloudFormation passed offline lint only.

## Reproduce

Use Python 3.12+, OpenSSL, a supported POSIX host and the locked dependencies. Choose fresh destinations for all commands.

```sh
uv sync --locked --extra validation --extra agentic
.venv/bin/python -m experiments.validate --output artifacts/empirical/validation-next
.venv/bin/python -m experiments.research_audit --output artifacts/empirical/research-audit-next
.venv/bin/python -m experiments.sprint_one --output artifacts/empirical/sprint-1-local-next
.venv/bin/python -m agentic_engine.pilot_verify artifacts/empirical/sprint-1-local-next/101-paired
```

The verifier regenerates records and compares the recovered artifact. It does not reuse the worker implementation. IDs and timings vary. The [runner](../experiments/sprint_one.py) archives raw trials and the [test suite](../tests/test_pilot.py) includes the failure injections.

## Next decision

Run the [1 GB three-machine pilot](../deploy/sprint1/README.md) on authorized infrastructure. Record independent host and network evidence and compare against a matching single-worker baseline. Then schedule a separate loss of a worker VM. A subsequent network stress study must force rows across the network and retain a remote source and destination in timing. Long-lived agents, multi-host commit authority, streaming offsets, performance scaling, petabyte feasibility and patent novelty all remain open.
