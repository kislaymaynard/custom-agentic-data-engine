# Sprint 4 · What survives a worker or coordinator exit?

**All 112 jobs produced 32 verified rows and one Delta data commit each.** Across two sweeps we interrupted 80 jobs. Each worker loss or revoked response required one new 1 MiB assignment. Each mid-job coordinator exit required two. A coordinator exit after the Delta commit required no new assignments. These observations support selective retry for the tested process failures on a single physical host.

[Plan](sprint-4-plan.md) · [Abrupt disconnect addendum](sprint-4-disconnect-plan.md) · [First audit](../artifacts/empirical/sprint-4-guests-01/audit.json) · [Observer plan](sprint-4-observer-plan.md) · [Repeat audit](../artifacts/empirical/sprint-4-guests-02/audit.json) · [Reproduction](../deploy/sprint1/recovery-lab.md)

## How recovery works

The [Sprint 3 shared queue](sprint-3-results.md) placed work as workers became free. The [new ledger](../agentic_engine/shard_ledger.py) records a shard's owner before sending its bytes. Each ticket binds the job, generation, attempt number, key, worker and boot ID. SQLite constraints allow one live assignment per worker and at most one accepted result per key. A file lock excludes a second coordinator on the same disk. The coordinator verifies a receipt against the reference before accepting the result. Only verified results can supply the 32 output rows.

```text
pending → issued → verified and accepted → one coordinator publishes the full result
             │
             └── loss, revocation or restart → retire ticket → reissue only unfinished work
```

The [experiment](../experiments/shard_recovery.py) permits one active 1 MiB shard per worker. After reopening the journal, a new coordinator retires active attempts, retains accepted rows and issues new tickets for outstanding keys. A late response carrying a retired ticket cannot replace its successor. The existing sink reconciles a durable commit when the caller exits before receiving acknowledgement.

**Scope of the bound.** The ledger limits outstanding authorizations. Extra assigned bytes equal the number of attempts beyond 32 times 1 MiB. These counts include interrupted writes. Actual bytes delivered to a killed process are unknown. The bound does not measure all copies in memory, work still running on an isolated machine, source reads on restart, or physical traffic. A repeated failure could incur the bound again.

## What failed and what was recovered

Each row covers four fixed-partition jobs and four queue jobs per sweep. Times below are first-sweep medians from process launch through verified publication, in milliseconds. The supervisor restarts only at the designated exit codes.

| Injection | Fixed | Queue | Reassigned per job | Observed result |
| --- | ---: | ---: | ---: | --- |
| B exits after computing its fourth shard | 724 | 731 | 1 MiB | Receipt without value, SSH exit 71, A supplies verified replacement |
| B stops halfway through reading its fourth shard | 1,063 | 1,189 | 1 MiB | The worker sends itself SIGKILL, SSH exits 255, A supplies replacement |
| B's fourth valid response held until after publication | 736 | 729 | 1 MiB | Old ticket rejected after A succeeds, table verified again |
| Coordinator exits before accepting B's fourth result | 975 | 897 | 2 MiB | Each new process retires two unresolved tickets, every earlier acceptance survives |
| Coordinator exits after the data commit | 775 | 644 | 0 | Existing commit reconciled, no worker assignments on restart |

The first sweep logged [three short-frame errors](../artifacts/empirical/sprint-4-guests-01/stderr.log). The shared log lacks job IDs. The [observer](../experiments/shard_observe.py) repeated the same workload with separate logs per launch. All three short frames in the repeat occurred on the interrupted coordinator's first launch in queue jobs, in blocks [0](../artifacts/empirical/sprint-4-guests-02/recovery/0-queue-restart/epoch-1.stderr), [1](../artifacts/empirical/sprint-4-guests-02/recovery/1-queue-restart/epoch-1.stderr) and [3](../artifacts/empirical/sprint-4-guests-02/recovery/3-queue-restart/epoch-1.stderr). The timing is consistent with an SSH session losing its sender. The repeat cannot retrospectively identify the first three errors. All affected jobs passed the output check.

The observer recorded **16 snapshots between process exit and restart**. In eight mid-job cases it found two outstanding assignments, no Delta files and the same accepted records that appeared after restart. In eight lost-acknowledgement cases it read the completed table before the retry. The two transaction log files and one Parquet file in each table had identical hashes after recovery. See an example [unfinished job](../artifacts/empirical/sprint-4-guests-02/recovery/0-queue-restart/boundary.json) and [already committed job](../artifacts/empirical/sprint-4-guests-02/recovery/0-queue-commit/boundary.json).

## Healthy performance and coordinator cost

The two workers and one coordinator were fresh Ubuntu ARM64 guests on one Mac, each with two virtual CPUs and 2 GiB RAM. A job reused 32 MiB of generated input. Eight shards required 48 histogram passes and the remaining 24 required one pass. This ties cost to shard identity and deliberately disadvantages the fixed parity split. The timer includes process startup, source regeneration, journal updates, SSH launch, transfers, computation and Delta verification. Common reference preparation, initial inventory and the later Mac audit are excluded.

| Mode and total credit | First median and range in ms | Verified MiB/s¹ | Shard p95 in ms² | Coordinator CPU in ms | Journal in ms | Repeat median in ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| One worker, 1 MiB | 758 (721–789) | 42.2 | 34.0 | 140 | 56 | 759 |
| Two alternating workers, 1 MiB | 728 (721–771) | 44.0 | 32.5 | 140 | 52 | 728 |
| Two fixed partitions, 2 MiB | 678 (673–682) | 47.2 | 35.4 | 135 | 61 | 628 |
| Two workers sharing a queue, 2 MiB | 576 (572–624) | 55.6 | 36.9 | 139 | 61 | 546 |

¹ 32 MiB divided by the first median wall time. Each condition ran four times per sweep. ² Nearest rank of 128 accepted attempts per first-sweep condition, measured from assignment to the ledger's closing timestamp. This excludes the final commit of the closing transaction. It is a descriptive sample. CPU is process CPU time, excluding separate SSH clients. Journal time measures wall time inside write transactions, including synchronization. CPU and journal times overlap.

The healthy queue beat fixed partitions by 53–105 ms in all four initial pairs and 57–112 ms in all four repeats. The initial median fell by 15.0% relative to fixed. The queue had a slightly higher shard p95. Its median journal time of 60.5 ms is about 11% of the median job duration. These observations do not establish coordinator saturation. The abrupt disconnect case varied substantially, with queue wall times of 780–1,291 ms in the first sweep and 674–731 ms in the repeat. Keep the two sweeps separate. The observer added work around restarts, and both sweeps reused the same allocation.

## Evidence and research decision

- The host [audit](../experiments/shard_audit.py) rechecked 1,356 exported files, regenerated the source and independently tallied byte values. It replayed assignment order, caps, worker boot IDs, ownership, process exits and late-result denial. All 3,584 accepted keys matched the reference and all 112 tables had one visible data commit. VM interface counters covered accepted input bytes. The 3.5 GiB of accepted input came from repeated scans of 32 MiB. The coordinator issued a further 80 MiB of retry authorizations.
- [Negative controls](../tests/test_shard_recovery.py) reject concurrent owners, old tickets, false totals, overlaps, missing coverage, changed jobs, corrupted snapshots and excess credit. [Full validation](../artifacts/empirical/validation-24/evidence.json) passed 188 tests and four bounded fault-model checks. [All guests were removed](../artifacts/empirical/sprint-4-guests-02/teardown.log).
- Retain the queue and per-shard ledger for the next experiment. [MapReduce](https://www.usenix.org/legacy/publications/library/proceedings/osdi04/tech/full_papers/dean/dean_html/) and [RIFL](https://web.stanford.edu/~ouster/cgi-bin/papers/rifl.pdf) provide prior art on task re-execution and durable retry handling. These results do not establish novelty or resolve the [handoff hypothesis](handoff-research.md).
- This is a bounded fault harness. It assumes a surviving local disk, trusted workers, a replayable source and a supervisor that knows the injection points. The late response is withheld at the coordinator. It is not a live partition. No model participated. Host loss, automatic detection of arbitrary failures, concurrent jobs, sustained ingestion, independent physical workers and PB capacity remain open. Next measure coordinator contention under increasing simultaneous jobs, with separate worker hosts and independent storage before claiming host-level scaling.
