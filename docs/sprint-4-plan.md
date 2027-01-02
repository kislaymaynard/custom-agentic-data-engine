# Sprint 4 · How much work must be retried after a failure?

Following the [Sprint 3 queue result](sprint-3-results.md), test whether a coordinator can limit reassignment to outstanding input bytes while preserving verified outputs. This is a separate deterministic research path. The [MapReduce paper](https://www.usenix.org/legacy/publications/library/proceedings/osdi04/tech/full_papers/dean/dean_html/) discusses re-executing tasks after worker failure. [RIFL](https://web.stanford.edu/~ouster/cgi-bin/papers/rifl.pdf) describes durable completion records and retry deduplication. Neither selective retry nor recording completed work is a novelty claim.

## Fixed experiment

Reuse the Sprint 3 seed 101, 32 one-MiB shards, one costly shard every four, identical SHA-256 checks, histogram reference and one Delta table per job. Three new VMs on one Mac. SSH connections stream real payloads. No injected network delay. The coordinator owns the original source, a single-writer synchronous SQLite journal and the Delta sink. Only the coordinator publishes. One outstanding shard per worker. The byte limit covers logical assignments, excluding source retention, SSH buffers and orphaned execution.

- Healthy controls use one worker, both workers alternating with one MiB total credit, fixed parity with two MiB, and a shared queue with two MiB. Each worker receives at most one MiB at a time.
- For each of the following four faults run both fixed parity and queue with two MiB. A failed or quarantined worker stops receiving assignments. The survivor may take its remaining keys. On restart reconnect both workers and retire unresolved attempts. Never retry an accepted shard.
- Repeat the twelve combinations four times. In each block rotate the four healthy controls by one position. Run faults in the order below and alternate the order of the two policies each block. The primary comparison unit is one paired block on the same allocation. No exclusions. Stop and preserve evidence on failure.

| Fault | Injection | Required evidence |
| --- | --- | --- |
| Worker exit | B computes its fourth shard, reports a receipt and exits before returning its result | Actual remote exit status, verified receipt, one reassignment to A |
| Late result | Hold B's fourth valid response at the coordinator boundary and revoke its attempt | A completes the same key, release old response after publication, deny it and verify unchanged committed data |
| Coordinator exit | Terminate the coordinator process before accepting B's fourth response | A fresh process retains previous decisions, retires one or two unresolved attempts and completes the job |
| Lost acknowledgement | Terminate the coordinator immediately after the durable Delta data commit | A fresh process reconciles the table with no additional assignments or data commits |

## Gates and measurements

**S4.1** Every run must account for all 32 distinct accepted keys, matching IDs, ownership, hashes, exact values, single acceptance and exactly one visible data commit. No overlaps per owner, no credit violation and no accepted stale attempt. Verify the complete SQLite history, worker boot IDs, guest checksums, NIC coverage of accepted payloads and every Delta row again on the host. Include malformed response, missing coverage, changed job, competing owner and stale token controls.

**S4.2** Count issued bytes beyond the 32 MiB logical input. Require at most two MiB per crash and one MiB per worker exit or withheld response. Distinguish authorization from physical delivery. A supervisor restarts only at the predeclared exit codes. Report wall time through verification including process startup, retries and client work, coordinator CPU and journal service, shard latency and a nearest-rank descriptive p95. Report healthy paired medians and ranges. Precompute the common reference outside job timers. Charge source regeneration on each process launch. A throughput advantage requires four of four paired wins against fixed and a lower median including verification. No significance or saturation inference from four repeats.

These process failures leave the coordinator disk and OS intact. Withholding a result is controlled fault injection. It does not reproduce a network partition. Independent hosts, worker VM loss in this path, replica loss, untrusted execution, throughput under concurrent clients, real ingestion and petabyte scaling remain open.
