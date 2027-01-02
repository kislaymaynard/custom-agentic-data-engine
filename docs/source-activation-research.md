# Source-cut activation: prior art, counterexamples and remaining research

December 31, 2026. We resumed research after publishing the private repository snapshot. The next question is how a verified snapshot result becomes authoritative without source/result mismatch or stale proposal activation. This phase changes **no production/runtime activation API**. It supplies a focused primary-source review and an executable bounded specification.

## Closest primary sources and actual reading depth

### MillWheel: established atomic progress/output and stale-writer protection

Akidau et al., PVLDB, 2013. Focused reread of §§6.1–6.2, not a new complete-paper evaluation review. MillWheel atomically persists deduplication/state/pending production information before acknowledging input, then delivers downstream. Its strong-production and sequencer mechanisms directly overlap our proposed atomic activation and epoch checks. External effects remain distinct from internal delivery guarantees. Calling the same pattern an agent receipt does not establish novelty. [Author-hosted paper](https://research.google.com/pubs/archive/41378.pdf).

### S-Store: streaming transactions and recovery trade-offs

Meehan et al., PVLDB 8(13), 2015. Read abstract, §3.2.5 and §4.2.3; section-level reading only. Its strong recovery replays committed operations in recorded order; weak recovery logs boundary inputs and uses ordered internal triggers. Replaying already logged operations with active triggers can duplicate invocations. These mechanisms already join stream progress with transactional state and expose logging/recovery trade-offs. Our model is far smaller and supplies no comparable throughput or recovery experiment. [Publisher paper](https://www.vldb.org/pvldb/vol8/p2134-meehan.pdf).

PDF byte lengths, hashes and reading depth are preserved in the [reading manifest](../artifacts/empirical/source-activation-model-01/reading-manifest.json); the PDFs are not redistributed. This phase does not increase a paper count by pretending MillWheel was newly reviewed. Earlier [Delta source protocol reading](delta-source-plan.md), [Napa discussion](custom-engine-literature-review.md) and [selected patent overlap](prior-art-search.md) remain relevant. No new patent search was completed here.

### SQLite: local transaction envelope and an environment caveat

Reviewed official WAL overview/commit/checkpoint sections, synchronous documentation and the WAL-reset caveat. One local database transaction can supply an atomic metadata envelope; separate database files and arbitrary external files are not automatically one transaction. WAL is a same-host mechanism. [Official WAL documentation](https://www.sqlite.org/wal.html), [synchronous documentation](https://www.sqlite.org/pragma.html#pragma_synchronous).

The local Python runtime reports **SQLite 3.45.3**. Current official documentation identifies a WAL-reset race in this version range, requiring multiple connections that overlap writes/checkpoints; fixes include 3.51.3 and specified backports. The configured control service uses one connection under a mutex and a local owner lock, but earlier tests do not assess this race. Require a fixed runtime before multi-connection WAL experiments; do not extrapolate the single-owner evidence to them. No exploit/reproducer was attempted or dependency upgrade silently made. [Official issue and fixed-version scope](https://www.sqlite.org/wal.html#the_wal_reset_bug).

## The exact proposed contract

The [pre-implementation plan](source-activation-plan.md) defines a **full-snapshot head**, not an append-delivery queue. Snapshot 3 may replace snapshot 1 without publishing snapshot 2 because it includes the full source state. This would not justify skipping records in an incremental sink.

```text
agent proposes (expected predecessor, target cut, owner epoch, stable intent)
    → materialize immutable result
    → independently verify result
    → atomically recheck predecessor and epoch, then activate (cut, result, outcome)
    → on lost response, resolve the old outcome without changing the active head
```

Agents may propose and inspect evidence. They do not declare verification, invent an epoch or turn advisory memory into authority. A prepared proposal can become stale before commit; checks must be repeated at the authority boundary. A historical successful receipt is evidence of that earlier activation, not a command to roll back the current head.

This is an engineering safety contract made of established ideas. A possible research direction remains predicting and admitting the **additional verification/replay/retention obligations** of an agent proposal under a constrained resource envelope. That still needs a concrete algorithm, adverse-prior-art mapping and equal-budget baseline evidence. The current study does not provide those missing elements.

## Bounded specification and actual results

`experiments/source_activation_model.py` models finite immutable cut identities, competing proposals, durable materialized/verified artifacts, ideal atomic authority commits, owner restarts and stable receipt resolution. Artifact contents, verifier correctness and durable storage are assumptions, not modeled implementations. Reader observations are allowed between transitions; a split public head therefore violates the invariant even before a crash.

[Raw evidence](../artifacts/empirical/source-activation-model-01/evidence.json): all five correct configurations exhaust their reachable state spaces with no invariant violation and no failed healthy-drain check:

| Snapshot targets | Allowed owner crashes | States checked | Transitions examined | Healthy drains checked |
| --- | --- | --- | --- | --- |
| 2 | 0 | 65 | 126 | 65 |
| 2 | 1 | 400 | 786 | 400 |
| 2 | 2 | 1,289 | 2,546 | 1,289 |
| 3 | 0 | 789 | 2,251 | 789 |
| 3 | 1 | 6,538 | 18,243 | 6,538 |
| **Repeated total across configurations** | — | **9,081** | **23,952** | **9,081** |

These are repeated finite abstract states across configurations, not unique workloads, event executions or runtime fault injections. A healthy drain is a separately executed successful schedule from each state once crashes stop. It establishes existence within the step bound, not progress under every unfair or adversarial scheduler. State caps are explicit and a capped search cannot pass.

All five negative controls produce replayable shortest breadth-first invariant witnesses:

| Broken control | Actual violation | Witness length |
| --- | --- | --- |
| Cursor published separately from result | A reader can see mismatched cursor/result | 5 transitions |
| Verification omitted | Active output lacks a durable verification record | 4 |
| Predecessor CAS omitted | Accepted predecessor differs from the committed chain | 10 |
| Epoch fence omitted | An old owner commits after restart | 7 |
| Retry reactivates old receipt | Active head differs from latest committed outcome | 11 |

The missing-CAS control violates our **declared predecessor policy**; it is not proof of wrong full-snapshot values. The stale-retry witness is particularly useful for the next API: activate snapshot 1, activate snapshot 2, then resolve snapshot 1. Correct resolution leaves snapshot 2 active; the broken version rolls the pointer back.

Six added regression tests replay the witnesses, exercise historical resolution and stale prepared intents, and reject invalid configuration/capped-search success. During development, drain failures were initially eligible to stop a negative-control search before its BFS witness was reached. That check was separated before the recorded run: negative controls now produce actual BFS invariant witnesses that tests replay; healthy drains apply to the correct configurations.

[Combined validation](../artifacts/empirical/validation-09/evidence.json): **122 tests pass**, no skips, plus the four earlier bounded engine-model commands. The existing physical process-exit evidence remains in [the separate runtime report](control-recovery-results.md); no new process-crash test or autonomous model call ran in this research phase.

## What this evidence does not establish

- No runtime currently atomically activates a consumer source cursor and output receipt. Existing SQLite job receipts and Delta-source integration are not that API.
- No implementation-refinement proof, distributed consensus/lease safety, power-loss behavior, source retention, artifact GC, state migration or hostile storage behavior is covered.
- Snapshot IDs stand for exact cuts; the model does not compute file hashes, independently verify aggregation math or model schema/skill upgrades. Those are separate implementation obligations.
- No latency, throughput, PB capacity, model benefit, legal eligibility or patent novelty follows from this result. The broad mechanisms have close prior art.

Next implement a **local full-snapshot activation ledger** with explicit predecessor, stable request identity and checked artifact reference, then test actual process exits before/inside/after its transaction. Keep its current-head semantics separate from incremental sink acknowledgements. After that, add bounded-state/continuous-ingestion experiments; a correct activation pointer does not fix the known whole-history scanning and materialization bottlenecks.

## Reproduce

```sh
uv run --extra validation --extra agentic python -m experiments.source_activation_model --output artifacts/empirical/source-activation-model-new
uv run --extra validation --extra agentic python -m experiments.validate --output artifacts/empirical/validation-new
```

Use fresh paths. Source hashes and exact witness traces are in the raw evidence. New research changes remain local on the existing branch until an explicit commit/push request; the earlier private GitHub snapshot is unchanged.
