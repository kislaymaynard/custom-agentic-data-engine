# Dependency-scoped reuse: closest prior art and experimental requirements

Date: December 30, 2026. This note informs the proposed frontier-indexed reuse ledger in [the agent-oriented design](agentic-engine-design.md). It is a technical literature comparison, not a novelty finding or an exhaustive search. No cited runtime is proposed as our processing dependency. No performance jobs or implementations were run for this reading exercise.

## Design conclusion

Dependency graphs, demand-driven recomputation, content-addressed results, retained roots, cache eviction and progress-coordinated migration are established building blocks. Combining their names with agents does not identify a new mechanism. The next experiment should isolate whether a particular **bounded retention/admission/activation policy** improves useful completed work over correct dependency-cache baselines, under the same source-cut, recovery and resource contracts. A result against whole-snapshot invalidation alone would be insufficient.

## Reading record and source versions

These are primary conference papers, not abstract-only summaries. Selected full-text design, evaluation and limitation sections were read using their PDF text layers. Reading depth is stated individually; proofs were not independently reconstructed, artifacts were not executed, and published performance was not reproduced. Physical PDF page numbers below are one-based. The byte hashes at the end identify the retrieved copies; a stable-looking URL alone does not pin bytes.

### R01 — Adapton: Composable, Demand-Driven Incremental Computation

Matthew A. Hammer, Khoo Yit Phang, Michael Hicks and Jeffrey S. Foster; **PLDI 2014**, DOI `10.1145/2594291.2594324`. Version: author-hosted 11-page conference paper. Read §§5–6, PDF pp.7–10, including the knowledge base, dirtying/propagation algorithm, benchmark methodology and adverse results. [Primary PDF](https://www.cs.tufts.edu/~jfoster/papers/pldi14.pdf).

**Mechanism:** memoized thunks form a demanded computation graph. Input changes dirty dependent edges; demanded outputs trigger repair. Unchanged dependency values can prevent further reevaluation. Weak tables permit unreachable computations to be collected.

**Limit:** single-machine OCaml computation, not a durable streaming transaction protocol. Its fully demanded batch cases often favor eager incremental evaluation; initialization, memory and demand-tracking overhead matter. Limited memoization also hurts mergesort as more output is demanded.

**Implication:** demand roots and dependency-cone repair are prior art. Include full-demand and low-reuse cases rather than selecting only workloads favorable to laziness.

### R02 — Build Systems à la Carte

Andrey Mokhov, Neil Mitchell and Simon Peyton Jones; **PACMPL 2, ICFP 2018, Article 79**, DOI `10.1145/3236774`. Version: 29-page conference paper, not the expanded journal successor. Read §3.6, §§4.1–4.4, the Cloud Shake composition and §§6.1–6.4; PDF pp.11,13–16,22–24. [Primary PDF](https://www.microsoft.com/en-us/research/wp-content/uploads/2018/03/build-systems.pdf).

**Mechanism:** separates dependency-respecting scheduling from the decision to rebuild. Verifying traces retain dependency/result hashes; constructive traces also supply cached results. Immediate-dependency checks support early cutoff; deeper traces trade that property for less intermediate work.

**Limit:** an executable taxonomy, not a lake-scale performance demonstration. Correctness assumes suitable dependencies; hidden inputs, volatility and nondeterminism require explicit treatment. The engineering discussion distinguishes evicted contents from retained traces and shallow materialization.

**Implication:** use a dependency-aware constructive cache as a serious comparator; separate output availability, trace existence and rebuild authority.

### R03 — Incoop: MapReduce for Incremental Computations

Pramod Bhatotia, Alexander Wieder, Rodrigo Rodrigues, Umut A. Acar and Rafael Pasquini; **SoCC 2011**, Article 7, DOI `10.1145/2038916.2038923`. Version: 14-page author-hosted paper with appendices. Read §2, §§4–7, especially contraction, scheduling, assumptions, retention and overhead; PDF pp.3,5–10. Appendix proofs were not checked. [Primary PDF](https://www.dpss.inesc-id.pt/~rodrigo/incoop_socc11.pdf).

**Mechanism:** stable content-based partitions, task memoization, a finer contraction tree and locality-aware scheduling reduce recomputation after input changes. The implementation retains results generated or used by the last execution and garbage-collects others.

**Limit:** the reduction transformation requires a stronger repeated-combiner semantic condition. Hashing, result transfer and first-run storage are not free; reported first-run slowdown is 5–22%, with intermediate storage up to nine times input size in one application. The prototype extends Hadoop 0.20.2.

**Implication:** stable task boundaries and bounded memoized history already exist; count lookup, hashing, retention and materialization costs.

### R04 — CIEL: A Universal Execution Engine for Distributed Data-Flow Computing

Derek G. Murray, Malte Schwarzkopf, Christopher Smowton, Steven Smith, Anil Madhavapeddy and Steven Hand; **NSDI 2011**. Version: 14-page USENIX proceedings paper. Read §3, §§5.1–5.2, evaluation setup and §§6.3–6.5; PDF pp.3–4,7–8,11–12 plus the setup text. [Primary PDF](https://www.usenix.org/legacy/events/nsdi11/tech/full_papers/Murray.pdf).

**Mechanism:** immutable objects and references form a dynamic task graph. Deterministic code/dependency identities enable memoization; lazy evaluation starts from demanded outputs. Missing objects trigger predecessor re-execution, with logged root tasks supporting master recovery.

**Limit:** deterministic tasks and complete dependencies are assumptions. Its single-master design and evaluation show task-granularity/dispatch overhead; these results are not evidence of PB-scale retained-history management or our sink correctness.

**Implication:** reference-only control, content-derived task identity and lineage recovery are direct overlap. A reusable result does not itself authorize a new publication.

### R05 — Megaphone: Latency-conscious state migration for distributed streaming dataflows

Moritz Hoffmann, Andrea Lattuada, Frank McSherry, Vasiliki Kalavri, John Liagouris and Timothy Roscoe; **PVLDB 12(9), 2019, pp.1002–1015**, DOI `10.14778/3329772.3329777`. Version: 14-page proceedings paper. Read §§3–4, evaluation setup and §§5.3.4–5.3.5; PDF pp.3–7,12. Examined the migration proof sketch, not a mechanical proof. [Primary PDF](https://www.vldb.org/pvldb/vol12/p1002-hoffmann.pdf).

**Mechanism:** timestamped configuration updates, data/configuration progress and migrated state plus pending records coordinate legal per-key ownership changes. Fine-grained bins allow fluid or batched migration.

**Limit:** correctness and liveness require the stated deterministic operator/progress model. Fault tolerance is inherited from the host, not supplied independently. Four-machine open-loop experiments expose granularity, buffering, memory and saturation tradeoffs; no general plan/UDF upgrade or Delta commit guarantee follows.

**Implication:** frontier-coordinated activation and bounded migration steps are not new; a counter is not a distributed progress implementation.

## Adverse element map

This map deliberately lists overlap, not favorable differentiators. Source entries above supply the supporting mechanisms and limits.

| Proposed element | Closest overlap in this reading | What still needs specification/testing here |
| --- | --- | --- |
| Dependency-cone invalidation and demanded roots | R01; R02 | Complete dependency identity, concurrent roots, maintenance cost |
| Exact executable/input-addressed artifact reuse | R02; R04 | State predecessor, semantic options, tenant isolation, source-cut rebinding |
| Reuse across changed datasets with unchanged subparts | R03; R02 | Stable segment identity; no dependence on hidden global context |
| Bounded cache history and obsolete-result reclamation | R01; R03; R02 | Recovery/read obligations, pending admissions, physical and metadata budgets |
| References rather than bulk data at the coordinator | R04 | Bounded metadata and reconstruction cost, not merely small messages |
| Progress-based ownership/configuration transitions | R05 | Complete data/control progress, retained state, sink fencing/reconciliation |
| Credit reservation for a dependency cone | Not established by this limited selection as an exact matching algorithm | Specify reservation units, atomicity, release and overload behavior; search resource-admission/cache literature before any distinguishing claim |
| Agent-proposed changes and advisory memory | Outside these five papers' evaluated mechanisms | Compare with deterministic policies; do not attribute cache benefits to an absent agent |

An absence in this table is not evidence of absence in the literature. Provenance/lineage, incremental view maintenance, transactional reconfiguration and resource admission remain broader search areas. This note does not transfer any cited paper's theorem to our code.

## Required correctness boundary for the bounded experiment

The following are proposed experiment requirements, not claims that the papers or current prototype implement this combined protocol.

1. **Separate value identity from authority.** A reusable artifact key binds every semantic dependency: input content/segments, operator/executable and options, schema interpretation and state predecessor where applicable. A task/activation envelope separately binds tenant, exact source cut, plan and ownership epoch. Identical contents across snapshots can be reusable without making an old receipt current authority. Include location/order/range identity in the value key whenever the operator observes it.
2. **Fix the cut semantics.** Define each partition's half-open input interval and every required snapshot/branch dependency. Check complete, non-overlapping coverage and legal predecessor transitions. A frontier is a statement about what may still arrive, not the maximum timestamp observed. In a local finite test, call its progress an explicit model; do not imply distributed frontier tracking, event-time finality or live source integration.
3. **Make live obligations explicit.** Active plans, admitted attempts, retained checkpoints and promised reader versions are separate roots. Reclamation must preserve their declared reconstruction/materialization requirements. A retained content hash is not a retained file. Conversely, do not pin every historical ancestor when an explicitly sufficient retained checkpoint/artifact cuts the reconstruction chain. Record which guarantee permits each cut.
4. **Reserve before committing a change.** Check the union of old and proposed live obligations plus staging and in-flight reservations. Keep bytes, execution work and validation work in separate units; shared objects occupy physical bytes once, while competing reservations must not overbook capacity. Admission failure is an explicit reject/defer outcome, never permission to erase a still-required predecessor. Compare-and-activate against an expected root/plan version so intervening changes cannot silently invalidate the reservation.
5. **Do not confuse activation with a sink transaction.** The bounded ledger can test cut/epoch checks and stale-result rejection. Unless durable state, real failures and sink reconciliation are implemented, report an in-memory activation model only. Cancellations release reservations at a defined safe boundary and cannot undo already committed effects.
6. **Keep evidence advisory.** Performance observations may remain after input/artifact eviction, but must record that replay is no longer available. Notes, similarity and skill text do not satisfy missing dependencies or bypass the gate. A fresh cache entry still needs its declared validation provenance; a digest alone is not semantic validation.

## Fair baselines and measurement gates

### Comparators

| Comparator | Required behavior | Purpose |
| --- | --- | --- |
| From-scratch | Correctly recompute each requested result; same admission, root and cut rules | Establish whether caching pays for itself |
| Whole-context exact cache | Reuse only when the complete context matches; bounded storage | Conservative reference, not the only serious baseline |
| Dependency/content-addressed cache | Reuse unchanged exact subresults across contexts; correct dependency invalidation; common roots/credits/gate | Main established-mechanism comparator |
| Root-safe cache with ordinary eviction | Same artifact keys and obligations; standard eligible-item recency policy | Isolate the proposed retention/admission choice from reuse semantics |
| Proposed ledger policy | Change only the declared policy/algorithm under study | Test incremental benefit beyond correct caching |
| Unsafe cache or unfenced activation | Deliberately violate one named invariant | Negative control for the checker, not a competitive baseline |

If all policies use the same dependency cache and only eviction changes, describe the experiment that way. Do not label a newly written Python comparator as a reproduced Adapton, Incoop or CIEL implementation. No existing processing framework is required to implement these comparator semantics.

### Workloads and accounting

- Freeze source cuts, content changes, operator versions, state transitions, retained roots, resource limits and request order before measurements. Give policies identical available artifacts and warm-up opportunities. No candidate-only future knowledge or oracle-supplied invalidation hints.
- Include unchanged reruns, sparse changes, append/backfill overlap, changed contracts/predecessors, plan switch-back, no reusable content, full-demand/high-change runs and memory pressure. A leading insertion can expose unstable fixed-size task boundaries; either hold partitioning common or report it as a separate experimental axis.
- Keep correctness requirements and useful offered work equal. Report offered, admitted, deferred, rejected and completed requests, activation delay and final debt. A policy that saves bytes by rejecting more work has not automatically won. If obligations exceed the common budget, every policy must reject/defer safely rather than receive a silent larger budget.
- Time hashing, dependency discovery, lookup, reads, verification, recomputation, serialization, reservation, activation and collection. If input manifests are precomputed or the independent full oracle runs outside the timed path, state that clearly and report their separate cost. Do not equate lookup count or avoided rows with end-to-end I/O or latency savings.
- Account separately for retained input, state and result bytes; staged/in-flight bytes; trace/index/evidence bytes; peak resident memory; and metadata traversal. Logical encoded bytes are not filesystem/device I/O. Logical admission/retention limits do not by themselves prove bounded Python heap usage.
- Use independent full-reference results for every requested output in the bounded study. Test altered artifacts, missing files, changed dependencies, stale cuts/epochs, conflicting retries, simultaneous admissions and reclamation while roots remain. Always report false acceptance, not only rejection totals. A small passing trace is not a general correctness proof.
- Separate work avoided from wall-clock time and amortize cold population across the complete request sequence. Use paired repeated inputs and disclose cache warmth, ordering, failed trials and uncertainty. A faster lookup with larger retained history, extra validation, reduced completion or delayed recovery is a tradeoff, not an unconditional benefit.

**Stop condition:** if the proposed policy offers no useful advantage over a correctly bounded dependency-cache comparator, or its bookkeeping/retention costs erase savings, retain that negative result. A bounded deterministic success would still not establish PB capacity, distributed recovery, agent benefit or technical novelty.

## Retrieved PDF fingerprints

SHA-256 identifies the exact bytes read here; it is a reproducibility aid, not proof of publisher authenticity or of the paper's claims. URLs are linked in the reading record.

| Source | Retrieved-copy SHA-256 |
| --- | --- |
| R01 | `c017fa34d654fc49968e25f9f57ba33402570c6c7a87d2a536faaedcc40d1826` |
| R02 | `d6c175a48cc908ca3f185e1fb4620e3278c5655218ac687d83dfa7f405624ede` |
| R03 | `cab147345a58c8d8f16d995fe9ca14b79bbaac68ec9d17b8f695b8043302f52e` |
| R04 | `0b10e6fce119660217c5e565d015d4bc85c13027a39f9c0685c6b08d1ac49da2` |
| R05 | `440113ba943c30bfbbdbbfb6149e55104767619f287d26ac2288f6e1b526cba1` |
