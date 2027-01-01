# Source-cut activation: research contract before runtime changes

December 31, 2026. This phase models publication of the **current full-snapshot result**, not per-event external delivery. A later snapshot already includes earlier source rows, so skipping intermediate published snapshot versions is allowed. It does not mean an incremental consumer may acknowledge unprocessed events.

## Question and assumptions

Can competing proposals, owner restarts and lost responses preserve a single authoritative pair `(source cut, verified result)`? Model immutable source snapshots as integer cut identities and assume the existing independent output checker is correct. Artifacts and verification records are durable; atomic authority transactions are idealized. A finite owner epoch represents storage-enforced fencing, not the local runtime's implemented distributed ownership.

The candidate is a correctness contract built from established mechanisms, not a proposed invention:

1. An intent binds its identity, expected predecessor cut, target snapshot and owner epoch.
2. A complete immutable result is materialized and independently verified before activation.
3. The authority rechecks predecessor, monotone target and epoch **at commit**, not only when a proposal is prepared.
4. One atomic transaction records both active cut and result reference, plus the stable request's committed outcome.
5. Resolving an identical committed request returns historical evidence; it does not reactivate an old result after newer progress.
6. A stale uncommitted intent may be rejected and replanned with a distinct content-bound identity. A committed old intent is never silently mutated.

## Predeclared checks

Explore two/three finite proposal targets and zero/one/two owner crashes. All enabled transition orders are considered until the reachable state space is exhausted or a declared state cap is hit. A capped run is inconclusive, not a pass. Check these properties after every transition, including the intervals available to readers:

- Active cursor and active result identify the same snapshot; the result is materialized and verified.
- The authority ledger's last commit matches the active pair; targets increase monotonically and commit predecessors form an exact chain.
- Every accepted epoch equals the owner epoch at that commit; a request has at most one committed outcome.
- From every reachable state, a separately executed healthy schedule can finish at the greatest source cut when crashes stop. This is an existence/drain check, **not fairness-based liveness**.

Five deliberately broken controls must produce witnesses: split cursor/result publication, activation without verification, missing predecessor compare-and-swap, missing fencing and historical retry that reactivates an older result. A missing-CAS witness can violate the declared predecessor policy without corrupting full-snapshot values; report the actual violation rather than claiming all controls imply data loss.

No new runtime activation API is claimed in this phase. The earlier engine model covers ordered append publication; this model instead examines competing full-snapshot proposals and historical receipt resolution. Overlap is explicit. Real SQLite/process-exit implementation and a refinement argument remain separate gates.

## Planned evidence

Retain source hashes, configuration, reachable-state/transition counts, healthy-drain counts, exact shortest BFS witnesses and whether search exhausted. Run focused regression tests and then the combined suite. Existing runtime and benchmark artifacts remain untouched. Do not infer PB capacity, performance, distributed consensus, autonomous-agent benefit or patent novelty from state counts.
