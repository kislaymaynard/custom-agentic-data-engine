# Sprint 1 · Distributed execution foundation

January 1, 2027 · Starting revision `6c268f2`. Freeze the following tests before repairs and pilot measurements. This is a correctness experiment under a trusted coordinator. It does not establish a rate or a fleet size. See [claim register](evidence-standard.md) and [deployment gates](distributed-validation-plan.md).

## Decisions

| ID | Claim to test | Required evidence and rejection rule |
| --- | --- | --- |
| F4a | A failed log append cannot lead to a second success on the same unsafe writer. | First acknowledge one frame. Inject a 17-byte write and a post-write sync exception separately. Reject further mutation until reopen. Check the exact surviving prefix and one copy after recovery. A preflight validation error must leave the writer usable. |
| F4b | A catalog consumer cannot redirect the source of a verified receipt. | Edit all exposed cursor fields. Check a real execution against the pinned Delta snapshot. Reject contradictory stored plans before any fresh task. Keep completed retries independent of current source availability. |
| D0 | The verifier can detect a broken pilot result. | Independently regenerate expected row identities and grouped totals. Remove a range, duplicate a range, change a reducer value, corrupt exchange evidence and substitute a stale epoch. Each must fail. A loopback deployment must fail the separate host gate. |
| D1-local | Two worker processes can exchange partials directly and agree with a single worker. | Run the same fixed workload with one process, two healthy processes, a mid-exchange process exit and a valid delayed result after reassignment. Require exact matches for each run and consistent counts, byte lengths, endpoints and hashes for both directions of healthy exchange. |
| D2-local | Only the current unexpired assignment can make an output visible. | Reissue a whole unfinished job with a higher epoch. Check timeout, stale worker return, coordinator reopen and repeat acknowledgement. Require a single durable decision. Check the independent Delta read separately. |
| D1-remote and D2-remote | Separate machines can complete the exchange and tolerate a lost worker VM. | Require real inventory, boot IDs, traffic evidence, and VM loss records. No VM run is authorized by this plan. Leave both claims open until measured. |

## Study controls

Use deterministic fixed-width signed integer pairs, 16 MiB per local job and a separate 1 GB remote pilot. Repeat the four local cases for three fixed seeds 101, 202 and 303 in rotated order. Record every case, including failures, in a fresh output directory. Treat each as one functional observation. All local runs share a host. No timing rankings or confidence intervals are warranted. Reject any mismatched output, unaccounted range, missing fault, stale publication or silent fallback. Stop the qualifying run on the first mismatch. Retain diagnostic runs separately.

Limit the first prototype to one coordinator with persistent local storage and one or two workers. A failed attempt may be fully recomputed. No worker can write to the sink. No autonomous agent approval, shared-storage fencing, coordinator host failover or power-loss claim follows. Archive sources and commands with the results. Resolve new failure modes before increasing workload size.
