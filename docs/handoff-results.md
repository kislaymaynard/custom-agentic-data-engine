# Recovery research results · Timing and raw input retention

**Subsequent validation** — [Physical copy and log audit](evidence-audit.md). The simulated 252 ms allowance failed on the measured local path. Only 37 of 100 copies reached synchronization by that point, and one reached verification. The modeled handoff counts reproduced. The current ordered logs showed no non-nested requirements under interchangeable summaries.

**January 1, 2027 · Offline analysis**

[Candidate mechanism](handoff-research.md) · [Prior art](handoff-prior-art.md) · [Trace study plan](recovery-research-plan.md) · [Follow-up plan](handoff-study-plan.md)

## Findings

1. The more elaborate range planner tied ordinary gap merging across **144 parameter combinations**. Discard read merging as a standalone research contribution.
2. In the primary scenario, **106 of 114 pending groups needed the entire raw segment**. The choice of when to start copying mattered more than selecting a smaller set.
3. The timing of a binding decision can make shared recovery capacity feasible in a small model. Every conditional gain vanished when both alternatives had to remain recoverable. Whether the relevant alternatives exist on the real engine remains open.

## A. Reanalysis of measured traces

The [original JSON and TXT benchmark](weather-100gb-results.md) supplied 12,500 observed 16 MB block timings, including one lost worker per format. Both source files remained available. No extra production runs, model calls, source deletions or data transfers took place. Retention, fallback compatibility and transfer cost are simulated. We checked the timing hashes against the [previous archive manifest](../artifacts/empirical/final-source-snapshot-09.json).

The main scenario treats each 25-block publication group as a 400 MB source segment. Its simulated expiry is one second after the scheduled release of its last block. At 200 ms before expiry we consider only groups still unpublished. A block needs raw protection if its summary has not yet reached the observed append boundary or if the hypothetical older plan requires raw records for that position. The mixed scenario marks offsets 0, 5, 10, 15 and 20 as raw-only for the older plan. All other accepted summaries are assumed durable and sufficient. The new plan accepts every appended summary.

| Primary scenario | JSON | TXT | Combined |
| --- | ---: | ---: | ---: |
| Total groups | 250 | 250 | 500 |
| Unpublished at decision | 70 | 44 | 114 |
| Still unpublished at simulated expiry | 67 | 43 | 110 |
| All raw blocks required at decision | 65 | 41 | 106 |
| Whole-group copy requested, GB | 28.000 | 17.600 | 45.600 |
| Range planner requested, GB | 27.152 | 17.040 | 44.192 |
| Whole-group transfers exceeding window | 70 | 44 | 114 |
| Planned transfers exceeding window | 66 | 41 | 107 |
| Required ranges missed by current-plan-only control | 16 | 11 | 27 |

The planner requests 3.09% fewer bytes than full copying. Those totals include infeasible requests. **No physical bytes were saved in this study.** A policy that only checked the active plan missed 27 fallback obligations across nine groups at decision time. Neither these omissions nor modeled denials represent real data loss. The simulated check uses the evidence available at the decision instant, even when the original run went on to publish before expiry.

### Why the baseline ties

With a fixed setup time per contiguous run and a constant transfer rate, bridging a gap incurs the cost of its extra bytes and avoids one setup. Every gap can be decided independently. Skip the gap when transfer and setup costs tie to minimize bytes. Dynamic programming over all partitions of the required positions therefore adds no advantage. An exhaustive check of all binary masks of widths one through eight at six cost settings compared both algorithms with enumeration in **3,060 cases**. The trace analysis also checked exact coverage.

### Sensitivity and timing

| Simulated retention after group arrival | JSON pending | JSON full raw | TXT pending | TXT full raw |
| --- | ---: | ---: | ---: | ---: |
| 250 ms | 250 | 70 | 250 | 45 |
| 1 s | 70 | 65 | 44 | 41 |
| 4 s | 50 | 47 | 27 | 23 |
| 8 s | 26 | 22 | 4 | 1 |

Each row uses the same mixed compatibility assumption and 200 ms lead. At 250 ms retention the decision comes just 50 ms after the final scheduled arrival. It includes many groups that would have published without copying. At 1 s retention and 3,200 MB/s, even whole segments meet the assumed 200 ms window at both setup costs. The workload and transfer rate strongly affect the result.

**Post-study follow-up.** A 400 MB copy at 1,600 MB/s plus 2 ms setup takes 252 ms. Moving the decision 52 ms earlier reduces modeled denials to zero for both rules under the primary assumptions. There is no safety margin for a full copy at 252 ms. Extra waiting, verification, competing copies or slower storage could erase that result.

| Decision lead | Pending groups | Full copy GB | Gap rule GB | Full denials | Gap rule denials |
| --- | ---: | ---: | ---: | ---: | ---: |
| 200 ms | 114 | 45.600 | 44.192 | 114 | 107 |
| 252 ms | 114 | 45.600 | 44.416 | 0 | 0 |
| 300 ms | 115 | 46.000 | 44.704 | 0 | 0 |
| 500 ms | 117 | 46.800 | 45.680 | 0 | 0 |

Each decision is isolated. The model has no shared transfer queue, physical storage reservations, control-plane stalls or feedback to the recorded arrival and append times. These are descriptive scenarios on two traces of the same repeated sample. They are neither independent trials nor a capacity forecast.

## B. Bounded handoff model

Two plans require raw range sets A and B. There are p equal copy slots before a binding choice and q slots afterward. Every range is already available, occupies one slot, and has the same deadline. The scheduler must choose the same pre-decision copies in both futures. Define

```text
a = max(0, size(A) - q)
b = max(0, size(B) - q)
minimum copies before the choice = a + b - min(a, b, size(A intersect B))
```

At least a positions from A and b from B must be copied early. A shared range can satisfy both demands once. Taking as many of those as possible and then filling the residual demands attains the bound. Compare the minimum with p. If the choice is uncertain at the boundary, the union must fit by expiry. The expression makes no guarantees for multiple deadlines, varying block sizes, interrupted transfers or an unavailable authority.

| Enumeration over all ordered pairs of subsets on 1–5 positions and p,q from 0 through the position count | Cases |
| --- | ---: |
| Total | 44,448 |
| Feasible with a binding choice by the boundary | 35,084 |
| Feasible even if both plans remain eligible | 32,928 |
| Feasible only with timely branch exclusion | 2,156 |
| Incorrectly accepted by budgeting only the larger requirement set | 872 |
| Disagreement with exhaustive subset search | 0 |

The last two nonzero counts describe different situations. In 2,156 cases the timing makes safe capacity sharing possible. In 872 other cases, even a timely choice leaves too few slots because too many copies had to run before the decision. These counts are not empirical probabilities. No case with nested requirement sets gained capacity. The trace study deliberately uses nested requirements. **The 2,156 cases cannot be attributed to the weather runs.**

## Evidence and reproduction

[Range study results](../artifacts/empirical/recovery-retention-01/study.json) · [Timing and handoff results](../artifacts/empirical/handoff-study-01/study.json) · [Range analyzer](../experiments/recovery_retention.py) · [Handoff analyzer](../experiments/handoff_study.py) · [Tests](../tests/test_recovery_research.py) · [140 tests and four model checks](../artifacts/empirical/validation-15/evidence.json)

Run from the repository root with the archived inputs present and fresh output paths. Neither script needs the large source files. The follow-up intentionally verifies its original first-study control against the recorded results in `recovery-retention-01`.

```sh
.venv/bin/python -m experiments.recovery_retention --output artifacts/empirical/recovery-retention-new
.venv/bin/python -m experiments.handoff_study --output artifacts/empirical/handoff-study-new
cmp artifacts/empirical/recovery-retention-{01,new}/study.json
cmp artifacts/empirical/handoff-study-{01,new}/study.json
```
