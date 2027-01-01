# Trace study plan for recovery during a plan change

January 1, 2027. Local exploratory design recorded before running the analysis. [Original experiment](weather-100gb-results.md). This study changes no engine or model. The source files in the real benchmark never expired. The following retention limits, fallback rules and transfer costs are hypothetical.

## Question

Can the engine replace an expiring input segment with a smaller set of raw ranges plus already verified summaries, while retaining the ability to resume under either of two permitted execution plans? When does an ordinary per-range retention rule do just as well?

Use both complete 100 GB traces. Verify the archived hashes and use their 6,250 ordered block events and 250 publications per format. Retain observed times, including the original reader failure. The unit is a 25-block, 400 MB publication group, treated here as a hypothetical source segment. Test each as an independent opportunity to switch plans. No feedback to the recorded workload. No new data transfer or failure is implied.

## Frozen model

- Each source segment remains readable for 250, 1,000, 4,000 or 8,000 ms after the scheduled arrival of its final block. Evaluate 200 ms before expiry. A segment published by expiry has no actual need for extra protection on the recorded path. Exclude only those already published at the decision instant from the online rules. Report both counts.
- The new plan can reuse a checked summary at its observed ordered append time. The incumbent fallback may still require raw input until publication. Profiles are full compatibility, every fifth block requiring raw input (zero-based offsets 0, 5, 10, 15, 20), and no compatibility. These are stress assumptions. The historical worker switch did not run incompatible plans.
- Required raw blocks at the decision instant are the union of those without an accepted summary and those whose fallback cannot consume the summary. Treat a verified summary as independently durable for this model only. A real release requires testable sufficiency and durability, a supported adapter, matching identity, independent validation and complete coverage under every authorized recovery branch.
- Compare copying the whole outstanding group, a contiguous suffix starting at the first required block, the exact union as separate maximal runs, and a range planner allowed to bridge gaps. Include an unsafe current-plan-only control ignoring fallback requirements. Count missing obligations even if the historic commit beat expiry. This records model violations, not observed data loss.
- Each copy run costs one setup plus its size divided by the assumed bandwidth. Use decimal MB. Primary case is 1,600 MB/s and 2 ms setup. Sweep 800, 1,600 and 3,200 MB/s with 2 and 15 ms per run. Compare the planner with ordinary gap merging under the same cost function. A complete copy must fit within 200 ms. If it cannot, count a denied switch and require a protected fallback. No queueing, verification, interference, permission delay, spare-space cost or parallel transfer is modeled. These are optimistic single-decision feasibility estimates.
- The planner minimizes time, breaking ties by fewer bytes, then fewer runs. Check exact agreement with an independent gap rule and exhaustive enumeration on all masks of up to eight blocks. The output must cover every required index without crossing a group boundary.

## Primary readout and decision

Use a 1,000 ms retention period and mixed fallback compatibility for the primary results. Report groups evaluated, unfinished at decision and expiry, raw bytes requested including infeasible copies, run counts, model violations and denied switches. Keep all sensitivity cells and both formats. Test the special cases of empty, full and noncontiguous requirements.

A tie with elementary gap merging means this cost model supplies no algorithmic distinction for the range planner. If most overdue groups still need all their bytes, report that limit. A reduction against whole-group copying alone cannot justify an invention claim. The next question would be whether changing the handoff point or the retained representation jointly with the plan has value beyond an equally informed controller. No patentability, hard timing or runtime safety conclusion follows from the trace analysis.
