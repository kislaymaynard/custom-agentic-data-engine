# Decision timing and recovery during a live plan change

January 1, 2027. Follow-up after the [first study](recovery-research-plan.md) found 106 of 114 pending groups needed the full input under its main assumptions. This is a separate hypothesis, chosen after viewing those results. The first plan and its evidence stay unchanged.

## Timing control

Keep the mixed compatibility profile, one-second hypothetical retention, 1,600 MB/s and 2 ms setup. A contiguous 400 MB copy costs 252 ms. Move the decision from 200 ms before expiry to 252, 300 and 500 ms. Recompute the actual obligations at each earlier time. Compare whole-segment and ordinary gap merging on the same trace. Report the additional bytes requested in exchange for earlier admission. Exclude any dynamic changes to the historical timeline.

## Small independent model

Test the information needed at handoff. Two permitted plans A and B may have different sets of raw ranges still required for recovery. All other ranges have assumed durable, compatible replacements. Each copy slot transfers exactly one range. Every range is already available. There is one deadline, one copy lane, no additional failure, and no cost for deciding. The choice itself creates no public output.

Before the decision only one common set of copies can actually run. After a durable choice that permanently fences the other branch for these ranges, the remaining slots may serve the winner. Compare against reserving the union, and an unsafe rule that budgets only the larger of the two sets. If choice is unresolved and neither branch is durably fenced, require the union by the deadline. Model this third case separately. A late or failed choice cannot grant extra slots.

Enumerate every pair of need sets on one through five ranges and every combination of zero through n slots before and after the decision. Check a counting rule against brute-force subset search. Keep examples where sharing saves a slot and where the larger-set shortcut accepts an impossible switch. A tie with exact ordinary contingent scheduling is expected. Counts are combinatorial, with no estimate of production frequencies or speed. A useful later experiment must demonstrate how verified evidence from two real plans creates different, non-nested need sets and how much time safe fencing consumes.
