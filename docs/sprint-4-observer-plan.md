# Sprint 4 follow-up · Observe the restart boundary

The [first audit](../artifacts/empirical/sprint-4-guests-01/audit.json) accepted all 56 jobs. The [combined stderr](../artifacts/empirical/sprint-4-guests-01/stderr.log) contains three truncated-frame errors without job IDs. A final snapshot also cannot distinguish an existing commit from one created by the retry.

Repeat the same 56 cases on the same allocation with the identical coordinator, ledger and worker sources. Only replace the outer supervisor. Give each launch its own stderr file, including successful runs. Before restarting after an intentional coordinator exit, open SQLite read-only, retain a copy of the first epoch's assignments and hash the exposed Delta files. Check this evidence against the final state.

1. For pre-acceptance exit, require one or two open assignments, no Delta files and unchanged completed rows after recovery. The only additional work may be unfinished keys.
2. For lost acknowledgement, require 32 completed keys and an already readable table with exactly one data commit. After recovery every Delta file hash and the complete assignment history must agree.
3. Count short frames by fault and launch. If any unexpected errors occur or any short frames appear outside the intentionally interrupted launches, investigate before attributing errors to the worker losing its coordinator. Retain all stderr even if the phenomenon does not recur.

Use fresh evidence directories. The second set of wall times includes observation overhead. Never pool the timings or treat this as an independent host sample. The first three messages cannot be attributed retroactively.
