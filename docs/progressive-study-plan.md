# Follow-up on incremental snapshot assembly

December 31, 2026. The [first experiment](backlog-study-plan.md) found less repeated decoding under grouping. An obvious stronger baseline is to retain decoded files and process a growing prefix once. This follow-up was designed **after** reading those results. Keep the earlier matrix separate.

## Conditions and comparison

On a fixed, trusted, immutable backlog, can incremental assembly meet the same per-cut outputs with one data pass? Use the earlier fixture generator and timing windows, ten new paired seeds 2601–2610, both shapes and the 32-request queue. Randomize the within-block order independently. Rerun individual, cached, all, doubling and constrained. Add progressive assembly. Use the same full-field, cursor, adjacent-change and independent Delta checks. Preserve the same post-timing retention of all outputs for validation. Include log reads, timing and bytes for every policy. No runtime change.

For this narrow fixture the initial commit has no files, and every later commit has exactly one new immutable addition. Reuse the same parser on the original initialization and one append at a time by mapping its second log read to the real append number. Reconstruct the original file version, log sequence, cut and cursor. Require contiguous versions, initial log identity, fresh file paths, combined source limits and predecessor agreement. Restrict the experiment to the trusted synthetic fixture, with no mutation between calls. The assembled earlier files and logs are not re-read. Reject an incorrect predecessor, a repeated path, an initial commit change and a damaged incoming file. Separately demonstrate the loss of mutation detection by rewriting an already captured file in a disposable fixture between requests. This last violation of immutability is a sensitivity check, not part of the timed matrix.

## Decision

Compare progressive with constrained and single shared capture per seed. Report first and total time, data and log bytes and rows decoded. The main criterion is one Parquet read per file while delivering every checked result. Discard a general scheduling advantage if progressive meets the work limit with lower data and decoding work. Report all timing directions, even if the incremental implementation is slower. No claim about bounded memory, continuous ingestion, recovery or scale follows from this test. The current strict connector remains the reference when historical mutation detection is required.
