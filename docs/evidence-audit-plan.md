# Protocol for checking the recovery assumptions

January 1, 2027. Record before new measurements. This is an internal replication and falsification exercise following the [earlier timing model](handoff-results.md). No original benchmark file will be modified. Preserve this protocol alongside the results. All thresholds below apply to this exercise only.

## 1. Timing claim

The model allowed a 400,000,000-byte copy in 252 ms, including a fixed setup cost. Test whether that is a reliable end-to-end allowance on this host. Take all 25 nonoverlapping 400 MB segments of each original verified 10 GB file. These hold the same observations as the 100 GB replays. Check the full files against their archived digests and compute segment digests before timing. Use an explicit 4 MB buffer and new files on the same local volume. No clone, compression or sparse-file shortcut. Perform two passes of 50 tests, shuffled with seed 20270101 and then in reverse order. No warmup discarded. One copy at a time with no concurrent benchmark. Reuse the same source data across passes and remove only the temporary copies after validation.

Start timing immediately before opening the source and creating the target. Record elapsed time through copying, closing and syncing the file and parent directory. Then reopen and hash the target against its precomputed segment digest. The primary endpoint includes this integrity check. Both endpoints use the same start. Record every result, including misses. Abort on any read or integrity error and preserve the partial log. The criterion for a deterministic 252 ms allowance is zero misses and zero mismatches. A single miss is counterevidence. Zero misses alone cannot establish a guarantee.

Report each pass and format, total passes within 200, 252, 300 and 500 ms, nearest-rank p50 and p95, maximum and pass-to-pass differences. The 100 observations are repeated local measurements on 50 file positions, paired across encodings. Report observed spread. Do not infer an independent fleet failure rate, p99 service guarantee or a cold-device distribution. File-system synchronization is measured as returned by this OS. This does not establish power-loss durability.

## 2. Does the current layout support the proposed benefit?

Check each recorded log frame against the independent reference, raw-block identity and stored timing order. On a common relative time axis compare JSON and TXT coverage inside each of 250 publication groups at every distinct append event. Count groups where each side has an accepted position absent on the other side. Equal and subset relationships fail the necessary condition for conditional sharing. Repeat with worker receipt time as a diagnostic only. A receipt before durable append does not establish recovery. Verify the detector on deliberately crossing synthetic sets and on a tampered frame.

The two runs were sequential, with the same output schema and input order. Alignment is a structural check of recorded histories under interchangeable summary semantics. It cannot establish live failover, storage independence or compatibility across future plans. Require real, independently recoverable, non-nested obligations under two legal plans before advancing this hypothesis to performance testing.

## 3. Independent arithmetic check

Rebuild all cells of the source expiry analysis from traces without importing either study's code. Count required positions using direct scans and a different cost calculation. Recheck the handoff counts by enumerating attainable sets of copied items for up to five ranges. Include the unresolved branch and unsafe shortcut. Any discrepancy blocks use of the disputed figures. Matching calculations validate the modeled counts only. They do not validate the model inputs.

## Decision and reproducibility

Keep the raw observations, exact code and protocol fingerprints, environment, hashes of inputs, negative controls and repeat commands. Link findings to a claim register with limitations and next tests. Never pool simulations with measured transfers. Reopening the performance or patent question needs new evidence about the failed assumption.
