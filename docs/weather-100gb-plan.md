# Paced 100 GB weather replay

December 31, 2026, local time. This plan precedes the timed trials. The question is whether the local summary pipeline keeps up with scheduled arrivals, drains accumulated work after a reader memory cut and recovers a lost result without gaps or duplicate output.

## Fixed workload

Use the [previously verified 10 GB pair](weather-10gb-results.md). Materialize ten consecutive cycles into one 100,000,000,000-byte file per encoding. Verify the base SHA-256 on every copy. Only the JSON delimiters at the seams change to preserve a single array. Each format has 312,500,000 monthly rows, derived from the same 31,250,000 original positions. The independent reference and raw block hashes repeat every 625 blocks. Process every byte and use global block numbers in output, even when content repeats.

Run JSON then TXT in separate processes. One run per format. Release 16 MB blocks every 25 ms from a fixed monotonic origin, starting at time zero. This offers 640 decimal MB/s, or two million monthly rows/s, below the earlier four-reader rates. Arrival times keep advancing during stalls. Readers fetch eligible ranges from local storage on demand. This simulates a replayable upstream log with a backlog on disk. No network producer, cache flush or separate broker is involved.

| Zero-based block range | Policy |
| --- | --- |
| 0–1,249 | Four readers under normal credits |
| 1,250–1,574 | Reduce the reader allowance from 1,024 to 256 MiB. Retire three processes and process 5.2 GB with one reader. |
| 1,575–6,249 | Restore four readers and measure how soon dispatch returns to schedule. At block 4,500, terminate the assigned process after reduction and before handing its result to the writer. |

Reserve 256 MiB per reader based on the previous observed peaks. Each can read only one 16 MB block at a time. Allow at most two outstanding block identities per reader, including reordered summaries. Drain at each allowance boundary. Check each worker's reported peak RSS against its reservation. Sample the writer and active readers at each commit. This tests application admission under a reduced memory budget. It does not constrain the kernel, file cache or the writer's growing history. Do not induce system-wide memory exhaustion.

## Measurement and rejection conditions

Time engine opening, worker startup, paced dispatch, validation, reduction, durable summary publication every 25 blocks, checkpoints, monitoring, replay, draining and shutdown. Exclude materialization, compilation, loading the reference and post-run checks. Preserve each block's scheduled release, dispatch, service, ordered append and publication times. Report nearest-rank p50, p95 and p99 latency relative to the original schedule, actual throughput, lateness at phase boundaries, memory and separate warm engine reopen. Define dispatch recovery as the first run of 25 consecutive blocks dispatched within one interval of schedule following the cut. Count the retry's bytes separately. Compare steady windows within the same run. These descriptive trials do not estimate confidence intervals or peak rates.

Detect the injected process loss on its pipe, confirm the exit code and assigned block, and replace that one process. Only its unaccepted assignment is eligible for retry. Record time to ordered append and publication from the worker's pre-exit timestamp. Abort on writer errors, unexpected exits, digest or group mismatches, or extra retries. Require every assigned position in order, all signed sums and slot counts checked, one recovery per file, no unpublished debt, recovered state equal to live state, both Delta readers matching the independent reference and common output hashes. Report failure to catch up separately from data correctness.
