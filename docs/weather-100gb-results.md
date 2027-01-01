# 100 GB per format under a reader memory cut and worker failure

**Both runs passed the data checks.** In one paced local replay per format, JSON and TXT each processed about 2 million monthly records/s and finished within 0.12 seconds of the final scheduled release. Reducing the reader budget produced several seconds of queueing. The later worker failure was recovered within one normal 400 MB publication interval in both runs. The trials ran December 31, 2026 in Detroit, January 1, 2027 UTC.

[Explore the interactive chart](../artifacts/empirical/weather-100gb-01/replay.html) · [JSON results](../artifacts/empirical/weather-100gb-01/json/result.json) · [TXT results](../artifacts/empirical/weather-100gb-01/txt/result.json) · [Independent audit](../artifacts/empirical/weather-100gb-01/audit.json)

## Throughput and latency

| Per 100 GB file | JSON | TXT |
| --- | ---: | ---: |
| Measured elapsed seconds | 156.335 | 156.323 |
| Logical MB/s at 640 MB/s offered | 639.65 | 639.70 |
| Monthly rows/s | 1,998,909 | 1,999,062 |
| Average CPU cores used | 2.51 | 2.14 |
| Release to publication p50 | 494 ms | 433 ms |
| Release to publication p95 | 10.395 s | 6.570 s |
| Release to publication p99 | 12.156 s | 8.409 s |
| Initial 20 GB p99 | 713 ms | 660 ms |
| Final 20 GB p99 | 670 ms | 660 ms |
| Blocks taking more than 1 second to publish | 1,750 of 6,250 | 1,113 of 6,250 |
| Last release to shutdown | 110 ms | 98 ms |

Both formats kept up over the full interval. The input schedule limits the observed throughput, so the small difference in MB/s cannot rank maximum capacity. The [earlier unpaced 10 GB scans](weather-10gb-results.md) used a different schedule and executor. Each latency observation starts at a 16 MB block's original scheduled release and ends when the containing Delta commit returns. Percentiles use nearest rank over blocks. They include waiting for a batch, ordered output and any upstream backlog. They do not measure when an external consumer first sees an individual record.

## Where delay accumulated

| Memory intervention | JSON | TXT |
| --- | ---: | ---: |
| Sampled reader RSS peak in initial 20 GB | 514.1 MiB | 362.4 MiB |
| Sampled reader RSS peak during cut | 154.1 MiB | 99.5 MiB |
| Input rate during cut, including phase change | 259.5 MB/s | 314.5 MB/s |
| Largest scheduled backlog immediately after a commit | 7.744 GB | 5.408 GB |
| Seconds to regain the dispatch schedule after the cut | 26.11 | 13.63 |
| Progress when dispatch first caught up | 49.552 GB | 39.312 GB |
| Largest simultaneous RSS sample, readers plus writer | 698.8 MiB | 531.8 MiB |
| Largest individual reader high-water RSS | 187.5 MiB | 146.1 MiB |
| Writer high-water RSS during timing | 90.3 MiB | 86.1 MiB |

The drop from four readers to one lasted 20.04 s for JSON and 16.53 s for TXT. The same 5.2 GB of input was scheduled over 8.125 s. The chart subtracts published bytes of input from bytes scheduled by each commit time. The audit also measures work awaiting its **first dispatch** just before assigning each new block. That queue peaked at 7.776 GB for JSON and 5.440 GB for TXT. Neither figure is a RAM allocation.

Catch-up begins at the publication ending the cut. It ends at the first of 25 consecutive blocks dispatched within 25 ms of schedule. Both runs recovered before the worker exit. TXT caught up 12.48 seconds sooner. JSON workers spent 297.2 summed seconds decoding and rebuilding source rows, compared with 242.2 for TXT. These worker times overlap. A useful follow-up is to test smaller decode batches under the same reader allowance while keeping release times, record checks and publication boundaries fixed.

## Worker loss and correctness

| One lost 16 MB assignment at 72 GB | JSON | TXT |
| --- | ---: | ---: |
| Pre-exit marker to detection | 3.0 ms | 2.2 ms |
| Pre-exit marker to durable append and processing | 191.0 ms | 199.7 ms |
| Pre-exit marker to Delta publication | 548.2 ms | 568.5 ms |
| Original scheduled release to Delta publication for that block | 666.1 ms | 658.4 ms |
| Separate warm engine reopen | 518.0 ms | 509.0 ms |

The writer published 101,090 unique block/element summaries in 250 data commits per run. Live and reopened state matched the reference. Both the custom and independent Delta readers agreed on all persisted fields. The [post-run audit](../experiments/audit_replay.py) rehashed both 100 GB files, verified each block's timing, checked process replacement, decoded every persisted summary against the original reference and found no missing or duplicate outputs. Both formats produced logical output SHA-256 `38a0f6e75b86e720a3f49d90ce494c6ed3a213442938d650a3a569f317b28e38`.

Each run accounted for 8,012 engine sync operations and 23,926,257 engine write bytes. The results support one local recovery scenario with a surviving writer. They do not establish general exactly-once processing, bounded long-run state, distributed throughput, petabyte-scale capacity, agent benefits or patent novelty.

## Evidence

The [run manifest](../artifacts/empirical/weather-100gb-01/run.json) records the pinned plan, environment and code hashes. The [replay manifest](../artifacts/empirical/weather-100gb-01/replay.json) identifies the generated inputs. The [original block hashes](../artifacts/empirical/weather-100gb-01/inputs.json) and [reference TSV](../artifacts/empirical/weather-100gb-01/reference.tsv) accompany the [JSON trace](../artifacts/empirical/weather-100gb-01/json/timings.json.gz) and [TXT trace](../artifacts/empirical/weather-100gb-01/txt/timings.json.gz). Both compressed JSON traces use nanoseconds from the trial origin for timestamps, and nanosecond durations for service components. The [combined validation](../artifacts/empirical/validation-14/evidence.json) passed 136 tests and four model checks. The new tests cover array seams, source corruption, invalid schedules, recovery thresholds, real process loss and rejection of altered traces.

## What ran

The [plan](weather-100gb-plan.md) fixes the release schedule, intervention points and failure criteria. The [materializer](../experiments/prepare_replay.py) wrote **two 100,000,000,000-byte files** locally in 351.63 seconds. It checked the original encoded file hash on each pass and adjusted only the JSON framing between cycles. Both formats use the same [previous NOAA GHCN-Daily sample](weather-10gb-results.md) from [Menne et al., version 3.35](https://doi.org/10.7289/V5D21VHZ). One cycle contains 31,250,000 record positions selected from 35,467 station files. The ten cycles reuse those observations. This is a local replay of previously downloaded data.

The [stream runner](../experiments/weather_stream.py) assigns contiguous byte ranges to spawned readers on one eight-CPU, 16 GiB macOS ARM64 machine. Each scheduled arrival makes another 16 MB available, starting at time zero. The clock advances every 25 ms even during a stall. Unread work stays in the source file. At most one raw block per reader is in service and the reorder window holds at most two block identities per reader. The writer validates and appends in global block order, publishes each 400 MB of input as a group of summaries, then checkpoints. A separate process ran each format in order, JSON then TXT. No cache flush or network ingestion was involved.

The 256 MiB reservation per reader controls concurrency. At 20 GB the coordinator drained pending assignments and retired three readers. At 25.2 GB it started three replacements. Each completion reports its process peak RSS, checked against the reservation. The coordinator also sampled resident memory after each checkpoint. The shared pages of multiple processes may be counted more than once, and samples can miss peaks. The budget applies to reader admission. The operating system, writer and file cache have no imposed memory cap. This experiment leaves the writer's resident summary history in place.

At 72 GB, after draining the preceding commit, the assigned reader verified and reduced block 4,500. It wrote a timestamped diagnostic marker and exited with code 73 before sending a result. The writer detected EOF, confirmed the exit and assignment, spawned one replacement, and retried only the lost range. The marker contains timing and identity information. No partial aggregate was reused. The live writer does not retry failed storage operations. This test covers one reader exit in each run. It leaves [ambiguous WAL write errors and catalog access](runtime-review.md) open.

## Coverage and independent checks

Each run processed **312,500,000 monthly records** across 112 elements and classified all 9,687,500,000 daily slots. The totals were 8,250,721,240 accepted, 1,426,450,020 missing and 10,328,740 quality-flagged. Every ordered 50,000-row block had to reconstruct the original fixed-width bytes and match its SHA-256. A separate C++ reference provided expected counts and signed sums by block and element. Every repeated position has its own global block index. One 16 MB retry brought actual input requested per run to 100,016,000,000 bytes. It contributed no extra records to output.

The writer stores block/element summaries and their source hashes. The large input records remain in the files. Worker and engine startup, scheduled waits, reading, validation, recovery, monitoring, durability and shutdown are timed. File creation, build, reference loading, subsequent table reads, reopen and the independent audit are outside the timed interval. Logical input rates are distinct from disk bandwidth and raw-row Delta throughput.

## Reproduce locally

Use Python 3.12, the locked validation dependencies, a C++17-capable `clang++` and POSIX process tools. Start with the [10 GB fixture instructions](weather-10gb-results.md#reproduce). The two larger files require 200 GB plus a 40 GiB reserve for generation. The original files, large replays, compiled kernel, checkpoints, WAL and Delta tables stay under the ignored `artifacts/local-benchmarks/ghcnd/` directory. Use fresh destinations. Reuse the existing `replay-100gb` directory to skip materialization on this machine.

```sh
base=artifacts/local-benchmarks/ghcnd
inputs="$base/replay-new"
work="$base/stream-new"
metrics=artifacts/empirical/weather-100gb-new
uv run --locked --extra validation python -m experiments.prepare_replay \
  --inputs "$base/inputs" --output "$inputs" --cycles 10
uv run --locked --extra validation python -m experiments.weather_stream \
  --inputs "$inputs" --local "$work" --output "$metrics"
uv run --locked --extra validation python -m experiments.audit_replay \
  --inputs "$inputs" --local "$work" --metrics "$metrics" --output "$metrics/audit.json"
uv run --locked --extra validation python -m experiments.plot_replay \
  --metrics "$metrics" --output "$metrics/replay.html"
```
