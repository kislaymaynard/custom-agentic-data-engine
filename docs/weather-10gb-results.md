# Processing 10 GB of weather records in JSON and plain text

December 31, 2026. **All six scans passed.** Four workers took a median of **9.46 s for TXT** and **10.97 s for JSON**. Each scan decoded the full 10 GB file, checked the original bytes and computed element-level statistics. The durable engine stored 10,109 block summaries. This test measures a parallel file scan with durable aggregate output.

## Results

| Format | Readers | Runs | Median seconds | Median MB/s | Million records/s | Speedup over one reader |
| --- | ---: | ---: | ---: | ---: | ---: |
| TXT | 1 | 1 | 32.68 | 306.0 | 0.956 | 1.00× |
| TXT | 4 | 2 | 9.46 | 1,057.0 | 3.303 | 3.45× |
| JSON | 1 | 1 | 36.93 | 270.8 | 0.846 | 1.00× |
| JSON | 4 | 2 | 10.97 | 911.2 | 2.848 | 3.37× |

The four-reader TXT runs delivered 16.0% higher median input throughput. The comparison uses the same records, native reducer, output obligations and host. The TXT parser knows exact field positions. The JSON parser builds dictionaries with the Python standard library. This is specific to these implementations and encodings. In each row, elapsed time and rates are summarized separately. Speedup divides the single-reader elapsed time by the four-reader median time.

| Trial in run order | Seconds | MB/s | Block service p99 ms | Dispatch to publish p99 ms | Largest worker RSS MiB | Reopen ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| [TXT × 4](../artifacts/empirical/weather-10gb-01/01-txt-4/result.json) | 9.285 | 1,077.0 | 80.5 | 651.7 | 142.0 | 57.0 |
| [JSON × 4](../artifacts/empirical/weather-10gb-01/02-json-4/result.json) | 11.011 | 908.2 | 91.8 | 624.4 | 180.4 | 55.6 |
| [JSON × 4](../artifacts/empirical/weather-10gb-01/03-json-4/result.json) | 10.939 | 914.2 | 88.6 | 593.2 | 185.7 | 58.4 |
| [TXT × 4](../artifacts/empirical/weather-10gb-01/04-txt-4/result.json) | 9.644 | 1,036.9 | 72.9 | 495.6 | 142.1 | 56.2 |
| [JSON × 1](../artifacts/empirical/weather-10gb-01/05-json-1/result.json) | 36.930 | 270.8 | 67.7 | 1,544.9 | 175.3 | 57.5 |
| [TXT × 1](../artifacts/empirical/weather-10gb-01/06-txt-1/result.json) | 32.679 | 306.0 | 60.2 | 1,368.1 | 143.8 | 58.1 |

Each trial has a sibling `timings.json` with all 625 block measurements, observed process IDs and 25 publication/checkpoint windows. Worker service includes local reads, decoding, reconstruction, source hashing and reduction. Dispatch to publish includes time in the worker queue, in-order processing and waiting for the next 25-block commit. These are nearest-rank percentiles per trial, for 16 MB blocks. Reopen measures warm recovery of the summaries separately. RSS is each worker's own peak, with the largest reported per trial. The coordinator peaked between 51.6 and 58.3 MiB in these runs. Those separate peaks do not measure simultaneous machine-wide memory.

The four-reader trials averaged 3.82–3.90 CPU cores. Parsing plus reconstructing original records accounted for about 71% of summed measured worker phase time for TXT and 75% for JSON. These parallel times overlap. Processor utilization and the work breakdown suggest testing a lower-allocation parser next. Publication used 25 data commits after initialization, 812 engine sync operations and 2,357,023 accounted write bytes per run. The aggregate write volume is much smaller than the source volume.

## Data and scope

Source credit — Menne et al. (2012), [Global Historical Climatology Network – Daily, version 3.35](https://doi.org/10.7289/V5D21VHZ), NOAA National Climatic Data Center, accessed December 31, 2026. The separate [version file](https://www.ncei.noaa.gov/pub/data/ghcn/daily/ghcnd-version.txt) reported `3.35-upd-2026123018`. [NOAA's format guide](https://www.ncei.noaa.gov/pub/data/ghcn/daily/readme.txt) describes monthly station and element records, daily flags and the missing-value code.

We downloaded the [station archive](https://www.ncei.noaa.gov/pub/data/ghcn/daily/ghcnd_all.tar.gz) once in two continuous HTTP ranges with matching entity tags. The 3,830,946,610-byte gzip archive passed its integrity check. The first 31,250,000 complete records from 35,467 station files in archive order supplied both encodings. This is a geographic prefix, so it should not be used as a representative global sample. The endpoint changes over time. The [download record](../artifacts/empirical/weather-10gb-01/download.json) includes the local SHA-256 and response metadata.

Both local inputs are exactly **10,000,000,000 bytes** each. Each monthly record occupies 320 bytes including framing. The JSON file is a valid array of objects with station, numeric year-month, element and the original 248-character daily field. The text file uses labels, year and month fields, and the same daily field. The reader handles this specific layout. Generic variable-width JSON streams need a different block splitter.

| Local location under `artifacts/local-benchmarks/ghcnd/` | Contents |
| --- | --- |
| `inputs/weather.json` | Full JSON array |
| `inputs/weather.txt` | Full labeled text |
| `ghcnd_all.tar.gz` | Original compressed archive |
| `inputs/reference.tsv` | Independent per-block/element totals |
| `runs-01/<trial>/delta/` | Actual per-trial summary tables with corresponding WAL and checkpoint in the parent directory |

These large data files and trial workspaces are ignored by Git. The [inputs manifest](../artifacts/empirical/weather-10gb-01/inputs.json) preserves both encoded file hashes, all original block hashes, and preparation code fingerprints. The [reference table](../artifacts/empirical/weather-10gb-01/reference.tsv) is small enough to accompany the results.

## Correctness checks

1. The [preparation script](../experiments/prepare_weather.py) hashed each original block of 50,000 raw 270-byte rows before conversion. A [standalone reference program](../experiments/ghcnd_reference.cpp) parsed original numeric fields with standard C++ integer conversion. The [timed decoder](../experiments/weather_benchmark.py) reconstructed the original rows from each encoding and verified all block hashes in order, including station IDs, dates, data and flags.
2. The [custom native reducer](../custom_engine/weather_kernel.cpp) parsed all 31 day slots using digit arithmetic. Every block matched the reference for monthly row count, missing count, flagged count, accepted count and signed sum per element. Values retained their native units. We counted −9999 as missing and excluded nonmissing entries with a nonblank quality flag. Short months include missing placeholder slots.
3. Each scan covered **968,750,000 slots** across 112 elements. There were **825,072,124 accepted**, **142,645,002 missing** and **1,032,874 quality-flagged**. Missing and flagged slots were accounted for explicitly. No mismatched records or summaries were found.
4. The coordinator required complete ordered block coverage, then used the existing engine to append, sum, publish and checkpoint summaries. The live and reopened states matched. The custom Delta reader and independent `deltalake` reader matched all output fields. A separate [post-run verifier](../experiments/verify_weather.py) rehashed the inputs and decoded persisted summary identities, counts, hashes and sums directly against the TSV. It checked 60,654 summaries across the six runs.

All runs produced the same canonical logical output SHA-256, `2ac781c2575dbaf9cefd9e0b1ab2cfe64b3cb9a3645bd898f1a68ccf5323bb7d`. Delta table IDs, file paths and timestamps are allowed to differ. See the [audit](../artifacts/empirical/weather-10gb-01/audit.json), [metric summary](../artifacts/empirical/weather-10gb-01/summary.json), [runtime manifest](../artifacts/empirical/weather-10gb-01/run.json), [measurement plan](weather-10gb-plan.md) and [132-test validation](../artifacts/empirical/validation-12/evidence.json). Tests also cover partial JSON slices, damaged separators, a same-size data change, reordered records, negative values, missing values, quality flags and malformed numbers.

## Interpretation

These six scans read 60 decimal GB of repeated logical input on one eight-CPU, 16 GiB macOS ARM64 machine. Each trial used a fresh process and up to two outstanding blocks per worker. Elapsed time includes worker startup and shutdown, validation, summary WAL writes, Delta publication and checkpointing. It excludes downloading, encoding, compilation, preflight file hashes, loading the reference, post-run output checks and reopening. No cache flush was attempted. Logical MB/s cannot be read as physical disk bandwidth. The two four-worker repeats and one single-worker control per format support a descriptive comparison only.

The result applies to keyed reductions over a finite historical workload. It does not establish raw-row Delta write throughput, continuous arrival latency, long-run bounded state, distributed capacity, agent planning benefit or patent novelty. The existing engine retains summary history. The earlier [ambiguous WAL and catalog issues](runtime-review.md) remain open. No error injection or automatic retry occurred during these timed scans.

## Reproduce

Use the existing inputs and fresh destinations. Python 3.12, the validation extra and a C++17-capable `clang++` are required. Use the locked environment. Stop other intensive jobs during timing.

```sh
base=artifacts/local-benchmarks/ghcnd
metrics=artifacts/empirical/weather-10gb-new
uv run --locked --extra validation --extra agentic python -m experiments.weather_benchmark \
  --inputs "$base/inputs" --local "$base/runs-new" --output "$metrics" \
  --sequence txt:4,json:4,json:4,txt:4,json:1,txt:1
uv run --locked --extra validation --extra agentic python -m experiments.verify_weather \
  --inputs "$base/inputs" --local "$base/runs-new" --metrics "$metrics" --output "$metrics/audit.json"
```

To build the inputs on another machine, download the same archive if available and verify its recorded hash first. Use a fresh path for the generated files. A newer archive defines a different experiment.

```sh
base=artifacts/local-benchmarks/ghcnd
mkdir -p "$base"
curl --fail --show-error --location --no-clobber \
  https://www.ncei.noaa.gov/pub/data/ghcn/daily/ghcnd_all.tar.gz --output "$base/ghcnd_all.tar.gz"
gzip -t "$base/ghcnd_all.tar.gz"
shasum -a 256 "$base/ghcnd_all.tar.gz"
uv run --locked --extra validation --extra agentic python -m experiments.prepare_weather \
  --archive "$base/ghcnd_all.tar.gz" --output "$base/inputs"
```
