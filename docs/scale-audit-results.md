# What the weather traces tell us about distribution

**Decision on January 1, 2027.** The prior data establish a local replay result. They also identify a skewed key that should be included in the [distributed pilot](distributed-validation-plan.md). They provide no estimate of how many machines we need.

[Analysis plan](scale-audit-plan.md) · [Machine-readable result](../artifacts/empirical/scale-audit-01/results.json) · [Analysis code](../experiments/scale_audit.py) · [Tests](../tests/test_scale_audit.py) · [Original report](weather-100gb-results.md)

## What was actually measured

I rechecked nine archived files against [snapshot 09](../artifacts/empirical/final-source-snapshot-09.json), including both event traces, the C++ reference and the independent [output audit](../artifacts/empirical/weather-100gb-01/audit.json). This analysis reused the earlier full-file and Delta verification. It did not repeat the scans.

| Quantity per local replay | JSON | TXT |
| --- | ---: | ---: |
| Original framed input × cycles | 10 GB × 10 | 10 GB × 10 |
| Logical bytes, retries excluded | 100 GB | 100 GB |
| Additional reads after worker exit | 16 MB | 16 MB |
| Scheduled input | 640 MB/s | 640 MB/s |
| Input divided by elapsed time | 639.65 MB/s | 639.70 MB/s |
| Scheduled release to commit return, p99 | 12.156 s | 8.409 s |
| Blocks above one second, out of 6,250 | 1,750 | 1,113 |
| Maximum configured readers / reader PIDs over run | 4 / 8 | 4 / 8 |
| Hosts per run | 1 | 1 |
| Summary rows / data commits | 101,090 / 250 | 101,090 / 250 |
| Engine-accounted bytes written | 23,926,257 | 23,926,257 |

Each rate includes the reader budget cut and a process exit. A run finishing close to the input schedule can still leave many blocks waiting seconds. The engine write counter is about 0.024% of the logical input. It counts the engine's recorded writes for this summary pipeline. It gives no physical storage or network measurement, and cannot support a claim about ingesting 100 GB of raw records into Delta. External visibility was not timed. There was one run per format, both using the same observations.

## A concrete risk when we add nodes

The original sample has 31,250,000 monthly records, 625 distinct block hashes and 112 weather elements. **PRCP accounts for 15,116,945 rows (48.37%).** This is a count in one archive prefix. It is not an estimate for other periods, stations or data sources.

Consider an additional job that computes one global total per element. If all rows for an element must go to the same reducer, at least 48.37% of the raw rows land on one reducer even with a perfect assignment of the remaining keys. We calculated the following placements using the [fixed rule](scale-audit-plan.md) on one original 10 GB sample. The original benchmark stops at per-block summaries. It never performed this exchange.

| Hypothetical workers | Largest reducer's raw row share | Raw rows crossing workers | Block summaries crossing workers |
| ---: | ---: | ---: | ---: |
| 1 | 100.00% | 0 | 0 |
| 2 | 71.10% | 15,669,664 | 5,058 |
| 4 | 51.87% | 23,428,272 | 7,589 |
| 8 | 49.45% | 27,395,717 | 8,850 |
| 16 | 49.40% | 29,319,398 | 9,470 |

The columns count different items. In the four-worker example, the busiest reducer would process 16,209,576 raw rows. With one exact partial per nonempty block and key, the busiest reducer would merge 2,863 partials. Partial sizes, batching, compression, CPU time and actual network bytes are unmeasured. No speedup follows from dividing the counts.

**Pilot decision.** Run both routes on the same frozen input and require identical final integer totals. Track the busiest reducer and verified remote bytes per worker. Include a separate workload where actual rows have to move. Otherwise a summary-only test could conceal a network bottleneck. Repeat with held-out data and controlled skew before generalizing.

## Reproduction

Run from the project root with the locked validation environment and the archived artifacts, using a fresh output path.

```sh
.venv/bin/python -m unittest discover -s tests -p test_scale_audit.py -v
.venv/bin/python -m experiments.scale_audit --output artifacts/empirical/scale-audit-new
cmp artifacts/empirical/scale-audit-01/results.json artifacts/empirical/scale-audit-new/results.json
```

The tests include duplicate, negative-index, missing and wrong-size reference controls, a hand example, and a second count using a source-to-destination matrix. They also check that reader PIDs cannot be interpreted as machines in this report. The script describes a fixed historical study. Its single-host scope comes from the [local process implementation](../experiments/weather_stream.py). A cluster report will require independent infrastructure records.
