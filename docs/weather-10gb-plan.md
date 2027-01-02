# Ten gigabytes per format on real NOAA observations

December 31, 2026. Local measurement plan after a 110,001-record smoke check and before the full scans. The objective is to check every record and measure processing of the same data in two encodings. This is a closed file backlog with parallel readers and a single local writer.

## Input and output

Use the first 31,250,000 complete monthly station/element records in archive order from the [NOAA GHCN-Daily archive](https://www.ncei.noaa.gov/pub/data/ghcn/daily/ghcnd_all.tar.gz). Follow the [NOAA fixed-width specification](https://www.ncei.noaa.gov/pub/data/ghcn/daily/readme.txt). Keep all 31 day slots, including missing days and flags. Encode one JSON array of objects and one labeled ASCII text file, each 320 bytes per record including separators and newline. This yields exactly 10,000,000,000 bytes per file. Both are generated locally from the downloaded station text. No repeated sample, filler records or separate random data.

Compute record count, missing slots, nonmissing slots with a nonblank quality flag, accepted slots and signed sum of accepted values per element per block. A value of −9999 is missing. A nonblank quality flag excludes that value from the sum. Keep native integer units separate across elements. These are computational checks, not a scientific analysis of the station population.

## Correctness

The preparation process hashes original fixed-width records in order, per 50,000-row block. A separate C++ reference reads those originals and computes numeric results with standard-library integer parsing. Each timed worker decodes one assigned byte range with the Python standard JSON decoder or a labeled text parser, reconstructs the exact original bytes and verifies the block hash. The native reducer parses the 31 numeric fields separately. Check all per-block groups before appending. Reject missing, duplicated, reordered or altered records. Record any failures in fresh output locations.

The existing engine gets one event per block/element summary, stores the signed sum as the event value, and retains counts and source hash in the payload. The stable integer key is the four-byte element code. The engine retains its WAL in memory, so sending raw input events through this path would exceed the intended memory budget. Raw data remain in the source files. Publish to Delta and checkpoint every 25 blocks. Verify all summary columns, exact state and recovered progress using both the custom and independent Delta readers. Require a common logical output digest for all formats and worker counts.

## Measurements

Run fresh child processes sequentially. Use TXT, JSON, JSON, TXT with four spawned readers, followed by JSON and TXT with one spawned reader each as exploratory controls. Each reader gets a path and offset. Cap outstanding blocks at two per worker. Include worker startup and shutdown, scan, parsing, hash and reference checks, reduction, durable append, processing, publication and checkpointing. Exclude download, conversion, build, input preflight, reference loading, post-run oracle reads and warm recovery. Report those scopes separately. No controlled cache flush. Use decimal MB/s and GB, and binary MiB for RSS.

Keep the elapsed time, records/s, throughput, CPU, process high-water RSS, 625 block timings, 25 publication timings, and per-element totals. The p99 is the nearest rank across blocks for a trial. Dispatch-to-publish includes waiting for earlier work and for a 25-block commit. First-byte network arrival, per-event latency, visibility polling and durable raw-row throughput are outside this metric. Two observations per four-worker format and a single one-worker run give descriptive comparisons only.
