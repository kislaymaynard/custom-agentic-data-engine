# Can we rely on the recovery assumptions?

**January 1, 2027 · Internal audit under the [project evidence standard](evidence-standard.md)**

**Decision.** Reject the 252 ms deadline as a reliable allowance for the tested local copy path. Keep the handoff result at the level of a bounded model. The current ordered log format offers no observed opportunity for the proposed capacity savings under interchangeable summaries. The proposed mechanism remains a research question.

[Protocol recorded before testing](evidence-audit-plan.md) · [Raw copy observations](../artifacts/empirical/copy-check-01/trials.jsonl) · [Summary](../artifacts/empirical/copy-check-01/summary.json) · [Independent calculation](../artifacts/empirical/evidence-audit-01/audit.json)

## 1. Copy deadline rejected on the tested path

The [earlier study](handoff-results.md) assumed constant bandwidth of 1,600 MB/s and 2 ms of setup. That gives 252 ms for a contiguous 400 MB transfer. We tested this duration on the same local machine. The primary endpoint includes a fresh read and SHA-256 verification. The other endpoints expose how timing depends on the definition of completion.

| Elapsed from opening the input and creating a new file | Median | p95 | Maximum | Within 252 ms |
| --- | ---: | ---: | ---: | ---: |
| Last write returned | 288.6 ms | 1,412.0 ms | 2,569.6 ms | 39/100 |
| File and directory synchronized | 311.2 ms | 1,443.5 ms | 2,571.2 ms | 37/100 |
| Reopened and verified | 472.9 ms | 1,598.3 ms | 2,732.6 ms | 1/100 |

**Every copy matched its source segment.** The primary endpoint missed the 200 ms threshold 100 times, the 252 ms threshold 99 times, 300 ms 97 times and 500 ms 45 times. Even before synchronization or verification, 61 of 100 writes missed 252 ms. The zero-miss criterion therefore fails at every endpoint.

| Pass and format | Verified copies | Median including verification | p95 including verification | Within 252 ms |
| --- | ---: | ---: | ---: | ---: |
| 1 · JSON | 25 | 563.9 ms | 1,608.0 ms | 0 |
| 1 · TXT | 25 | 618.8 ms | 1,575.2 ms | 0 |
| 2 · JSON | 25 | 438.0 ms | 1,035.5 ms | 0 |
| 2 · TXT | 25 | 424.4 ms | 1,849.5 ms | 1 |

The two passes copied 40 decimal GB total across 50 source positions. Each of the original 10 GB JSON and TXT files was hashed before timing, then each segment was copied twice in counterbalanced order. The median absolute difference between repeated verification times for the same segment was **267.6 ms**, with a maximum of **2,308.3 ms**. The pass-to-pass spread is material. These repeated, local observations support a counterexample to a fixed allowance. They cannot establish a fleet-wide miss probability, a device limit, an encoding speed ranking or a substitute production deadline.

No system cache flush, physical power-loss test, source expiry or remote transfer occurred. System activity was uncontrolled. The synchronization measurement ends when the OS returns. Temporary copies were removed after checking them. The [manifest](../artifacts/empirical/copy-check-01/manifest.json) preserves the source, protocol, segment identities, order seed and environment.

## 2. Check of actual recovery evidence

A [separate checker](../experiments/evidence_audit.py) read both historical write-ahead logs, checked frame hashes and compared each event with its independently prepared block reference, original source hash, sequence and signed sum. Both logs contained 6,250 frames and 101,090 summary events each. They were byte-identical.

For each 25-block publication group we compared the two histories on a common relative clock at every distinct append-completion time. Across **250 groups and 12,500 event times**, there were **zero** points where each history needed a block the other had already preserved. Repeating the comparison at result-receipt times also yielded zero on these traces. Delivery to the coordinator alone is insufficient for durable recovery.

The structure explains the result. The writer appends contiguous positions. Under the assumption that every accepted summary is usable by both alternatives, each plan still needs a suffix of the same ordered group. Any two such suffixes are nested. The timing model cannot create a capacity advantage in that case. The two recorded runs are separate executions of the same layout. Time alignment is a diagnostic, not a live handoff between distinct plans. A new experiment would need independently restorable partial artifacts under two legal layouts and a real replay test after a failure.

## 3. What reproduced

The checker imported neither original planning script. It rebuilt costs by ranking gaps within spans, then enumerated all pre-decision sets and computed remaining demand after every choice. It matched **all 144 retention scenarios**, **eight timing controls** and **44,448 bounded cases**, including the 2,156 cases requiring a timely choice and 872 unsafe shortcut cases. This independently recomputes the arithmetic from the same data. It is not independent replication by a separate team. The counts provide no evidence of frequency in live operation.

The [new regression tests](../tests/test_evidence_gates.py) include an overlapping case that must trigger the detector, tampering with and without recalculating the log checksum, an incomplete trial set, a one-nanosecond deadline miss and a changed model result. The [combined validation](../artifacts/empirical/validation-16/evidence.json) passed 146 tests and four fault-model commands. Passing those tests verifies the recorded counterexamples too. It does not resolve the [two open runtime failures](runtime-review.md).

## Reproduce

The portable tests use small archived measurements. The log audit requires the local engine logs from the original 100 GB trials. The copy experiment uses the original 10 GB pair, writes 40 GB cumulatively and retains one temporary 400 MB target at a time. Use fresh output paths. Repeated measurements are expected to differ.

```sh
.venv/bin/python -m unittest discover -s tests -p test_evidence_gates.py -v
base=artifacts/local-benchmarks/ghcnd
.venv/bin/python -m experiments.evidence_audit \
  --local "$base/stream-100gb-01" --output artifacts/empirical/evidence-audit-new
.venv/bin/python -m experiments.copy_evidence \
  --inputs "$base/inputs" --output artifacts/empirical/copy-check-new
```
