# Sprint 2 · Moving full records across worker VMs

**The adaptive rule reduced average load imbalance under skew and used fewer partial groups than splitting every key. It showed no consistent speed advantage.** We ran 24 comparison jobs and two smoke checks on three Linux guests sharing one Mac. Each comparison produced a verified Delta commit. The maximum job generated 2 GiB of records and moved 1 GiB of them over a direct worker connection.

[Plan](sprint-2-plan.md) · [First sweep](../artifacts/empirical/sprint-2-guests-01/audit.json) · [Amendment](sprint-2-followup.md) · [Corrected sweep](../artifacts/empirical/sprint-2-guests-02/audit.json) · [Reproduction](../deploy/sprint1/shuffle-lab.md)

## What was tested

The [previous pilot](sprint-1-vm-results.md) sent 2,040 application bytes for a 1 GB input. This time the [workers](../agentic_engine/pilot_worker.py) routed 256-byte records before aggregation. Each worker generated a disjoint input half. A bounded TLS frame carried up to 4,096 records. The receiving worker decoded the transferred records and aggregated them with the ones it retained. The job produced 64 keyed integer totals.

**Key** placed each key on one reducer. **Stripe** split all keys by row parity. **Adaptive** remembered keys exceeding 12.5% of the previous local block and split only those keys by row parity. The first block had no memory. All three strategies moved exactly half the logical input, while bytes in each direction varied. The experiment deliberately used symmetric, deterministic data and matched source-block boundaries.

## Placement results

For each corresponding pair of source blocks, we counted the rows assigned to the busier reducer and divided by 8,192. The table averages those shares. A perfectly balanced assignment scores 50%. Measurements agreed across both revisions.

| Profile | Key | Stripe | Adaptive | Worst adaptive block | Adaptive partial groups |
| --- | ---: | ---: | ---: | ---: | ---: |
| Uniform | 50.00% | 50.00% | 50.00% | 50.00% | 64 |
| Stable dominant key | 87.50% | 50.00% | 50.49% | 87.50% | 65 |
| Key changes every 8 blocks | 87.50% | 50.00% | 54.88% | 87.70% | 66 |
| Larger fixture, change every 32 blocks | 75.00% | 50.00% | 51.17% | 75.39% | 68 |

Adaptive met all predeclared balance thresholds. Key produced 64 partial groups and stripe produced 128 on every profile. Counts describe how many key totals the coordinator merges. They do not establish lower memory cost. The adaptive rule takes one block to respond, and can briefly split the old key while leaving the new one concentrated. On changing input the worst block was slightly less balanced than fixed key routing.

## Time through verified publication

Each cell gives seconds for the first build followed by the corrected build. The 256 MiB fixtures sent 128 MiB per job. The larger fixture sent 1 GiB per job. Across the 24 comparisons the total transferred payload was 8.25 GiB. The same fixtures were reused across policies and sweeps.

| Profile | Key | Stripe | Adaptive |
| --- | ---: | ---: | ---: |
| Uniform | 2.216 / 2.163 | 2.148 / 2.264 | 2.175 / 2.184 |
| Stable dominant key | 2.278 / 2.268 | 2.281 / 2.484 | 2.226 / 2.268 |
| Key changes every 8 blocks | 2.322 / 2.267 | 2.695 / 2.236 | 2.672 / 2.157 |
| Larger fixture | 15.074 / 14.663 | 14.543 / 14.881 | 14.558 / 14.432 |

For the changing-key case adaptive went from slower than key to faster. The second sweep reversed order and changed the merge implementation. Each configuration ran once per sweep on a shared allocation. These observations cannot isolate a causal speedup. Timing includes process launch, fixture generation, TLS exchange, full reference reconstruction, local Delta publication and readback. It excludes VM setup, inventory and the subsequent Mac audit. Per-worker socket call times in the two audits include waiting for the peer. They are not estimates of wire bandwidth.

## Evidence and limitations

- The first build compared every worker partial against a regenerated reference, then used the reference to publish final totals. The second [merges the actual partials](../agentic_engine/shuffle_verify.py), independently checks the merged values, and publishes those values. The [negative controls](../tests/test_shuffle.py) include a faulty merger, matched but false transfer hashes, stale epochs, missing frame bytes and bad lengths.
- The Mac checked all 521 exported case files against their guest hashes. [The audit](../experiments/shuffle_audit.py) regenerated the input order and payload, reconstructed each destination stream, checked both directions and recomputed all reducer totals. It checked the lease, journal, report, table version and visible rows. [Build and repeat checks](../tests/test_shuffle_evidence.py) compare source identities and cross-sweep results. The [validation record](../artifacts/empirical/validation-22/evidence.json) covers the local suite and bounded models.
- The [inventory](../artifacts/empirical/sprint-2-guests-02/inventory.json) matched distinct VM identities and boots. NIC deltas covered the application payload. A [packet metadata sample](../artifacts/empirical/sprint-2-guests-02/tcp-sample.txt) corroborates the worker connection. Traffic counters include other activity. [All VMs were deleted](../artifacts/empirical/sprint-2-guests-02/teardown.log).
- This is a bounded deterministic policy with one-block memory. No model or agent swarm participated. The coordinator still independently scans all input and stores the sink on its own disk. The fixture carries 232 opaque bytes per record, so parsing work is light. Physical-host scaling, continuous arrivals, external data access and fault recovery during bulk transfer remain unmeasured.

## Research decision

Keep stripe as the balance baseline. Prior work on [Partial Key Grouping](https://arxiv.org/abs/1510.07623) and [balancing highly skewed streams](https://arxiv.org/abs/1510.05714) already examines key splitting and load-aware routing. These results do not establish invention novelty. A more discriminating next test would vary per-key processing cost independently of row frequency, charge the full merge and decision costs, and inject abrupt changes during a live exchange. Repeat on independent physical hosts before making throughput claims.

To audit the saved outputs without running VMs, use fresh output files with the locked validation environment.

```sh
for revision in 01 02
do
  D="artifacts/empirical/sprint-2-guests-$revision"
  .venv/bin/python -m experiments.shuffle_audit "$D" --output "/tmp/shuffle-$revision.json"
  cmp "$D/audit.json" "/tmp/shuffle-$revision.json"
done
```
