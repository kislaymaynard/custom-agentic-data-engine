# Technical invention evidence record

**Evidence review** — Apply the [stage-by-stage evidence standard](evidence-standard.md) to these statements. The [transfer and recovery audit](evidence-audit.md) independently reproduced the prior model counts, rejected the 252 ms local transfer budget and found no qualifying recovery pattern in the recorded ordered logs. Keep these findings attached to the working disclosure.

**January 1, 2027 update.** The [new working disclosure](handoff-research.md) examines replay requirements during an agent-directed plan change. The [focused search](handoff-prior-art.md) and [offline results](handoff-results.md) document substantial overlap and a negative result for range planning. The bounded timing result depends on timely exclusion of one plan and non-nested recovery needs. Neither has been established on the live engine. The specific technical mechanism and models were proposed with AI assistance. Human conception of these details is unconfirmed. Review the contribution and disclosure history with a qualified patent professional before external distribution.

Date: December 30, 2026. Status: exploratory technical record; no application or patentability conclusion. The target jurisdiction is not yet specified. The current search emphasizes US and European publications.

## Candidate and observed status

The larger candidate is coordinated execution, state persistence, and Delta publication under freshness, memory, recovery, and storage-work budgets. The implemented slice uses a deadline-aware ordering rule and execution-batch limits. It is not the full proposed constrained optimizer.

The repeated local evidence does not establish a meaningful general advantage over independently adaptive controls. Existing papers and selected patent documents overlap batching, checkpoint adaptation, progress-based publication, and latency/recovery optimization. The [prior-art matrix](prior-art-search.md) identifies concrete references and unmapped elements; an unmapped element is not a novelty finding.

The user subsequently proposed an agent-oriented rethink using MCP, memory and skills. The [new design](agentic-engine-design.md) explores cut/contract-scoped evidence reuse and safe activation while keeping the data plane deterministic. GenDB and Data Agents already overlap the broad agents/MCP/skills/memory combination. The [agentic reading notes](agentic-data-and-mcp-research.md) and [additional overlap record](agentic-prior-art-addendum.md) preserve that adverse evidence. No differentiating patent claim or proven agentic performance benefit has been established.

## Statements and evidence

| Statement | Current support |
| --- | --- |
| Our experimental code executes without Kafka/Spark/Flink runtimes | Source code and pinned dependency/runtime manifests |
| The tested output subset is readable by an independent Delta implementation | Full-field row equality checks on final and recovered snapshots |
| Tested local crash windows preserve expected input/output and aggregate state | Process-exit regression tests; no wider failure guarantee |
| The bounded abstract protocol survives explored faults | State counts and healthy-drain checks within stated bounds; not an implementation/consensus proof |
| The candidate scheduling rule is a new or non-obvious invention | Not established; close prior art and limited/no consistent empirical advantage |
| The full system meets memory or recovery bounds | Not established; retained WAL is resident and recovery scales with history |
| Petabytes can be processed within a claimed latency/cost budget | Not tested |
| Agent roles, MCP, memory and skills together establish novelty | Not established; directly overlapping prior art exists |
| The agentic architecture or memory reuse outperforms a correct deterministic controller | Not tested by the earlier engine-policy matrices; requires separate held-out evaluation |
| Local task contracts reject tested stale/incomplete/incorrect results | [Separate coordination probe](agentic-probe-results.md): 19 regression tests and nine explicit rejection cases; trusted local scope |
| Adding parallel worker processes gives a speedup in the coordination probe | Not supported: sequential is faster at the tested size, including startup and verification |
| Dependency reuse and protected-root activation work in a bounded local model | [Reuse results](reuse-results.md): 200 trials / 2,800 verified cuts, randomized retention audits and regression tests; no durable/distributed claim |
| Incremental root bookkeeping improves general total runtime over correct memoization | Not established: fewer counted liveness visits, small/no consistent total-time gains across the repeated matrix |
| A real MCP client can invoke bounded parallel jobs with persistent scoped evidence | [Bridge integration](agentic-fabric.md): tested local stdio, two observed worker processes, complete reference check and ordinary restart; no LLM/distributed/PB claim |
| Local receipt and verified-memory writes recover together at the tested boundaries | [Twelve actual process exits](control-recovery-results.md); interrupted requests refuse blind reruns; no power-loss or distributed guarantee |
| A narrow custom Delta source can feed cut-bound agent-tool jobs | [Source evidence](delta-source-results.md): fifteen independently checked snapshots, twelve append ranges and two real stdio jobs; established version/cursor techniques, no novelty or general CDF claim |
| The proposed full-snapshot activation contract handles explored proposal/retry orders | [Activation specification](source-activation-research.md): 9,081 checked abstract states and five negative controls; ideal atomicity/verifier assumptions, not runtime implementation evidence or novelty |
| The earlier empirical and bounded results withstand a local reanalysis | [Research audit](research-audit.md) reproduced the ten activation cases and added a 27,315-state configuration. It also identified [two open runtime failures](runtime-review.md) outside earlier passing checks. |
| Rechecking old files while reusing decoded content improves the measured source stage | [Three exploratory studies](research-audit.md) ran 280 local trials. The final 20 paired queues show roughly fourfold faster completion with unchanged historical bytes read. The prototype retains decoded history and still exceeds the experimental byte budget. No agent, PB-scale or patent claim follows. |
| Parallel file scans can improve local throughput on a larger workload | [Two 10 GB weather encodings](weather-10gb-results.md) passed all six scans with identical summaries. Four local readers were about 3.4× faster than the single-reader controls. Only summaries went to the durable engine. This result is specific to the tested layout and machine. |
| A surviving writer can recover a lost reader assignment in this paced local replay | [Two 100 GB runs](weather-100gb-results.md) retried one unaccepted 16 MB block each and matched every summary after reopening. The memory cut produced seconds of backlog. The runs use ten cycles of a 10 GB sample. They leave distributed failover, writer loss, long-run state bounds and novelty untested. |
| A patent application is ready or rights are available | Not assessed; no legal-status, priority-entitlement, eligibility, inventorship, or freedom-to-operate opinion |

## Contribution provenance

The user supplied the goal of a custom petabyte-scale streaming/Delta system, excluded existing processing frameworks, requested patent-oriented research and empirical evidence, and proposed the agentic/MCP/memory/skills direction. Detailed research hypotheses, prototypes, tests, and analyses in this repository were developed with AI assistance in this conversation. This record does not attribute conception of particular claimed subject matter to any individual or identify an inventor.

For a future disclosure, record each actual person's specific conception, its date, supporting contemporaneous notes, how it differs from cited work, and what AI suggestions were adopted, changed, or rejected. Leave unknown attribution unknown. The US guidance applies ordinary inventorship standards to AI-assisted work and limits inventor status to natural persons; a patent professional should evaluate actual contributions against proposed claims. [Current USPTO guidance](https://www.uspto.gov/subscription-center/2025/revised-inventorship-guidance-ai-assisted-inventions)

## Next technical decision

Do not promote the broad controller objective to an invention claim on this evidence. First choose a concrete mechanism addressing a demonstrated bottleneck, specify its safety and cost model, map every proposed differentiating element against the closest papers/claims, and freeze a fair experiment with equally tuned competing mechanisms. Include a multi-configuration controller baseline informed by Demeter and a readiness/publication baseline informed by Napa. A positive result would support a technical effect; patentability still requires jurisdiction-specific claim analysis.

Retain failed hypotheses, source hashes, raw measurements, amendments, and independent reproduction. The current results are useful rejection evidence that narrows the search. They are not a filing, independent timestamp attestation, or proof of research priority.

December 31 extension: the source-cut reuse experiment compares established memoization and tracing/reference-count maintenance under shared retention and admission rules. Its counted-work effect must not be attributed to LLM agents or promoted to a new invention. Additional primary-paper overlap is recorded in [the reuse literature note](reuse-prior-art.md).
