# Focused public prior-art search: adaptive streaming and lake publication

Search and access date: **2026-12-30**. Research record, not a patentability, infringement, freedom-to-operate, validity, ownership, or legal-status opinion. No patent application was filed, no external post was made, and no repository files or proposed implementation were uploaded to a patent service. Searches used generic technical terms and already-public document identifiers.

## Scope and preliminary result

The local research question combines execution batching, state persistence, and lake publication against storage-work, freshness, memory, and recovery objectives. This search tests that direction against adverse evidence; it does not attempt to establish novelty.

There is substantial overlap with earlier work. In particular, checkpoint-defined adaptive batches, source-position snapshots, recovery-safe output release, recovery-constrained checkpoint optimization, and latency-aware lakehouse batching are already disclosed in the documents below. **Demeter also jointly optimizes multiple runtime parameters, including memory and checkpoint interval, under latency and recovery constraints.** Neither implementing these ideas without existing frameworks nor obtaining better benchmarks establishes a patentable invention. What remains unmapped here is a particular complete mechanism, not an established legal distinction.

## Method, provenance, and evidence depth

- Discovery used public web-index searches, Google Patents text/family links, and public papers. Selected patent covers and claim sets were checked against original USPTO or EPO PDFs. Official PDFs were retrieved directly when the web text reader could not open them.
- Eight selected documents represent eight visibly different technical family clusters in this limited review. Related publications are grouped, not counted as independent confirmations. Family completeness and priority entitlement were not determined.
- All English claims in the selected document versions were read. Relevant specification passages were read; this is not a representation that every specification paragraph, drawing, file wrapper, cited reference, or foreign-language claim was reviewed. Original US PDFs required OCR; readable Google text helped cross-check it. EPO PDFs contained extractable text.
- Dates below describe the documents and their reported earlier filings. They do not establish an effective prior-art date for every disclosure or claim, or any current enforceability. Application-publication claims and later patent-publication claims can differ. No prosecution history, maintenance record, opposition, disclaimer, or register status was assessed.
- The matrix is a preliminary **technical comparison**, not legal claim construction. USPTO guidance distinguishes examination interpretation from interpretation of issued claims in litigation. [MPEP §2111](https://www.uspto.gov/web/offices/pac/mpep/s2111.html)

The USPTO recommends documenting searches, reading claims/specifications/drawings, expanding through classifications and citations, and considering foreign and non-patent sources. This limited pass does not complete that workflow. Native Patent Public Search, Espacenet advanced/CPC, and WIPO full-text searches were **not** systematically executed. [USPTO search strategy](https://www.uspto.gov/patents/search/patent-search-strategy)

## Exact query log

All queries below were submitted on 2026-12-30 through public web search. Query-level times were not retained. Direct opens of discovered patent identifiers, official document URLs, guidance, and paper PDFs followed these searches; the complete technical proposal was not used as a search string.

| ID | Exact query | Main purpose/result |
| --- | --- | --- |
| Q01 | `EP3910476A1 adaptive checkpoint latency input rate claims` | D01 claim and family discovery |
| Q02 | `US11487588 autosizing stream applications claims` | D02 resource-control claims |
| Q03 | `site.uspto.gov AI assisted inventions inventorship guidance 2026 2025 patent human inventorship` | Current inventorship guidance |
| Q04 | `patent adaptive micro batch size checkpoint interval streaming latency recovery` | Broader batching/checkpoint mechanisms |
| Q05 | `patent data lake ingestion flush interval publication timestamp checkpoint` | Progress and lake materialization |
| Q06 | `patent adaptive checkpoint interval stream processing recovery latency` | D03–D05 and related leads |
| Q07 | `patent lakehouse transaction batching commit latency ingestion` | D06 lakehouse batching |
| Q08 | `"EP3910476" "data.epo.org"` | Official EPO original |
| Q09 | `"US12602400B2"` | Incorrect kind-code lead; no accessible exact document |
| Q10 | `site.uspto.gov patents basics patent claims novelty nonobviousness prior art search` | Official scope/search guidance |
| Q11 | `"Consistent data delivery in an eventually consistent system" patent` | Corrected D07 to **US12602400B1** |
| Q12 | `"adaptive" "checkpoint" "latency" "patent" data stream` | Checkpoint-control coverage |
| Q13 | `"patent" "batch size" "data lake" "latency"` | Lake batching and recent orchestration leads |
| Q14 | `adaptive checkpoint interval stream processing utilization model paper` | Utilization-model paper |
| Q15 | `adaptive batching checkpoint coordination interval streaming Drizzle paper` | Drizzle and joint-configuration papers |
| Q16 | `data warehouse freshness cost queryable timestamp Napa paper` | Napa publication/readiness mechanisms |

## Selected patent documents and dates

“Earlier date” means the earliest reported priority or related application identified here, not an independently established legal priority date. Applicant names are those printed on the reviewed publication, not current ownership findings.

| ID | Reviewed publication; printed applicant | Reported earlier date; application filing | Publication dates and visible family grouping |
| --- | --- | --- | --- |
| D01 | **EP3910476A1**, Oracle International Corporation | Indian priorities **2015-10-22**; nominal filing **2016-06-03**; divisional actually filed **2021-06-24**, EP21181427.2 | Reviewed A1 **2021-11-17**. Earlier application EP3365785; related WO2017069805A1 and US10255141B2, not separately analyzed. |
| D02 | **US11487588B2**, Microsoft Technology Licensing LLC | **2020-06-30**; US16/917737 filed same date | US20210406086A1 **2021-12-30**; reviewed B2 **2022-11-01**. Google groups WO2022005665A1/EP4172769A1; their claims not reviewed. |
| D03 | **US10360109B2**, IBM | Earlier US15/294367 **2016-10-14**; US15/598054 filed **2017-05-17** | US20180107565A1 **2018-04-19**; reviewed B2 **2019-07-23**. Cover identifies continuation of US9678837B1, not independent evidence. |
| D04 | **US10042713B2**, IBM | Earlier US14/962928 **2015-12-08**; US15/285009 filed **2016-10-04** | US20170161151A1 **2017-06-08**; reviewed B2 **2018-08-07**. Continuation of US9471438B1. |
| D05 | **US10965549B2**, Microsoft Technology Licensing LLC | Earlier US15/142873 **2016-04-29**; US16/418189 filed **2019-05-21** | US20190273667A1 **2019-09-05**; reviewed B2 **2021-03-30**. Continuation of US10348576B2. |
| D06 | **US12561341B2**, IBM | **2024-05-31**; US18/679600 filed same date | US20250371029A1 **2025-12-04**; reviewed B2 **2026-02-24**. Google groups WO2025248353A1; its claims not reviewed. |
| D07 | **US12602400B1**, Intuit Inc. | Indian priority IN202541008209 **2025-01-31**; US19/195619 filed **2025-04-30** | Reviewed B1 **2026-04-14**. No earlier US A1 identified in this pass; broader family coverage unknown. |
| D08 | **EP3614267B1**, Ab Initio Technology LLC | US62/278528 **2016-01-14**; filing **2017-01-13**, EP19195166.4 | EP3614267A2 **2020-02-26**; reviewed B1 **2022-03-09**. Parent EP3403182; related EP3614266B1/WO2017123849A1 are not separate evidence. |

### D01. Event batching, output sequencing, and log based state storage in continuous query processing

[EPO original A1](https://data.epo.org/publication-server/rest/v1.0/publication-dates/20211117/patents/EP3910476NWA1/document.pdf) · [Google text/family reproduction](https://patents.google.com/patent/EP3910476A1/en)

Evidence: claims 1–15; specification [0070]–[0088]. Independent claims 1/10 choose marker intervals using application type, latency requirement, and arrival frequency; marker-defined batches and stored output sequence numbers support replay without retransmitting earlier outputs. Claims 7–9 connect completion acknowledgements, snapshots, queues, and sequencing. The description includes running state-size estimates, asynchronous change logging, source offsets, and periodic full snapshots. This is close overlap with batching/checkpoint/progress coupling, not merely a similar abstract. A three-actuator lake-specific constrained controller was not mapped.

### D02. Auto-sizing for stream processing applications

[USPTO original B2](https://image-ppubs.uspto.gov/dirsearch-public/print/downloadPdf/11487588) · [Google text/family reproduction](https://patents.google.com/patent/US11487588B2/en)

Evidence: claims 1–17; selected resource-policy and Data Collector passages. Independent claims 1/11/17 apply priority-ordered resizing policies, skipping lower-priority policies after an applicable action. Claims 5/15 use checkpoint/source-position backlog for parallelism decisions; other claims address cooldowns and resources. This overlaps feedback control and progress-derived backlog, but choosing checkpoint frequency is not the same as observing checkpoint position. Batch/flush/lake timing optimization was not mapped.

### D03. Variable checkpointing in a streaming application with one or more consistent regions

[USPTO original B2](https://image-ppubs.uspto.gov/dirsearch-public/print/downloadPdf/10360109) · [Google document discovery](https://patents.google.com/patent/US10360109B2/en)

Evidence: claims 1–19 and specification associated with Figs. 4–7; original-PDF OCR used for claims when Google text access failed. Independent claims 1/8 advance checkpointing before predicted tuple spikes. Independent claim 15 delays it for backpressure; claim 18 bounds the delay. This directly overlaps workload-sensitive checkpoint scheduling. It does not establish a lake publication controller or the complete proposed objective.

### D04. Adaptive incremental checkpointing for data stream processing applications

[USPTO original B2](https://image-ppubs.uspto.gov/dirsearch-public/print/downloadPdf/10042713) · [Google text/family reproduction](https://patents.google.com/patent/US10042713B2/en)

Evidence: claims 1–22 and Figs. 7–8 adaptation/retention description. Independent claims 1/10/18 use full versus incremental checkpoints, change logging, measured costs, and adaptive numbers of incremental checkpoints. Claims 5–8 bound restoration cost/time using a full checkpoint and its dependent increments. This is strong overlap with checkpoint-work/recovery-budget optimization. Its “delta” is incremental operator state, **not Delta Lake**. Lake-file publication and execution-batch co-control were not mapped.

### D05. Modeling resiliency strategies for streaming queries

[USPTO original B2](https://image-ppubs.uspto.gov/dirsearch-public/print/downloadPdf/10965549) · [Google text/family reproduction](https://patents.google.com/patent/US10965549B2/en)

Evidence: claims 1–20; selected SLA/cost-model passages and “Optimizing CF,” equations 76–77. Independent claims 1/15/18 model resiliency costs under a service specification and include particular multi-node on-demand strategies; they should not be paraphrased as claiming every constrained optimizer. The specification optimizes checkpoint period against replay/transfer costs. Recovery-bandwidth and downtime constraints overlap the research direction, but are not p99 lake-visibility constraints. No joint Delta publication policy was mapped.

### D06. Real-time replication of database management system transactions into a data lakehouse

[USPTO original B2](https://image-ppubs.uspto.gov/dirsearch-public/print/downloadPdf/12561341) · [Google text/family reproduction](https://patents.google.com/patent/US12561341B2/en)

Evidence: claims 1–20; selected Apply/Open Format Builder description read in Google reproduction. Independent claims 1/9/17 connect DBMS recovery logs, replication-generated data files, and lakehouse tables; claims 3/11 address independent parallel transaction batches. The specification discusses transaction dependencies, larger batches subject to end-to-end latency, and extracting metadata during file creation to avoid rereads. Those optimization details are **description evidence**, not express independent-claim limitations. This closely overlaps latency-aware lakehouse file formation, but not a mapped checkpoint/recovery-budget joint controller.

### D07. Consistent data delivery in an eventually consistent system

[USPTO original B1](https://image-ppubs.uspto.gov/dirsearch-public/print/downloadPdf/12602400) · [Google text reproduction](https://patents.google.com/patent/US12602400B1/en)

Evidence: claims 1–20; selected timestamp/offset reconciliation and Fig. 9 materializer description. Independent claims 1/10/17 compare a requested timestamp, CDC commit/adaptor position, and file-writer position before materialization and an up-to-date notification. Claim 8 forms file batches within materializer capacity. This overlaps source-progress-gated lake delivery and bounded ingestion batches. It is not, by itself, a proof of a cross-operator recoverable cut or an adaptive checkpoint policy. The correct reviewed publication kind is **B1**, not B2.

### D08. Recoverable stream processing

[EPO original B1](https://data.epo.org/publication-server/rest/v1.0/publication-dates/20220309/patents/EP3614267NWB1/document.pdf) · [Google text/family reproduction](https://patents.google.com/patent/EP3614267B1/en)

Evidence: English claims 1–15 and specification [0058]–[0067]. Independent claims 1/14/15 divide streams into contiguous subsets, quiesce processing between subsets, and resume later processing before earlier state persistence finishes. Claims 5/6/9 address durable snapshots/journals and stream/subset state; claim 10 gates output release on associated state durability. The description links checkpoint counters to state, input positions, and escrowed output, and allows overlapping checkpoints. This closely overlaps recoverable progress plus asynchronous persistence/output release. Delta transactions and the complete joint objective were not mapped.

## Preliminary technical element matrix

These are technical elements to investigate, **not drafted patent claims**. `C` identifies reviewed published claims; `S` identifies specification-only evidence; `P` identifies paper sections. “Not mapped” means this review has not located that element at the stated depth. It does not mean absence, novelty, or non-infringement. Evidence combined across rows is not a single-reference anticipation finding, and this table does not perform an obviousness analysis.

| Element | Closest mapped evidence | Still unmapped or materially different |
| --- | --- | --- |
| E1: adapt execution batching using workload/latency | D01 C1/10 marker interval; Enjima P18 §§3–5; Drizzle P25 §3.4 | Worker-level byte batching within a complete durable lake controller |
| E2: adapt state persistence/checkpoint cadence or granularity | D03 C1/8/15/18; D04 C1/5–8; D05 S “Optimizing CF” | Coupling to the same explicit lake I/O objective |
| E3: constrain recovery cost/time while reducing overhead | D04 C5–8; D05 C4/9 and S; Demeter §2 | Measured end-to-end recovery including lake reconciliation under the proposed cost accounting |
| E4: connect input progress, durable state, and safe output/publication | D01 C7–9 and S; D08 C6/10 and [0062]–[0064]; D07 C1; Napa P24 §§2–3/5–7 | The exact cross-shard, replay-equivalent Delta publication protocol; D07 offsets alone do not establish it |
| E5: reduce lake-file/metadata I/O under freshness requirements | D06 S Apply/OFB; Napa P24 §§5–7; Delta P19 §3 | An explicit measured cost model spanning execution, state, and table maintenance |
| E6: memory/capacity-aware operation | D02 C6/resource policies; D07 C8 materializer capacity; Demeter §2; Enjima P18 §§3–5 | A unified byte-accounting invariant including dirty state, pending output, recovery, and in-flight work |
| E7: joint multi-parameter runtime optimization with latency/recovery constraints | **Demeter §§2.1–2.4** | Its knobs/objectives differ; the full batching/checkpoint/Delta trio with p99 lake visibility and physical-I/O accounting was not mapped here |

## Paper cross-checks

P17/P18/P19/P24/P25 refer to the existing [25-paper review](custom-engine-literature-review.md). Those previously reviewed papers are not counted as new discoveries. Publication dates here identify sources, not legal effective dates. No performance figures are used to imply PB-scale validation.

| Source and metadata | Evidence depth and overlap/caveat |
| --- | --- |
| **Napa**, Agiwal et al., PVLDB 14(12):2986–2998, 2021; DOI 10.14778/3476311.3476377. [Proceedings PDF](https://vldb.org/pvldb/vol14/p2986-sankaranarayanan.pdf) | Prior close read: §§2–3, 5–7, 9. Queryable Timestamp separates durable ingestion from query readiness, including background-work readiness and adaptable ingestion deltas. Strong publication/freshness prior art; discussed p99 query response time is not arrival-to-lake visibility. |
| **Drizzle**, Venkataraman et al., SOSP 2017; DOI 10.1145/3132747.3132750. [Author PDF](https://cs.nyu.edu/~apanda/assets/papers/sosp17.pdf) | Prior close read: §§3.1–3.4, 5.1/5.5. Adaptive scheduling groups amortize coordination, while checkpoint grouping affects recovery/replay. Further decoupling is discussed. Adaptive batches or differently paced coordination are not a new contribution on their own. |
| **Disaggregated State Management in Apache Flink 2.0**, Mei et al., PVLDB 18(12):4846–4859, 2025; DOI 10.14778/3750601.3750609. [Proceedings PDF](https://www.vldb.org/pvldb/vol18/p4846-mei.pdf) | Prior close read: §§3–6. Shared durable-file references, asynchronous state access, and checkpoint ordering already address persistence overhead. Remote state and local caching bring scheduling and reclamation obligations, not free I/O savings. |
| **Enjima**, Fernando et al., PACMMOD 3(6), Article 325, December 2025; DOI 10.1145/3769790. [Author PDF](https://cs.uwaterloo.ca/~kdaudjee/Daudjee-Enjima.pdf) | Prior close read: §§3–5/conclusion. Variable batching and backlog/cost/latency-aware scheduling supply an execution-policy baseline. Single-machine results and checkpoint-disabled comparison settings do not establish a distributed durable controller. |
| **Delta Lake**, Armbrust et al., PVLDB 13(12):3411–3424, 2020; DOI 10.14778/3415478.3415560. [Proceedings PDF](https://www.vldb.org/pvldb/vol13/p3411-armbrust.pdf) | Carried forward from P19, not newly reread in this patent pass: immutable data plus versioned metadata/checkpoints are established mechanisms. A current protocol/conformance review remains necessary; writing a new implementation of the format is not evidence of inventive distinction. |
| **Demeter: Resource-Efficient Distributed Stream Processing under Dynamic Loads with Multi-Configuration Optimization**, Geldenhuys, Scheinert, Kao, Thamsen; ICPE 2024, 12 pages; DOI 10.1145/3629526.3645048. [Author preprint, posted 2024-03-04](https://arxiv.org/pdf/2403.02129) | New targeted reading: §§2.1–2.4, §3.1, §3.6/§4. Forecasting, profiling, and Bayesian optimization jointly choose workers, CPU, memory, slots, and checkpoint interval under average-latency/recovery constraints. Recovery includes catch-up. Its five-node Flink/Kafka evaluation does not cover Delta publication or a hard p99 lake SLA. **Generic multi-knob latency/RTO control is already close prior art.** |
| **A Utilization Model for Optimization of Checkpoint Intervals in Distributed Stream Processing Systems**, Jayasekara, Harwood, Karunasekera; preprint 2019-11-27; FGCS 110:68–79, 2020; DOI 10.1016/j.future.2020.04.019. [Author preprint](https://arxiv.org/pdf/1911.11915) | Targeted reading: model/introduction, §4.4, §5, concluding adaptation discussion. Optimizes useful-work utilization using failure/checkpoint costs. Small five-node word-count tests inject failures; dynamic measurement-driven interval updating is proposed as future work. It does not supply a lake-visibility/p99 controller. |

## Honest gaps and implications for experiments

1. **No positive novelty conclusion.** The exact full controller was not mapped in these readings, but that is not evidence that it is absent from all prior art, non-obvious, eligible, or patentable. A custom runtime, language choice, common-cut terminology, three knobs, or better numbers alone is insufficient to establish that conclusion. Patentability has multiple requirements, including novelty and non-obviousness, and eligibility is a separate analysis. [USPTO application overview](https://www.uspto.gov/patents/basics/apply), [MPEP §2106](https://www.uspto.gov/web/offices/pac/mpep/s2106.html)
2. **Do not compare only with weak independent controls.** Include a multi-configuration, latency/recovery-constrained baseline inspired by Demeter, a Napa-like readiness/publication policy, and strong adaptive batching/checkpoint baselines. Use the same custom substrate; citing an approach does not require adopting its runtime. Record any deliberate simplification and tune baselines with comparable effort.
3. **State the proposed mechanism concretely before assessing difference.** Required unknowns include the controller's observations, action space, cost estimator, feasibility test, stability/hysteresis, response to infeasible load, and recovery of decisions. An objective statement or high-level research plan does not resolve these implementation details.
4. **Keep correctness independent from controller success.** Identify which source cuts are recoverable, account for cross-shard/in-flight dependencies and nondeterminism, and resolve an ambiguous Delta commit. Varying publication/checkpoint cadence must not weaken the declared failure model. Earlier systems already connect progress, persistence, and output release; the exact protocol needs its own proof/testing.
5. **Count real costs and counterexamples.** Physical I/O must include ingress replication, state logging/checkpoints, metadata, compaction, cleanup, reads, retries, and unfinished debt. Test storage tails, burstiness, skew, cold state, and failures at equal admitted work/budgets. Savings from delayed work, dropped load, or looser recovery are not the intended result. Empirical success would support an engineering claim, not settle a legal novelty question.

## Human contribution and disclosure hygiene

Current USPTO guidance rescinds the February 2024 AI-inventorship guidance and applies ordinary inventorship standards; only natural persons can be inventors. Conception, not merely setting a general goal, is central. This record does **not** identify who conceived any future claimed invention, and an AI-generated research plan must not be attributed to a person without factual support. [USPTO revised guidance announcement](https://www.uspto.gov/subscription-center/2025/revised-inventorship-guidance-ai-assisted-inventions), [official Federal Register text, 2025-11-28, 90 FR 54636–54637](https://www.govinfo.gov/content/pkg/FR-2025-11-28/html/2025-21457.htm)

Maintain a private, dated contribution log as a practical evidence aid, not a substitute for the legal inventorship inquiry:

| Field | What to record |
| --- | --- |
| Person and date | Actual contributor; unknown rather than guessed attribution |
| Specific conception | Concrete mechanism/relationship conceived, and when it became sufficiently definite |
| Provenance | Prior papers/patents, AI suggestions, discussions, and pre-existing code influencing it |
| Human development | What a person independently selected, changed, completed, or rejected; preserve before/after artifacts |
| Evidence | Contemporaneous design notes, alternatives, experiment design, failures, and results |
| Boundaries | Separate engineering effort/testing from conception; have counsel assess contributions against actual proposed claims |

Do not publish the unfiled proposal, submit it to public patent forums, or upload private implementation details merely to improve searching. Decide disclosure/filing strategy with a qualified patent professional before release. This search did not perform those actions.

## Remaining search limitations and follow-ups

- Complete earlier/later family and citation trees, priority-support analysis, prosecution history, and jurisdiction-specific legal review remain open. The family references above are navigation aids, not findings about shared claim scope.
- Conduct classification and citation searches next. Cover-page leads include G06F11/14-related recovery subclasses, G06F9/50 resource scheduling, G06F16/27 replication, and G06F16/23 update processing. These were observed, **not exhaustively searched**.
- Q13 also surfaced a recent public lead titled *Method and system for adaptive orchestration of stream-based data processing workloads*, **US20260405636A1**, reportedly published 2026-12-17, through a third-party index. Its original publication, priority, family, and claims were not verified; direct Google text access failed. It is **not** part of the eight-document evidence set and should be checked rather than treated as irrelevant or confirmed overlap.
- Additional paper leads such as Chiron and newer checkpoint-adaptation work were not deeply reviewed in this pass. Demeter's related-work references deserve citation chasing before narrowing the contribution.
- Public searches cannot eliminate unknown unpublished applications or indexing delays. No conclusion about the absence of intervening rights or future claims follows from this document.

