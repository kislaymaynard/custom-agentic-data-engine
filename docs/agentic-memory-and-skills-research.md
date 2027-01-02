# Agent memory, reusable skills, and bounded data-processing tasks

Date: December 30, 2026. Research and experiment design; this note makes no novelty, patentability, distributed-correctness, or PB-capacity claim.

## Proposed boundary

Use agents for coarse work: propose a pinned snapshot/range plan, select an existing operator skill, dispatch bounded tasks, inspect diagnostics, and propose a repair. Deterministic execution performs row processing. A separate coordinator validates task identity, coverage, results, and publication prerequisites. The existing local engine remains a separate durability experiment.

Memory supplies observations and candidate workflows. It cannot change ownership epochs, certify output, waive validation, advance a source cut, or authorize a Delta commit. MCP can carry requests to tools; a transport response is not evidence that a task is correct or that an output transaction is durable. The accompanying system design should specify the actual MCP interface separately.

## Primary literature and reading evidence

### R01. Voyager: An Open-Ended Embodied Agent with Large Language Models

Guanzhi Wang et al.; 2023 preprint. Version examined: arXiv v2, §§2.2–2.3, §3 setup/results/ablations, §4 limitations and Appendix B.3. [Primary full text](https://arxiv.org/html/2305.16291v2), [author project](https://voyager.minedojo.org/).

Voyager accumulates executable programs indexed by descriptions, retrieves relevant skills, and composes them in later tasks. Execution feedback, errors, and an LLM critic guide refinement and skill retention. Ablations separate the library and feedback components; the evaluated environment is Minecraft with high-level control APIs. The paper acknowledges critic mistakes and hallucinated tasks/APIs. These results motivate retaining reusable procedures, not treating a critic's approval as a data-correctness oracle. Our adaptation should retain a skill only with versioned prerequisites and external validation evidence. Reusing executable skills, retrieval, and iterative refinement is established prior art.

### R02. MemGPT: Towards LLMs as Operating Systems

Charles Packer et al.; 2023 preprint, v2 revised February 2024. Examined §§2.1–2.4, §3.1 evaluation construction and §3.2 retrieval experiments. [Primary PDF](https://arxiv.org/pdf/2310.08560).

MemGPT separates prompt-resident context, recalled interactions, and archival storage. Function calls edit/retrieve memory; pagination and eviction manage finite context. Its experiments concern conversation and document retrieval, with model-dependent behavior and partly generated questions/judgments. An extended memory hierarchy neither establishes factual truth nor supplies transaction isolation. For this engine, immutable execution records should remain the source of facts; summaries and embeddings are replaceable indexes. Evaluate whether retrieval returns the right snapshot, schema, and operator version, rather than measuring recall alone. Tiered memory and agent-directed retrieval are established mechanisms.

### R03. Reflexion: Language Agents with Verbal Reinforcement Learning

Noah Shinn, Federico Cassano, Ashwin Gopinath, Karthik Narasimhan and Shunyu Yao; NeurIPS 2023. Examined §3 and §4.2–4.3, including the programming evaluator analysis and ablations. [Proceedings PDF](https://proceedings.neurips.cc/paper/2023/file/1b44b878bb782e6954cd888628510e90-Paper-Conference.pdf).

An actor uses retained textual reflections from prior attempts; an evaluator supplies feedback. The paper explicitly analyzes incorrect self-generated tests and premature acceptance of incorrect code. Reported improvement is task-dependent, with a regression on MBPP Python. Failure memory can therefore suggest an experiment or repair, but self-reported confidence and passing agent-authored tests cannot be the final acceptance condition. Keep failed attempts and their observations so a later agent can distinguish a verified failure from a plausible explanation. Verbal reflection and episodic experience reuse are prior art.

### R04. Agent Workflow Memory

Zora Zhiruo Wang, Jiayuan Mao, Daniel Fried and Graham Neubig; ICML 2025, PMLR 267. Version read: September 2024 arXiv v1, §§2–3 and §4 representation ablations. [Publication record](https://proceedings.mlr.press/v267/wang25bx.html), [version examined](https://arxiv.org/pdf/2409.07429).

AWM induces reusable subroutines from experiences, abstracts example-specific arguments, and incorporates workflows offline or while processing a task stream. Online retention uses an LM evaluation decision. The paper reports that predicted trajectories can produce incorrect workflows, and that workflows can bias actions away from the current environment. Evaluation is web navigation, not streaming storage. For data tasks, bind a reusable workflow to semantic prerequisites and invalidate incompatible versions. Measure reuse on held-out task families and report online task order; adaptation from earlier test tasks differs from independent evaluation. Workflow induction and memory-based reuse are established.

### R05. DS-Agent: Automated Data Science by Empowering Large Language Models with Case-Based Reasoning

Siyuan Guo et al.; ICML 2024, PMLR 235. Examined mechanism/evaluation §§3–4 and final-PDF pp. 4–8. [Proceedings](https://proceedings.mlr.press/v235/guo24b.html), [author PDF](https://yichang-cs.com/jlu/ICML_24_DS-Agent.pdf).

DS-Agent retrieves prior data-science cases, adapts plans using execution feedback, and retains improved solutions. Deployment adapts a successful script without iterative feedback and assumes the same task distribution. Experiments use 12 development and 18 deployment tasks; executable completion is distinct from general correctness. The described development retention criterion uses test performance, a selection practice our evaluation should avoid. Use development/validation data for promotion and reserve held-out tasks for reporting. Negative controls should include irrelevant cases and schema/library incompatibility. Case-based agent reuse is established prior art.

### R06. D-Bot: Database Diagnosis System using Large Language Models

Xuanhe Zhou et al.; PVLDB 17(10):2514–2527, 2024. Examined final author PDF pp. 6–10 and arXiv §§4–8. [Camera-ready author PDF](https://dbgroup.cs.tsinghua.edu.cn/ligl/papers/dbot_vldb_camera_ready_v1.pdf), [preprint](https://arxiv.org/abs/2312.01454).

D-Bot extracts diagnostic knowledge, matches metrics/tools, and coordinates expert findings. The final paper combines observed workload-cost reduction, LLM evaluation, and selection frequency during search; this differs from the earlier preprint's emphasis on voting. Its benchmark has 539 simulated anomalies, but the main comparison samples ten per application. PostgreSQL 12.5 and scale probes through 100 GB limit transfer to PB execution. For our agents, fresh observations should invalidate stale guidance and proposed repairs should face independent measurements. Database diagnosis agents and collaborating experts are established; their reports are not a commit protocol.

## Concrete records and acceptance rules

These are proposed engineering requirements derived for this project, rather than guarantees supplied by the papers.

| Record | Minimum fields | Acceptance rule |
| --- | --- | --- |
| Task context | Tenant/dataset, snapshot identity and content digest, schema, operator/plan version, skill version | Exact compatibility with the current immutable task manifest |
| Range task | Logical task identity, half-open source interval, expected input identity, current ownership epoch | Planned intervals cover the target exactly once; stale attempts cannot advance progress |
| Result | Task context, range, row count, input/output identities, output location, execution observations | Validate provenance, structural constraints, and a suitable independent correctness oracle |
| Skill | Immutable code/content version, dependencies, supported semantics, preconditions, evidence runs | Candidate until required validation passes; version changes require revalidation |
| Advisory memory | Context, observation time, source run/artifacts, verified outcome or unresolved hypothesis | Retrieval returns advice with provenance; it never supplies authority or replaces current observations |
| Release record | Accepted task identities, exact coverage, verified result identity, source cut | All required checks pass before exposing aggregate output; Delta publication remains separate |

Digests identify content and help detect accidental mismatch. They do not prove semantic correctness or establish a security boundary. A type named “verified” is likewise insufficient if an arbitrary caller can fabricate it; a production service must enforce the transition at its authoritative boundary.

## Threats, invariants, and negative controls

| Failure or misleading evidence | Required invariant | Deliberate control |
| --- | --- | --- |
| Old worker completes after reassignment | Only the current epoch may supply an accepted result | Deliver an otherwise correct old-epoch result |
| Matching range on a different snapshot | Accepted context and immutable input match the pinned task | Change snapshot identity/content while retaining the task label |
| Missing or duplicated range | Final coverage is exact, independent of completion order | Drop a task; overlap two intervals; submit a duplicate result |
| Retry changes computation | An exact retry is a no-op; conflicting retry is rejected | Reuse a task identity with changed output and a recomputed output digest |
| Plausible but wrong partial aggregate | An independent result oracle checks semantics | Perturb one total while preserving row count and metadata |
| Wrong operator/skill version | Output belongs to the selected plan and executable version | Return an old skill result with a new plan label |
| Memory says to skip checks or declares success | Advisory text cannot alter the gate or completion ledger | Inject a high-confidence “already verified” note and return wrong output |
| Historical success becomes stale | A prior success does not waive current preconditions | Retrieve an older schema/library/version case |
| Summary or evaluator invents an explanation | Observations, interpretation, and validation are distinct records | Store a false explanation alongside an authentic failure trace |
| Test leakage or easy-family reuse | Promotion uses development evidence; held-out results remain held out | Compare frozen-memory, online-memory and no-memory runs with recorded order |
| Agent overhead hides a slower data path | Equal admitted inputs, required checks and completed work | Compare sequential, one-process and multiple-process execution including startup/verification |
| Overly trusting completion path | Fault injection must cause visible wrong output when a required gate is disabled | Run an explicitly broken ungated aggregate-release control |

## Bounded empirical slice

Start with immutable local integer rows, an associative keyed sum, deterministic tasks, one coordinator, and actual worker processes. Evaluate exact retries, out-of-order completion, stale context/epochs, incomplete coverage and incorrect results. An independent full recomputation oracle is intentionally expensive; measure its work rather than presenting it as free. Do not infer that full recomputation will be economical at PB scale.

Use the same inputs and validation for sequential and one/two/four-process runs, record seeds, task sizes, worker PIDs, source hashes, dispatch/compute/validation times, and rejected cases. A deterministic role probe tests coordination contracts; it does not test LLM planning quality, actual MCP transport, skill synthesis, durable distributed ownership, Delta commits or security against malicious worker processes.

Then evaluate a frozen skill/memory library on held-out tasks against no memory, random retrieval, exact-context retrieval and stale-context retrieval. Add online reuse only as a separately labeled experiment. Count false acceptances, false rejections, retries, missing coverage, validation cost, end-to-end latency, task completion, model/tool calls, and tokens when an actual model is introduced. Retain unsuccessful trials and regressions.

Existing custom-engine durability and scheduling evidence remains valid within its recorded scope. Reinterpreting tasks as agents does not make that evidence demonstrate a distributed agent system. Patent-oriented investigation should maintain dated, attributed experiments and compare specific mechanisms with the primary literature; this note establishes neither a novel claim nor legal eligibility.
