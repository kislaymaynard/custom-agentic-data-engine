# Agentic direction: additional overlap and search leads

Search/read date: December 30, 2026. This supplements the [eight-document streaming/lake patent review](prior-art-search.md), [agentic data/MCP note](agentic-data-and-mcp-research.md), and [memory/skills note](agentic-memory-and-skills-research.md). It is not a complete novelty, patentability or freedom-to-operate search. Generic discovery queries did not upload our source or unpublished design. No filing or public repository publication occurred.

## Coarse tasks and hierarchical execution are established ideas

**Dryad — Isard et al., EuroSys 2007.** Read primary full-text architecture/programming sections and §5 scheduling/fault policy/runtime refinement; no independent reproduction. Coarse sequential vertices, versioned attempts, immutable inputs, deterministic re-execution, locality and dynamic aggregation-tree refinement directly overlap much of the proposed execution substrate. Calling vertices “data agents” is not a technical distinction. It also assumes particular communication/failure semantics; it does not prove our streaming/Delta contracts. [Microsoft primary PDF](https://www.microsoft.com/en-us/research/wp-content/uploads/2007/03/eurosys07.pdf)

**Ray — Moritz et al., OSDI 2018.** Read primary computation model and §4 control store, scheduling and object recovery; no reproduction of its experiments. Dynamic tasks/actors, durable lineage, immutable object references and hierarchical scheduling already address distributed AI computation. The proposed separation of reasoning agents from a custom worker plane is not an invention of task parallelism or scalable control metadata. We are studying this prior art, not adopting Ray as our engine. [USENIX primary PDF](https://www.usenix.org/system/files/osdi18-moritz.pdf)

The closest new database-agent overlap is stronger than these analogies: GenDB explicitly discusses specialized agents, skills/MCP and persistent experience, while Data Agents includes orchestration, validation, memory and structured inter-agent communication. Their exact revisions and implemented-versus-proposed mechanisms are recorded in the linked agentic reading note.

## Additional patent leads: lower verification depth than the original matrix

The following leads were read through indexed Google Patents reproductions of claim text and selected description. Direct original USPTO PDF opens failed in the web reader. **Covers/originals, families and prosecution records were not independently checked in this pass**, so these are not promoted into the original eight-document verified set. Dates and printed-party information below are reported by that reproduction, not priority-entitlement or ownership findings. No legal-status conclusion is made.

### L01. US20250368219A1 — Dynamic agents with real-time alignment

Reported applicant Microsoft Technology Licensing LLC; publication December 4, 2025; reported provisional priority May 30, 2024. Read claim-text passages 1–19 and selected description concerning decomposition, skills and layered memory. Claim 1 addresses planning/execution agents supervised by another agent; dependent claims add layered memories/access, decomposition, asynchronous communication, registry discovery and workflow-based planning. This is adverse overlap for a general “planner agents + supervisor + shared memory + skills” story, not a mapping of a specific source-cut publication mechanism. [Indexed document reproduction](https://patents.google.com/patent/US20250368219A1/en)

### L02. US20250355847A1 — Memory management of AI agents

Reported applicant Microsoft Technology Licensing LLC; publication November 20, 2025; reported provisional priority May 15, 2024. Read reproduced claims 1–20 and selected description. Claim 1 concerns detecting memory-generation events, deciding retention and storing retained content; dependents address labels, weights and filtering; another independent claim concerns presenting memory types. The broader description includes agent skills and learned interactions. This cautions against treating generic retention, categorization or memory management as the contribution. It does not establish a lake-processing scope, infringement, or the absence of closer references. [Indexed document reproduction](https://patents.google.com/patent/US20250355847A1/en)

## Technical element map, not legal claim construction

| Proposed element | Already adverse or relevant evidence | Remaining work |
| --- | --- | --- |
| Specialized planning/validation/optimization agents | GenDB, Data Agents; L01 reproduced claims | Identify a concrete mechanism rather than role names |
| MCP plus reusable skills and experience | GenDB, Data Agents, official MCP extensions | Interoperability is infrastructure, not a novelty finding |
| Episodic/procedural/semantic memory and feedback | Memory/skills reading note; L01/L02 | Compare actual scope, invalidation and transfer mechanisms |
| Coarse parallel tasks, locality, hierarchical coordination | Dryad, Ray | Compare scheduling/metadata costs; no invention claim for parallelism |
| Immutable inputs, versioned attempts, lineage recovery | Dryad, Ray; original recovery/state literature | Bind any differentiator to a precise source/state/sink transition |
| Progress-gated, retry-safe output release | Original eight-document review and Delta protocol | Compare exact claim elements and publication semantics |
| Cut/contract-scoped evidence reuse during backfill and plan changes | Several ingredients above; incremental/provenance literature remains to search | No novelty finding: specify dependency/invalidation algorithm and test its technical effect |

An unmapped complete combination is not evidence that no reference teaches it or that combining known techniques is non-obvious. Useful engineering can be non-novel. Experimental improvement can support a technical effect but cannot replace element-level prior-art and jurisdiction-specific analysis.

## Query/provenance addendum

The following exact discovery queries were issued through public web search during this extension. Query-level timestamps and complete search-engine result sets were not archived. Links above and the related notes preserve selected evidence, not an exhaustive corpus.

```text
site.arxiv.org agentic distributed data processing memory skill verification streaming lakehouse GenDB
site.modelcontextprotocol.io specification 2025 2026 tasks tools resources security
site.usenix.org Ray distributed framework emerging AI applications OSDI 2018 task lineage
site.microsoft.com research Dryad distributed data parallel programs sequential building blocks 2007
site.arxiv.org data agent evidence memory snapshot skill contracts verification query optimizer
site.patents.google.com "agents" "data processing" "memory" "skills"
```

Direct opens followed for the discovered primary papers, the two indexed patent documents, and original USPTO PDF endpoints. The latter failed in the web reader; this limitation is retained. Some broad query results were irrelevant and were not used as technical evidence. Separate agent reading notes record their selected sources and evidence depth; this list does not purport to reconstruct every delegated search query.

Before a filing-oriented disclosure: verify the two originals, search relevant classifications/citations/families and non-US records, examine agentic query synthesis, workflow reuse, database provenance, incremental computation and safe state/plan migration, then compare a particular proposed mechanism against the closest claims and papers. Document actual human conception contributions separately from AI-assisted suggestions. Current search and local timestamps do not establish research priority or inventorship.
