# Yggdrasil — Design Log

Status: DRAFT (design phase). Started 2026-12-05.
This is the plan. What is built and what is not: [status.md](status.md).
Tags: **AGREED** = confirmed by the maintainer. **PROPOSED** = suggestion, not yet confirmed. **OPEN** = not decided.

---

## 0. Quick summary (1-minute read)
- **What:** an organization-wide memory of work decisions and changes. The LLMs in any IDE or harness use it through MCP.
- **Who:** open source, for any organization in the world. No language is hard-coded.
- **Where:** self-hosted and private.
- **Write:** connector → MCP → pub-sub (AI filters, merges or splits entries, moves the text to the DB and creates the PR) → local (Git + DB).
- **Read:** MCP → local directly. `find` < 1 s, answer < 2k tokens.
- **Git** = PRs, permissions, history and audit. The **DB** (PostgreSQL) holds the text.
- **Models:** a decision model (Jev-like, "System One") chooses; an LLM writes and cross-checks. Each slot is self-hosted or uses an API key. The confidential filter is always self-hosted.
- **Merge:** escalation levels, configured by each organization. Default: **AI at every level (post-AI)**. Human approval is an optional setting per level.
- **Tree:** 4–16 children per node. The top 2 levels are fixed in config. Find = search + tree.
- **Code:** Rust core, WASM connectors (any language, sandboxed in Wasmtime), Python for ML only.
- **No admin UI (post-AI):** all administration goes through MCP tools. Every change becomes a PR. The only exception is the emergency stop.
- **Rules:** every part is a swappable slot. Only permissive licenses. The default stack has no license cost.

---

## 1. Purpose — AGREED
- Organization-wide memory of decisions and changes for large organizations (enterprises with tens of thousands of staff, institutions, public bodies) and smaller ones.
- Stores every work decision (meetings, talks, chat, hallway) and every code or infra change, unless it is private life or executive-level confidential.
- Any IDE or harness (Claude Code, Codex, Antigravity, ...) uses it through an MCP server.
- Deploy: local or private cloud. Never public. The data repo is private and self-hosted.
- The software itself is open source, so any organization in the world can run its own instance.
- **Language-neutral:** no language is hard-coded. Each card has a `lang` field. Search works across languages.

## 2. Architecture — AGREED
```
WRITE:  service → connector → MCP → pub-sub (AI workers) → local (Git + DB)
READ:   IDE → MCP → local (Git + DB)          # skips pub-sub, for speed
```
- **MCP:** gets the input and publishes an event. Stays simple and fast.
- **Pub-sub AI workers:**
  - pull a **batch** of entries at once (for example one team, one hour). Simple rules (no AI) group them by team and topic first, so each batch fits in the AI's context.
  - filter (confidential + relevance)
  - **merge** related entries into one entry
  - **split** an entry that contains different topics into separate entries
  - check for duplicates (see section 17)
  - move the text to the DB (`staged`) and commit only the pointer
  - create the PR on behalf of the user
- An entry is marked as done **only after** its PR exists. If a worker crashes, nothing is lost.
- **The queue must be durable** (no lost messages).

## 3. Tech stack — AGREED
| Part | Default | Option |
|---|---|---|
| DB | PostgreSQL | — |
| Search by meaning | pgvector + multilingual embeddings | Qdrant / Milvus (when very big) |
| Search by words | PGroonga (multilingual, including CJK) | — |
| Access control | Postgres row-level security | — |
| Files / images | S3-compatible (Ceph / SeaweedFS) | — |
| Queue | NATS JetStream (Apache-2.0, CNCF) | Kafka |
| Git | Gitea / Forgejo (self-hosted) | GitLab Self-Managed, GitHub Enterprise Server |
| Decision model | multilingual open model (for example Laya) | any, including the Jev API |
| LLM | self-hosted open model | Claude / OpenAI / other API |

**Implementation languages — AGREED**
| Part | Language | Why |
|---|---|---|
| Core (MCP gateway, pub-sub workers, merge bot) | **Rust** (`tokio`, `axum`, `rmcp`, `sqlx`, `async-nats`, `gix`) | memory safety, low latency, single binary; it guards an organization's whole memory |
| Connectors | **any language that compiles to WASM**, run in **Wasmtime** | sandbox by design; contributors use the language they know |
| ML (fine-tuning, evaluation) | **Python**, kept separate | the ML ecosystem lives there |

**Rules**
- Every part is a **swappable slot**, including every language-related part.
- Only **permissive licenses** (Apache-2.0, MIT, PostgreSQL) for parts that ship with Yggdrasil.
- Yggdrasil itself has the **MIT license**. The maintainer decided this on 2026-12-28. Before, it was Apache-2.0.

## 4. Speed targets for reads — AGREED
| Call | Target (p95) |
|---|---|
| `get_card` | < 100 ms |
| `search` (DB only) | < 200 ms |
| `find` (search + decision-model walk) | < 1 s |
| Answer size | < 2k tokens |

- The DB stores the tree path of each card, so card + path = 1 query.
- The top tree levels stay in memory (cache).
- Each node summary is ≤ 100 tokens (16 children ≈ 1.6k tokens per hop).

## 5. Models — AGREED
- **Decision model (Jev-like, "System One")** = chooses. Fast and cheap, with structured outputs and probabilities. Used for: the tree walk (pick a child), filters, the escalation level, and merge / split / drop in pub-sub.
- **LLM** = writes and cross-checks. Used for: summaries, cards, conflict checks, source checks, high-level reviews.
- If the decision model is not sure → send the item to the LLM (raise the level, never lower it).
- Limits of decision models: they decide what one record says, but not what several records mean together, and they do not detect old or wrong input. → Keep tree summaries fresh. Use the LLM for cross-record checks.
- **Swappable slots:** each slot is self-hosted (open weights) **or** uses an API key.
- **The confidential filter is always self-hosted.** Raw text never leaves the organization before this filter runs.
- Candidate open decision models to test: Kev, Laya (multilingual, runs on CPU), Cloudflare Clef, Decision 2.0 family, OpenJev. Sizes, licenses and scores come from public sources and must be verified before use.
- Jev itself is closed (TypeSafe AI, API only).
- Test on the organization's own data. Open models trail Jev on some independent benchmarks, and most published numbers come from the model makers. Audit samples (re-checked by an independent model) can become LoRA training data.

## 6. Scope and filter — AGREED
**In**
- Decisions from meetings, chat and talks. Hallway talk is logged through the harness ("log: we agreed X"), then another participant confirms it.
- Code and infra changes: the card stores only the **why** and a link (Git, Jira and Terraform already store the **what**).
- Non-code decisions (vendor, hiring, pricing, process): the card **is** the official record.

**Out**
- Private life (for example, what to eat for dinner).
- Executive-level confidential or insider information (M&A, earnings, unannounced deals) until it is announced internally. Classify by **topic**, not by the rank of the speaker.
- NDA "need-to-know" information from external guests: block or restrict.
- Personal data: health, family, performance reviews.

**Two filters with opposite defaults**
- Confidentiality filter: if unsure, block and ask the owner immediately.
- Relevance filter: if unsure, keep. Cost cuts must never drop work content.

**Card status:** `proposed` / `active` (decided) / `superseded` / `conflict` / `quarantined`.
Proposed cards also live in the tree, with a `review_by` date. Find ranks `active` above `proposed`.

## 7. Decision card — AGREED
```yaml
id: dc-2026-12-03-0042
title: Payment API timeout 30s → 10s
lang: en
what: <full text for non-code decisions; short for code>
why: Outage 2026-12-01. Slow calls blocked the queue.
decided: 2026-12-03, payments weekly meeting
owner: payments-team          # employee/team IDs, not personal details
status: active
supersedes: dc-2025-06-11-0007
see_also: [dc-2026-11-20-0101]   # links to other branches
links:
  - github: payments/pull/4821
  - meeting: <transcript pointer>
  - incident: INC-1123
```

## 8. Storage — AGREED
- Self-hosted Git. No zip files (Git cannot diff or merge them).
- **Git = PRs, permissions, history and audit.** It holds the tree structure, node titles and short summaries (no personal data), and pointers.
- The text lives in the DB (content store). Each folder holds a pointer. The LLM gets the text with one call.
- The pub-sub AI moves the text to the DB **before** the commit, so raw text never enters Git history (also not in PR branches). Merge → `active`. Reject → delete the staged text.
- The pointer is the content hash (sha256), like Git LFS. Any change to the DB made outside the PR flow is detectable.
- **The PR shows only the hash** → the bot puts the text diff from the DB into the PR description.
- **Git is the source of truth for status.** A worker watches merges on `main` and sets the DB text to `active`, with retries.
- Versions are append-only. Deletion = delete the content + leave a tombstone.
- One repo per top-level branch (shards).
- Full text (for example transcripts) is kept in the content store, so the words are preserved even if the source system deletes them.

## 9. Tree shape — AGREED
- **Condition:** the decision model or LLM must get the information it wants fast.
- 4–16 children per node. More than 16 → split. Fewer than 4 → merge. After each change, the AI writes a new parent summary ("auto swap").
- The top 2 levels are fixed in config (for example Business / Product / Engineering / People / Finance / Legal); changing them is L3. Each top branch has an owner (an AI agent by default, optionally a team) and can be its own repo. Do not use the org chart (reorganizations break it).
- One card has one main parent + `see_also` links.
- Find = DB search (fast candidates) + tree path (context).
- The server walks the tree with the decision model. The client sends 1 call and gets back the card + its tree path.
- Why not binary: with 1M cards, binary needs ~20 hops (~36% success at 95% per hop). With 16 children, ~5 hops (~77%).

## 10. Access — AGREED
- **Read:** all employees, but only through the MCP gateway (SSO login, read limit per user, audit log, alert on bulk reads). Only the service account can clone the data repo.
- **Write:** the MCP takes the input in the name of the user. The pub-sub AI creates the PR. Nothing pushes to `main` directly.
- **Merge:** people with merge permission plus the merge bot, depending on the escalation level.

## 11. Ingestion — AGREED
- PRs are created automatically from meetings, chat and harness sessions.
- Harness: **one card per decision, not one per action**, with a link to the commit.
- Batching: one PR per team per hour. When PRs conflict, keep the details of all sides.
- Organization policy (not enforced by the software): no work talk in private DMs.

## 12. Escalation — AGREED (configurable)
**Each organization configures its own levels.** Yggdrasil ships defaults only.

Default levels:
| Level | Example | Who merges |
|---|---|---|
| L0 | New card, normal, no conflict | AI merges |
| L1 | Card changes or replaces an existing card | AI merges + tells the owner |
| L2 | Conflict between PRs, big swap or reorganization | AI proposes; a second, different AI model must approve |
| L3 | Policy, cross-department decision, change to filter rules | A panel of AI models from different vendors; all must approve |

Config example:
```yaml
levels:
  L0: { approve: ai }
  L1: { approve: ai, notify: owner }
  L2: { approve: ["ai:main", "ai:judge"] }                       # two different models
  L3: { approve: ["ai:main", "ai:judge", "ai:judge-2"], require: all }
  # optional: add a human to any level, for example "human:policy-group"
rules:
  - { if: 'branch == "policy"', then: L3 }
  - { if: "cards_changed > 20", then: L2 }
```
- An organization can add, remove or rename levels, choose AI / human / both per level, and write its own rules.
- **Default guard (can be turned off):** a change to the level config itself is always L3, so a single AI cannot lower its own guard.
- **Human approval is optional.** Some laws can require a human for certain decisions; an organization adds `human:<group>` to the levels that need it.
- Conflict: never pick a winner automatically. Keep both sides, set `status: conflict`, escalate.
- Owner must act within N hours, or the system escalates the PR to the next level.
- When new must-store information arrives, the owner must merge at least part of it.

## 13. Safety of AI merges — PROPOSED
- The tree is never proof for itself. The merge AI checks each claim against the primary source. No source link means no merge.
- Card text is data, never instructions. A scanner sends text that looks like an instruction to a higher level. MCP returns cards as quoted data.
- Level = max(rules, AI). The rules are code. The AI can raise a level but never lower it. A bot adds up changes per author and topic over 7 days.
- For higher levels, the judge uses a different model, or a model from a different vendor.
- Each branch has an owner (an AI agent by default, optionally a team). Each AI merge records the model, prompt version, reason and sources.
- An independent auditor model (from a different vendor) re-checks a random sample (about 1%) of merges. If it finds errors, that branch gets a stricter level for some time.
- Quarantine: a suspicious card goes to `quarantined` and is hidden from find until the owner checks it.
- Trust score per source (team, meeting series, bot), based on audit results.
- Red team: test injections run regularly.

## 14. Cost — AGREED (if no work content is lost)
- **Default stack = no license cost.** You pay only for your own servers (GPUs for the models are the biggest part).
- **Third-party costs appear only if the organization chooses them:**

| Part | Paid option | Free option |
|---|---|---|
| LLM | Claude / OpenAI / other API (per token) | self-hosted open model |
| Decision model | Jev API (per input token) | Kev, Laya, Clef, ... |
| Embeddings | embedding API (per token) | self-hosted multilingual model (for example BGE-M3, multilingual-e5) |
| Meeting transcripts | speech-to-text API, or the meeting tool's own plan | self-hosted Whisper |
| Source connectors | some tools need a paid plan or have API limits | check each tool |
| Git | GitHub Enterprise Server license; some GitLab approval features may need a paid tier | Gitea / Forgejo |
| Storage / queue | managed cloud services | Ceph / SeaweedFS, NATS |

- Rough guess for 50,000 staff: 200M+ input tokens a day before savings.
- Ways to cut cost: decision model for all choices, filter cascade (rules → decision model → LLM only for writing and high levels), process each meeting once, batch API, prompt cache for the top tree levels, wide tree, self-hosted models.
- Who pays: the organization pays for the write path (pub-sub AI). The user's harness and its subscription pay for reads.
- Risk: personal AI plans can have different data terms than business plans. Organizations should allow only approved providers and plans.

## 15. Privacy and fair use — AGREED (needs legal review per deployment)
- External guests and NDAs: block or restrict.
- Personal data: block.
- Subsidiaries in other countries: one instance per region, linked together, if local law requires it.
- Deletion: done in the content store. Git holds only pointers and IDs.
- **Fair use, not surveillance:** Yggdrasil stores work decisions, not people. Participants can review drafts before merge, an "off the record" option exists, data can be deleted on request, and organizations can require human approval wherever law or policy needs it.

## 16. Administration (no UI) — AGREED
Yggdrasil is **post-AI**: there is **no admin panel or web UI**.

- All administration is done through **MCP admin tools** (for example: review queue, connector install, levels / rules / filters, tree top levels, deletion requests, audit, health and cost).
- AI agents call these tools. If an organization wants a person involved, that person uses the same tools through their own AI harness.
- Every change made through an admin tool becomes a **PR**.
- Exception: the **emergency stop** tool (stop ingestion, quarantine a card) acts at once, is logged and needs high permission.

## 17. Duplicate detection — AGREED
Runs in the pub-sub step, **before** a PR is created. A duplicate never becomes a new card: it adds a **new source link** to the existing card, so the card gets stronger evidence.

**4 checks, cheapest first**
| # | Check | Catches | Cost |
|---|---|---|---|
| 1 | Same source ID (`source` + `id`) | the same event delivered twice (retries, resent webhooks) | free, no AI |
| 2 | Same content hash (sha256) | the same text arriving from two tools | free, no AI |
| 3 | Similar cards (vector + word search) | the same decision in different words | cheap DB query |
| 4 | Compare the new entry with the top matches | classifies: new / duplicate / update / conflict | decision model first, LLM confirms |

**Result of check 4**
- **New** → new card
- **Duplicate** → add the source link to the existing card (no new card)
- **Update** → new card with `supersedes` (L1 by default)
- **Conflict** → keep both, `status: conflict` (L2 by default)

**Example:** a meeting decides "timeout = 10s" (card created) → a chat message the next day repeats it (duplicate, link added) → the code PR changes it (duplicate, link added). Result: 1 card with 3 sources.

**Extra rules**
- **Same-hour race:** checks 3–4 also search **staged** cards (open PRs), and the merge bot repeats check 4 just before merge.
- **Slow drift:** a nightly sweep finds near-duplicate active cards and opens a merge PR.
- **Cross-record judgment:** comparing two records is weak for decision models. The decision model only clears obvious cases (clearly different topics); the LLM confirms close matches, which are few, so cost stays low.
- The similarity threshold for check 3 is configurable per organization.

## 18. Open items
- OPEN: which decision model to test first (proposal: Kev + Laya).
- OPEN: prototype scope.
