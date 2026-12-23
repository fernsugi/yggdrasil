# Status

What is built, how it is tested, and what is missing. The
[design log](design-log.md) is the plan; this page is the truth about the code.

## Built and tested

"Real server" means that tests in CI run against that program, not a copy of it.

| Part | Tested with |
|---|---|
| Engine: filters, extraction, four duplicate checks, conflicts, placement, merge bot with levels, votes, audit samples, quarantine, trust, "off the record", deletion, upkeep of the tree, red team | several hundred tests, with slots that fail on purpose and processes that stop in the middle |
| MCP gateway: 28 tools, tokens, OpenID Connect, limits, audit, metrics | an MCP client in Rust, the official Python client by hand |
| Content store: memory, PostgreSQL with pgvector, PGroonga or pg_trgm | real server (PostgreSQL 16 and 17) |
| Queue: file, NATS JetStream | real server |
| Forge: local Git, Gitea, Forgejo | real server |
| Connectors: WASM sandbox, signed packages, signed webhooks, drop folders | real components in Rust and Python |
| The server program | the real program with real PostgreSQL, NATS and Gitea, also when it is killed or a server goes away |
| ML tools: decision server, evaluation | tests with small stand-ins |

## Built, but not proven

- **Models.** The clients (OpenAI-compatible, Anthropic, HTTP decide) are tested
  against copies of these APIs, not against the real ones. The thresholds and
  prompts are not tuned. Measure your models on your own texts before you trust
  them: [`ml/README.md`](../ml/README.md).
- **GitHub.** The GitHub forge and the example connector for GitHub are tested
  against a copy of the GitHub API only.
- **Speech to text.** The client is tested against a copy of the API, not with a
  real speech model.
- **Size.** The largest test had 30,000 cards. The design wants a million.
- **LoRA training** is a template. It was never run.
- **Nobody has used it** in a real organization yet.

## Not built

| From the design | Now |
|---|---|
| Files and images in S3 storage | Only text. |
| Kafka, Qdrant, Milvus, GitLab as options | The slots are there, the adapters are not. |
| Existing MCP servers as sources | Write a small connector, or send events over HTTP. |
| SCIM | An admin maps account names to people (`map_identity`). |
| One repository for each top-level branch | One repository for all. |
| Read permissions for each team | Everyone who signs in can read all cards. |
