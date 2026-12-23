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

Everything that the design wants and the code does not do.

**Sources**

| From the design | Now |
|---|---|
| Ready connectors for meetings, chat, tickets and mail | One real connector (merged pull requests on GitHub) and one example in Python. For everything else: signed webhooks, drop folders, or a small connector of your own. |
| Notes and transcripts from Google Meet | Put the transcript or the recording into a drop folder. |
| Reading a mailbox | `.eml` files in a drop folder. |
| Existing MCP servers as sources | Write a small connector, or send events over HTTP. |
| SCIM | An admin maps account names to people (`map_identity`). A mapping counts for events that come after it. |
| Verified publishers, official names, a guard against look-alike names | The allowlist has the key and the hash of each connector. Its `tier` is only a note. |
| A registry of connectors with a mirror for each organization | Packages are files in a folder on each server. |
| Scanners for packages | `yggd connector verify` checks signature, hash and contract, not what the code does. The reviewers of a new connector see its entry in the allowlist, not its code. |
| A client for a vault | Secrets come from the environment, or from files that the agent of your vault writes. |

**Storage**

| From the design | Now |
|---|---|
| Files and images in S3 storage | Only text, up to 1 MB for each event. |
| Kafka, Qdrant, Milvus, GitLab as options | The slots are there, the adapters are not. |
| One repository for each top-level branch | One repository for all. |
| Instances in several regions that are linked | Each region can run its own instance. They do not know each other. |

**People and permissions**

| From the design | Now |
|---|---|
| Read permissions for each team, or "restrict" for NDA text | Everyone who signs in can read all cards. The confidential filter can only hold a text back. |
| People review drafts of their meetings before the merge | They can act after the merge: `flag`, `off_the_record`, `request_deletion`. |
| Approvals with the button of the forge | Only the tool `approve_change` counts. A merge or a close in the forge counts. |
| An owner for each top-level branch | The field `owner` of a node has no effect. Notices go to the team of the card. |

**Models and cost**

| From the design | Now |
|---|---|
| Batch API of the model providers | Every call is a single call. The shared start of a request can come from the prompt cache. |
| Jev as the decision model | No adapter. Put a small bridge with the [`http-decide`](models.md) contract before it. |
| Cost | `health` counts calls and tokens of one process since its start, not money. |
| Audit samples as training data | Write the cases by hand. |

**Tree**

| From the design | Now |
|---|---|
| Two fixed levels | The default tree has one. Your own seed file can fix more. |
| 4 to 16 children everywhere | More than 16 top-level nodes are never grouped. A node with fewer than 4 child nodes stays. |
| Links to related cards in other branches (`see_also`) | Only a proposal points to the card that it would change. |
| Administration with tools only | No tool shows the text of a policy file. Read it in the forge. |
