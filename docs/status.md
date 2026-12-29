# Status

What is built, how it is tested, and what is missing. The
[design log](design-log.md) is the plan; this page is the truth about the code.

## Built and tested

"Real server" means that tests in CI run against that program, not a copy of it.

| Part | Tested with |
|---|---|
| Engine: filters, extraction, four duplicate checks, conflicts, placement, merge bot with levels, votes, audit samples, quarantine, trust, "off the record", deletion, upkeep of the tree, red team | several hundred tests, with slots that fail on purpose and processes that stop in the middle |
| MCP gateway: 30 tools, tokens, OpenID Connect, limits, audit, metrics | an MCP client in Rust, the official Python client |
| Content store: memory, PostgreSQL with pgvector, PGroonga or pg_trgm | real server (PostgreSQL 17; version 16 by hand) |
| Change of the embedding model (`yggd job reembed`) | real PostgreSQL, processes that stop at every step, models that fail on purpose; with a real small model by hand |
| Queue: file, NATS JetStream | real server |
| Forge: local Git, Gitea, Forgejo | real server |
| Connectors: WASM sandbox, signed packages, signed webhooks, drop folders | real components in Rust and Python |
| MCP servers of other services as sources | a real MCP server in Rust, servers with the official Python and TypeScript SDKs by hand |
| The server program | the real program with real PostgreSQL, NATS and Gitea, also when it is killed or a server goes away |
| ML tools: decision server, evaluation | tests with small stand-ins |

## Built, but not proven

- **Models.** In CI the clients (OpenAI-compatible, Anthropic, HTTP decide) are tested
  against copies of these APIs. By hand there were only small tests, with small open
  models on our own machine: [Models](models.md) and [`ml/README.md`](../ml/README.md)
  have the numbers. No hosted API was tried. Only the two thresholds of the embedder
  were measured. Measure your models on your own texts before you trust them.

  The largest of these tests: 11 messages of a small team went through a running server,
  with Qwen3 4B in every role. The first time 12 cards were merged, and 9 of them were
  right. One kept a private talk about lunch. Two came from an order to an AI that was
  hidden in a page. Then the reviewers got a [stricter check](policy.md#levels) for such
  orders, and we did the test again. Now 11 cards were merged, and 9 were right. One
  decision was there twice, and one card kept the talk about lunch. The hidden order gave
  two false cards again, but both wait for their owner. 13 others waited too: a
  confidential chat, and 12 cards that the small model refused, most of them right ones.
- **The walk through the tree with a model.** `find` waits 0.8 seconds for it. The small
  model needed about 10 seconds on two CPU cores, so we saw this work only with more time
  ([how good](models.md#openai-compatible), [how fast](models.md#cost-and-speed)). No
  faster machine and no hosted model was measured.
- **GitHub.** The GitHub forge and the example connector for GitHub are tested
  against a copy of the GitHub API only.
- **Speech to text.** Tried by hand with a small open model (Whisper base on
  whisper.cpp): a recording in a drop folder became a merged card. A human voice in
  English was nearly perfect. Computer voices in German and Spanish had several
  wrong words. The text does not say who speaks.
- **Size.** The largest test had 30,000 cards. Only the word search was measured
  with 300,000 ([how fast](operations.md#how-big-how-fast)). The design wants a
  million.
- **Single sign-on.** The automatic tests use a small identity provider of their own.
  With Gitea we tried it once: a script signed in with a real browser, and yggd took the
  ID token of this sign-in. It refuses the access token of Gitea, because `iss` and `aud`
  are missing. AI tools send the access token, so Gitea cannot be the provider for them.
  The official Python client signed in by itself, at another small provider of our own.
  No other real provider was tried, and no AI tool of a vendor with this sign-in.
- **LoRA training** is a template. It was never run.
- **Nobody has used it** in a real organization yet.

## Not built

Everything that the design wants and the code does not do.

**Sources**

| From the design | Now |
|---|---|
| Ready connectors for meetings, chat, tickets and mail | One real connector (merged pull requests on GitHub) and one example in Python. For everything else: the MCP server of the service, signed webhooks, drop folders, or a small connector of your own. |
| Notes and transcripts from Google Meet | Put the transcript or the recording into a drop folder. |
| Reading a mailbox | `.eml` files in a drop folder. |
| MCP servers as sources that want a sign-in in the browser, or that run only as a local program | The server needs HTTP, and a bearer token or no sign-in. |
| SCIM | An admin maps account names to people (`map_identity`). A mapping counts for events that come after it. |
| A registry of connectors with a mirror for each organization | Packages are files in a folder on each server. |
| Official and verified connectors, signed by their publisher | The project has no publisher key and no signed packages yet. Build and sign the connectors yourself. No name is protected until your own list has a publisher. |
| Scanners for packages | `yggd connector verify` checks signature, hash and contract, not what the code does. The reviewers of a new connector see its entry in the allowlist, not its code. |
| A client for a vault | Secrets come from the environment, or from files that the agent of your vault writes. |

**Storage**

| From the design | Now |
|---|---|
| Files and images in S3 storage | Only text, up to 1 MB for each event. |
| The full text of every event is kept | Only the text of an event that gave a card, repeated one or confirmed one. When the writer model finds nothing in it, the text goes, and the audit log says so (`event.empty`). Keep the original in its own system. |
| Kafka, Qdrant, Milvus, GitLab as options | The slots are there, the adapters are not. |
| One repository for each top-level branch | One repository for all. |
| Instances in several regions that are linked | Each region can run its own instance. They do not know each other. |

**Events and review**

| From the design | Now |
|---|---|
| Entries about one topic are put together before a model reads them | Events are sorted by team only, and a model reads each one alone. The duplicate checks join what says the same. |
| Every text fits into the context of the model | The writer and the reviewers get the whole text of an event in one call, up to 1 MB. A long one is not divided. Give these models a context that is long enough for your longest meeting. [Models](models.md) says what happens when a text is too long. |
| A card for each topic of a meeting | At most 20 cards from one event. When there is more, the model keeps every decision and joins small pieces of information. |
| Another person confirms hallway talk | The tool `confirm` adds a person to a card. No change waits for it. |
| The owner must merge at least a part of new information | An owner can discard a held item. One that nobody decides is deleted after 7 days. |
| The changes of an author are added up for each topic | Only for each author (`author_cards_7d`). |
| A trust score for each team, meeting series or bot | One for each source system. |
| Reviewers and an auditor from different vendors | Your config chooses them. `health` only warns when two reviewers of a level are the same model. |
| An auditor checks about 1% of the merges again | Only when you name a model for it. By default there is none. |
| A sweep for cards that say nearly the same, each night | With the upkeep, each hour. |

**Administration**

| From the design | Now |
|---|---|
| Every change with an admin tool is a pull request | A few tools work at once, for example `map_identity`: see [Security](security.md#what-works-without-a-pull-request). |
| All administration with MCP tools | The policy, the tree, the list of connectors, held items, deletion, quarantine, audit, health and cost have tools. The models and their prices, sign-in, service tokens, notices, signed webhooks, drop folders and MCP servers as sources are in the config file of `yggd`. Somebody changes it on the server and starts `yggd` again. No pull request shows that. The package and the secrets of a connector come to the server by hand too, and `yggd job reembed` is a command. |

**People and permissions**

| From the design | Now |
|---|---|
| Read permissions for each team, or "restrict" for NDA text | Everyone who signs in can read all cards. The confidential filter can only hold a text back. |
| People review drafts of their meetings before the merge | They can read a draft and stop it with `flag`. But by default a change does not wait for them: set `drafts.wait_hours`. |
| Approvals with the button of the forge | Only the tool `approve_change` counts. A merge or a close in the forge counts. |
| A pull request in the name of the user | When all its entries came from one person, or when a person asked for the change with a tool. When all came from one connector, the author is the connector. Else it is `yggdrasil`. The cards name the people. |
| Row-level security in PostgreSQL | It limits only who reads the database directly (role `ygg_reader`). For calls through the gateway the program checks the permissions. |
| An owner for each top-level branch | The field `owner` of a node only says who gets a notice when the branch changes. The team of a card decides about the card. |

**Models and cost**

| From the design | Now |
|---|---|
| An LLM only writes, and reads changes at high levels | The reviewer `main` reads every change, also at L0 and L1. |
| When the decision model is not sure, a bigger model decides | Only for two questions: is a text about work, and are two cards about the same matter. A new card goes to the most probable branch, also when the model is not sure, and no other model checks the place of a plain new card. An answer about the level that is under 50% does not raise it. |
| A hosted API for speech to text | Your own server only. A recording never goes to a hosted API. |
| Batch API of the model providers | Every call is a single call. The shared start of a request can come from the prompt cache. |
| Jev as the decision model | No adapter. Put a small bridge with the [`http-decide`](models.md) contract before it. |
| Audit samples as training data | Write the cases by hand. |

**Tree**

| From the design | Now |
|---|---|
| Two fixed levels | The default tree has one. Your own seed file can fix more. |
| 4 to 16 children everywhere | More than 16 top-level nodes are never grouped. A node with fewer than 4 child nodes stays. |
| Change the top levels later | An admin can add, rename and divide nodes, and the cards go along. No tool moves a node to another top-level node, or removes a node with cards. A person can do that in the forge: move the files of the node, write the new parent into them and merge it by hand; or first move the cards with a pull request. |
| A new summary of a node after each change | With the upkeep, once an hour: after at least 2 changes, and when a quarter of what is below the node changed. After a deletion always. |
| Links to related cards in other branches (`see_also`) | A new card names up to 3 cards about the same topic that are merged by then. An older card does not get a link to a newer one. |
