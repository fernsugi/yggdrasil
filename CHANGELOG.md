# Changelog

All notable changes. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/). Versions follow
[Semantic Versioning](https://semver.org/). Before 1.0, a minor version can change
the config, the tools and the file formats.

## [Unreleased]

The first version. [Status](docs/status.md) says how each part is tested and what
is missing.

### Added

- **Decision cards in Git.** Work events become cards. Each change is a pull
  request, and a merge bot checks and merges it by the levels of your policy.
- **Filters before every model.** Text with secrets is held, text that is
  confidential or not about work never becomes a card. The filter for
  confidential text always runs inside your organization.
- **Duplicates and conflicts.** Four checks against repeated cards. Cards that
  contradict each other are marked and explained.
- **30 MCP tools** over HTTP and standard input and output: find, read, log,
  update, review and administration. Sign-in with tokens or OpenID Connect.
- **Drafts.** The people in a meeting or a thread can read what becomes a card
  before it merges, and stop what is wrong.
- **"Off the record", deletion, quarantine and an emergency stop.** They reach
  every copy of a text. The log of who read what ends after 180 days.
- **Upkeep:** splits and merges branches of the tree, writes summaries, finds
  stale cards, and tests the filters with a red team.
- **Stores:** memory with a snapshot file, PostgreSQL with pgvector and PGroonga
  or pg_trgm. **Queues:** a file, NATS JetStream. **Forges:** a local Git
  repository, Gitea, Forgejo, GitHub.
- **Models:** OpenAI-compatible servers, Anthropic, a small HTTP contract for your
  own classifiers, and stand-ins without a model for a trial. Speech to text with a
  self-hosted Whisper server. Requests are built for prompt caches. The tool `cost`
  shows tokens and money for each day and model.
- **Sources:** signed WASM connectors in a sandbox, signed webhooks, drop folders,
  and MCP servers that a service has already: one of their tools is called every
  few minutes. Example connectors in Rust and Python. `yggd serve` runs them from the section
  `connect` of its config. The allowlist knows your publishers and refuses names
  that only look like a known connector.
- **Notices** in the log or to a webhook of yours: items that wait for an owner,
  escalations, and trouble, for example a source whose token does not work any
  more.
- **`yggd`:** one program with `dev`, `init`, `serve`, `stdio`, `job`, `check`,
  `ask`, `connector` and `token-hash`.
- **Another embedding model:** `yggd job reembed` makes new search vectors for all
  cards. Events wait until it is done.
- **ML tools:** a decision server, an evaluation for the filters and checks, and a
  template for LoRA training.
- **A Docker stack** with a bootstrap script and a smoke test.
