# Yggdrasil 🌳

**Open-source, self-hosted organizational memory.**
Every work decision — from meetings, chat, hallway talk, code and infra changes — becomes a reviewed *decision card* in a tree that any AI harness (Claude Code, Codex, Antigravity, …) can search through MCP.

> Status: **first implementation, no stable release yet.** It runs, and it is
> tested with real PostgreSQL, NATS, Gitea and Forgejo servers. It has not been
> used in a real organization. With real models there were only small tests by hand,
> with small open ones.
> What is built, what is tested and what is missing: [Status](docs/status.md).

---

## Why

Organizations lose the **why** behind their decisions. Git, Jira and Terraform record *what* changed; the reasons live in meetings and chat, then disappear when people move on. New staff — and AI agents — repeat old mistakes because they cannot see past decisions.

Yggdrasil keeps that memory:
- **Code / infra changes** → a card stores in short what changed and *why*, and links to the source.
- **Non-code decisions** (vendor, hiring, pricing, process) → the card *is* the official record.

## Try it

You need Rust 1.98 or newer and a C compiler. Nothing else: no database, no Docker, no model.

```bash
cargo run --release -p yggd -- dev
claude mcp add --transport http yggdrasil http://127.0.0.1:7878/mcp
```

Then tell your AI tool: *"Log a decision for the payments team: we set the payment API timeout to 10 seconds, because slow calls blocked the queue."* A few seconds later ask it: *"Why is the payment API timeout 10 seconds?"*

The [quickstart](docs/quickstart.md) explains what happens, and starts the full stack with Docker Compose.

## How it works

```
WRITE:  meeting / chat / IDE → connector or MCP → queue → AI workers → pull request → Git + DB
READ:   IDE / agent → MCP → Git + DB
```

- **Connectors** turn any service (meetings, chat, code hosting, tickets, docs) into one standard event format. Third-party connectors run in a WebAssembly sandbox. A service that has an MCP server needs no connector. In-house systems send a signed HTTP request or drop a file.
- **AI workers** filter, split and merge entries, find duplicates and conflicts, move the text to the DB and open a **pull request**.
- **Git** holds the tree, pointers, PRs, permissions and history. **PostgreSQL** holds the text.
- **Escalation levels** (configurable per organization) decide how each PR is merged: by default AI only, with stronger multi-model checks for riskier changes. Human approval is optional.
- **The tree** has 4–16 children per node, self-balancing. Find = search + tree walk, target < 1 s.
- **Models are swappable**: a fast decision model chooses; an LLM writes and cross-checks. Self-hosted or API key.

## Principles

1. **Self-hosted and private.** Organization data never needs to leave the organization. The confidential filter always runs on self-hosted models.
2. **Every change is a PR.** Reviewed, auditable, reversible.
3. **Swappable everything.** Connectors, models, queue, storage, languages.
4. **Language-neutral.** No language is hard-coded.
5. **Permissive licenses only** for shipped parts.
6. **Fair use, not surveillance.** Yggdrasil stores *work decisions*, not people. Filters remove private life and personal data, participants can review drafts, data can be deleted on request, and organizations can require human approval wherever law or policy needs it. Deployers are expected to follow these rules and local law.
7. **Post-AI by default.** AI agents ingest, review, merge and administer everything. There is no admin UI. Humans are an optional setting, not a required step.

## Docs

| To | Read |
|---|---|
| try it | [Quickstart](docs/quickstart.md) |
| run it | [Operations](docs/operations.md), [Configuration](docs/configuration.md), [Models](docs/models.md), [Security](docs/security.md) |
| set your own rules | [Policy](docs/policy.md) |
| connect a system | [Connector guide](docs/connector-sdk.md) |
| use it from an AI tool | [MCP tools](docs/mcp-tools.md) |
| understand it | [Architecture](docs/architecture.md), [Design log](docs/design-log.md), [Connector design](docs/connectors.md) |
| see what is missing | [Status](docs/status.md) |

## Contributing

Issues, ideas and pull requests are welcome: [CONTRIBUTING.md](CONTRIBUTING.md). Connectors, filters, model adapters and test cases in your language help most. Report security problems as [SECURITY.md](SECURITY.md) says.

## License

[Apache License 2.0](LICENSE). The word search can use PGroonga in your database
server. That is your choice. Its library, Groonga, has the LGPL 2.1. Nothing of it
is in Yggdrasil.
