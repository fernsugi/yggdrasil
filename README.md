# Yggdrasil 🌳

**Open-source, self-hosted organizational memory.**
Every work decision — from meetings, chat, hallway talk, code and infra changes — becomes a reviewed *decision card* in a tree that any AI harness (Claude Code, Codex, Antigravity, …) can search through MCP.

> Status: **design phase**. No runnable code yet. See [`docs/design-log.md`](docs/design-log.md).

---

## Why

Organizations lose the **why** behind their decisions. Git, Jira and Terraform record *what* changed; the reasons live in meetings and chat, then disappear when people move on. New staff — and AI agents — repeat old mistakes because they cannot see past decisions.

Yggdrasil keeps that memory:
- **Code / infra changes** → a card stores the *why* and links to the source.
- **Non-code decisions** (vendor, hiring, pricing, process) → the card *is* the official record.

## How it works

```
WRITE:  meeting / chat / IDE → connector → MCP → pub-sub (AI workers) → local (Git + DB)
READ:   IDE / agent → MCP → local (Git + DB)
```

- **Connectors** turn any service (meetings, chat, code hosting, tickets, docs) into one standard event format.
- **Pub-sub AI workers** filter, merge related entries, split mixed ones, move the text to the DB and open a **pull request**.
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

- [Design log](docs/design-log.md) — all decisions so far (AGREED / PROPOSED / OPEN)
- [Connectors and community](docs/connectors.md) — connector format, registry safety

## Contributing

Yggdrasil is in the design phase. Issues and discussion on the design are welcome. Connector, filter, model-adapter and language contributions will open once the core interfaces exist.

## License

[Apache License 2.0](LICENSE)
