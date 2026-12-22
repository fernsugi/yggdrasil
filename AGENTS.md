# Notes for AI agents

Read `HANDOFF.md` first when it exists. It says where the current work
stopped and what comes next. Update it when you stop.

## Project

Yggdrasil is an open-source, self-hosted organizational memory. Work decisions
become reviewed decision cards in a Git tree. AI tools read and write them
through MCP. The design is the source of truth: `docs/design-log.md` and
`docs/connectors.md`.

## Commands

- `cargo build --workspace --all-targets`
- `cargo test --workspace` (all tests must pass)
- `cargo clippy --workspace --all-targets` (no warnings)
- `cargo fmt --all`

## Rules

- Every change is a pull request. Only the maintainer merges. Never merge yourself.
- Audit before every push: no secrets and no private names (see `HANDOFF.md`).
  The repository is public.
- Use neutral example names. No real company, product or person names.
- `unsafe` is forbidden. Keep clippy clean. Add tests with every change.
- A new store, queue or forge adapter must pass the `testkit::run_all` suite of its slot.
- Permissive licenses only. TLS uses rustls with ring (a C compiler is enough; no OpenSSL, no CMake).
- Dependency APIs are newer than most training data. Read the crate source in
  `~/.cargo/registry/src/` before you use an API.
- No language is hard-coded. No admin UI: administration is MCP tools and pull requests.
- Docs use short sentences in simple English.
