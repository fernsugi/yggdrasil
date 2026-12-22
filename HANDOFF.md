# Hand-off: where the implementation stopped

A working file for the AI or person that continues the implementation.
Keep it current: update it each time you stop. Remove it (or move what is
still useful into `docs/`) before the implementation pull request is merged.

- Last update: 2026-12-22 (third session)
- Branch: `feat/implementation`, made from `main` at `a52ad0e`
- State of the branch: `cargo test --workspace` gives 179 passed, 0 failed.
  `python3 -m pytest ml/tests -q` gives 82 passed. Clippy gives no warnings.
  `cargo fmt --all` is applied. `cargo deny check licenses bans sources` is ok.

## 1. The job

The owner asked to build the whole design (`docs/design-log.md` and
`docs/connectors.md`) end to end, with no task left behind.

How this is read (the owner agreed):

- Real Rust code with tests for every part of the design. Not a prototype.
- It runs with zero setup ("dev mode": one binary, every part built in, local
  files). It also runs with the production stack: PostgreSQL with pgvector,
  NATS JetStream, Forgejo/Gitea or GitHub, model APIs or self-hosted models.
- All work goes on this one branch. At the end, open ONE pull request to `main`.
  **Do not merge it. The owner merges.**
- Be honest in the pull request: what the tests prove, what is not proven, and
  what is different from the design (and why).

## 2. Rules

- Every change goes through a pull request. Only the owner merges.
- Audit before every push (section 9). The repository is public.
- No real company, product or person names in public files. Use neutral examples.
- Keep the design rules:
  - No admin UI. All administration is MCP tools, and every change is a pull
    request. The only exception is the emergency stop (acts at once, is logged).
  - AI by default everywhere. A human approver is only an option
    (`approve: human:<group>` in `config/levels.yaml`).
  - No language is hard-coded. Text handling works for every language and script.
  - Every model slot can be swapped (self-hosted or API key). The confidential
    filter is always self-hosted.
  - Permissive licenses only (no GPL, no AGPL; check MPL with the owner).
  - Fair use, not surveillance.

## 3. State

| Part | Where | State | Tests |
|---|---|---|---|
| Domain types, ids, events, cards, tree, repo layout, ops, truth-from-diff, policy, rule language, scanner, slot traits | `crates/ygg-core` | done | 48 |
| Baseline models (word overlap; for dev mode and tests) | `crates/ygg-models` | done | 8 |
| Real model clients: OpenAI-compatible, Anthropic, HTTP decide; config types; `check_confidential` | `crates/ygg-models` | built, review running, not wired into `yggd` yet | 32 |
| Store conformance suite + memory store with snapshot file | `crates/ygg-store` | done | 3 |
| Queue conformance suite + embedded queue (append-only log) | `crates/ygg-queue` | done | 4 |
| Forge conformance suite + local forge (real bare Git repo) | `crates/ygg-forge` | done | 3 |
| Engine: pipeline, 4 duplicate checks, placement, merge bot, find, upkeep, admin tools, red team | `crates/ygg-engine` | done | 40 |
| Shared HTTP client: TLS setup, timeouts, retries, error mapping | `crates/ygg-http` | done | 1 |
| MCP gateway: 28 tools, sign-in (static tokens, OIDC), HTTP routes, stdio | `crates/ygg-mcp` | done | 5 |
| Server binary and CLI: `dev`, `init`, `serve`, `stdio`, `job`, `check`, `token-hash` | `crates/yggd` | built, review running | 35 |
| Production adapters: `PgStore`, `NatsQueue`, `GiteaForge`, `GitHubForge` | store, queue, forge crates | in work (see below) | - |
| Connectors: webhook, file drop, WASM host, guests | `crates/ygg-connect` | in work (see below) | - |
| ML tools: decide server, evaluation harness, LoRA template | `ml/` | done and reviewed (LoRA training and the transformers backend were never run) | 82 (pytest) |
| CI: fmt, clippy, tests, ML tests; `deny.toml` | `.github/`, `deny.toml` | first version, green | - |
| Deploy files, integration jobs in CI, docs | `deploy/`, `.github/`, `docs/` | not started | - |
| Full verification, audit, the pull request | - | not started | - |

`git log --oneline main..feat/implementation` lists the commits, one per part.

### Work in progress (third session, 2026-12-22)

Each open part is built by one agent in its own git worktree, on a local
branch, with commits as it goes:

| Part | Worktree | Local branch |
|---|---|---|
| Review of the model clients and `yggd`; wire the model clients into the `yggd` config | `.claude/worktrees/yggd` | `wip/yggd` |
| `PgStore` | `.claude/worktrees/pgstore` | `wip/pgstore` |
| `NatsQueue` | `.claude/worktrees/nats` | `wip/nats` |
| `GiteaForge` + `GitHubForge` | `.claude/worktrees/forges` | `wip/forges` |
| Connectors | `.claude/worktrees/connect` | `wip/connect` |

- A second agent reviews each part as an attacker and fixes what it can prove.
- The lead then squashes each `wip/*` branch into one commit on
  `feat/implementation` and pushes. Only `feat/implementation` is pushed.
- The `wip/*` branches are local. They are lost when the cloud machine is
  reclaimed. What is not on `feat/implementation` on GitHub does not exist:
  if the table above still says "in work" for a part and there is no
  worktree, build that part again from section 5.
- Each adapter owns its config type (`PgConfig`, `NatsConfig`, `GiteaConfig`,
  `GitHubConfig`, `ygg_models::config`). After the merge, `yggd` gets one new
  enum variant per adapter in its config.
- The account has a usage limit that can stop all agents at once. Keep each
  step small, commit often, push after each finished part.

## 4. Code map

- `ygg-core/src/ports.rs`: the slot traits. `Clock`, `Decider` (chooses: gives
  probabilities), `Writer` (writes and cross-checks), `Embedder`, `Store`
  (about 35 methods), `Queue`, `Forge`, `Notifier`.
- `ygg-core/src/repo.rs`: `Op`, `Workspace` (ops to file changes), `PrDiff`
  (the merge bot reads what a pull request really changes from its files; it
  never trusts the description).
- `ygg-core/src/policy.rs` + `defaults/*.yaml`: levels, filters, settings,
  connectors. `rules.rs`: the rule language of the levels file.
- `ygg-core/src/tree.rs`: tree layout in Git:
  `tree/<top>/<2-hex bucket>/<node-id>/{node.yaml,cards.jsonl}`. Nodes have a
  fixed id and a `parent` pointer, so a move is a one-line change.
- `ygg-engine/src/`: `engine.rs` (`Engine`, `Models`, `Reviewer`,
  `default_seed`), `pipeline.rs` (`submit`, `run_pipeline`), `review.rs`
  (`run_review`, the merge bot), `walk.rs` (tree walk), `find.rs`,
  `upkeep.rs` (`run_upkeep`, `run_redteam`), `admin.rs` (admin tools,
  `health`), `actor.rs` (`Actor`, `Scope`).
- `ygg-engine/tests/`: `common/mod.rs` (test world with fake slots that fail
  on purpose), `flow.rs`, `guards.rs`, `ops.rs`.
- `<slot crate>/src/testkit.rs`: the conformance suite of that slot. Every new
  adapter must pass it (`testkit::run_all`).
- `ygg-mcp/src/server.rs`: the tool table (`tool_defs`) and dispatch. Read
  results are wrapped as `<yggdrasil-data note="...">` with `<` escaped, so
  stored text cannot act as an instruction. Engine errors come back as tool
  results with `isError` and a code prefix (`not_found:`, `denied:` ...).
- `ygg-mcp/src/http.rs`: `router(engine, auth, HttpConfig, cancel)`:
  `/mcp` (stateless, JSON answers), `/healthz`, `/metrics` (admin only),
  `/.well-known/oauth-protected-resource`.
- `ygg-mcp/src/auth.rs`: `AuthConfig { dev_actor, tokens, oidc }`. Static
  tokens are stored as sha256 (`token_hash`). OIDC: JWKS with refresh,
  RS*/PS*/ES256/ES384/EdDSA only (never HS*), `exp`, `iss`, `aud` required.
- `ygg-mcp/src/lib.rs`: `serve_stdio(engine, actor)`.
- `ygg-http/src/lib.rs`: `install_crypto()`, `client(timeout)`,
  `send_json`, `send`.

## 5. Next steps, in order

### A. `yggd` binary (finishes "MCP gateway + yggd") - built

- CLI with clap:
  - `yggd dev`: zero setup. Data in `./.ygg`. Memory store with snapshot file,
    embedded queue, local forge, baseline models, `dev_actor`, listen on
    127.0.0.1 only. Initialize the tree on the first run (`default_seed()`).
  - `yggd init --config <file>`: first commit (`Engine::init_repo_with`).
  - `yggd serve --config <file>`: HTTP gateway and workers.
  - `yggd stdio --config <file> --as <person-id>`: MCP over stdio (dev mode only).
  - `yggd job <pipeline|review|upkeep|redteam|sync> --config <file>`: one pass.
  - `yggd token-hash`: read a token on stdin, print its sha256 for the config.
- Deployment config (YAML). Policy is not here: policy lives in the tree
  repository. Fields: `listen`, `public_url`, `allowed_hosts`, `data_dir`,
  `store` (memory | postgres), `queue` (embedded | nats), `forge`
  (local | gitea | github), `models` (decider, confidential, writer,
  embedder, reviewers by name, auditor; each baseline | openai-compatible |
  anthropic | http-decide), `auth`, `notifier` (log | webhook), `workers`
  (intervals). Secrets only as names of environment variables (`*_env`),
  never as values in the file.
- Refuse `dev_actor` when the listen address is not loopback.
- Call `ygg_http::install_crypto()` first.
- Workers (tokio tasks): pipeline (the engine does not read
  `settings.batch.window_minutes`; the scheduler calls `run_pipeline` once per
  window, and every few seconds when the window is 0), review, upkeep, red
  team, memory store flush. Log each error and go on.
- Shutdown on SIGINT/SIGTERM: cancel the MCP service, finish the current pass,
  flush the memory store.
- Webhook notifier (`Notifier` trait): POST JSON with an HMAC-SHA256 signature header.
- Tests: config parsing, dev mode start in-process, refusal of `dev_actor`
  on a public address, one job run.

### B. Production adapters

- `PgStore` (sqlx 0.9): embedded migrations; pgvector (`vector(dim)`, HNSW,
  cosine); word search with PGroonga when the extension exists, else
  `pg_trgm`/ILIKE. Pass `ygg_store::testkit::run_all`. Local test: try
  `pip install pgserver` (Postgres + pgvector); else CI service container.
- `NatsQueue` (async-nats 0.53, JetStream work queue, `Nats-Msg-Id` for
  dedup). Pass `ygg_queue::testkit::run_all` in CI (NATS container with `-js`).
- `GiteaForge` (also Forgejo) and `GitHubForge` (REST). Branch from a given
  base commit, multi-file commits, pull request calls. A merge conflict maps to
  `Merged::Conflict`. Pass `ygg_forge::testkit::run_all`: Forgejo in a CI
  container, GitHub against a mock server.
- Models: OpenAI-compatible chat + embeddings client (also vLLM, llama.cpp,
  Ollama); Anthropic Messages client (check model ids and API on
  docs.claude.com first); `LlmWriter` (JSON output, schema check, one retry,
  source text wrapped as data); `LlmDecider`; `HttpDecider` (generic contract:
  POST `{state, questions}` gives `{answers}`); `Usage` metering. Test
  against mock servers.

### C. Connectors (`ygg-connect`)

- Native webhook receiver (HMAC check, secret from env), file-drop folder.
- WASM component host: wasmtime 51 + wasmtime-wasi p2, a WIT world for
  connectors, deny-all WASI, an `http-fetch` host call limited to the hosts in
  the manifest, declared secrets only, fuel/epoch and memory limits.
- Manifest, ed25519 signature, sha256 pin, allowlist from `config/connectors.yaml`.
- Guests: Rust `github-prs` (build in CI with `wasm32-wasip2`), a Python guest
  with componentize-py as a local proof.
- Use identity mapping (`Engine::resolve_people`).
- Stretch: SCIM; wrapping existing MCP servers.

### D. ML tools, deploy, CI, docs

- `ml/`: reference decide server, eval harness (labelled cases, precision and
  recall for filters, duplicates, placement), LoRA template (mark it untested).
- `deploy/`: Dockerfile, docker-compose (Postgres + pgvector + PGroonga, NATS,
  Forgejo, yggd), bootstrap script, example config.
- `.github/workflows/ci.yml`: fmt, clippy `-D warnings`, tests, integration
  jobs with service containers, cargo-deny, image build, wasm guest build.
  Add `deny.toml` (permissive license allowlist).
- Docs: README (it still says "design phase"), architecture, quickstart,
  configuration, MCP tools, models, security (`ygg-http` points to
  `docs/security.md` for the ring/aws-lc-rs note), connector SDK, operations.
  Add "implementation status and deviations" to the design log.
  CONTRIBUTING, SECURITY, CHANGELOG.

### E. Verify

- Full tests, clippy, fmt. MCP interop with the Python `mcp` SDK client.
- Measure find latency and answer size against the target (< 1 s, < 2k tokens).
- License audit. Secrets and private-names audit (section 9).
- Push. Check GitHub Actions (`gh api repos/fernsugi/yggdrasil/actions/runs`). Fix what fails.

### F. The pull request

- ONE pull request from `feat/implementation` to `main`. Honest summary: built,
  verified, not verified, deviations (section 6). **Do not merge.**

## 6. Decisions to state in the pull request

- The baseline models are word-overlap stand-ins for dev mode and tests. Real
  quality needs real models. With a baseline decider the engine skips the
  judgments that need meaning (`Decider::semantic() == false`) and `health` warns.
- The default top-level summaries (`default_seed`) are long word lists, so the
  baseline can place cards. Real embedders do not need that.
- No Kafka adapter (the `Queue` trait allows one).
- No adapter for the "Jev" decision model: its API is not known. Use the
  generic HTTP decide contract or an OpenAI-compatible decider.
- SCIM and sharding (one repository per top-level branch) are stretch goals.
  Pull request ids are strings, so sharding stays possible.
- Moving a node to another top-level branch is not supported.
- TLS uses rustls with ring (pure Rust build, no C toolchain). ring has no
  post-quantum key exchange; a move to aws-lc-rs can come later.

## 7. Environment facts

The cloud sandbox differs between sessions. Check first (`nproc`, `free -g`,
`which go docker psql`), then plan.

First session: 2 CPU cores, about 7 GB RAM, no GPU, no Docker daemon.
Second session: 4 cores, 15 GB RAM, no GPU, no Docker daemon, but
PostgreSQL 16 and Go are installed.

- Rust 1.97 (edition 2024). Cold build of all dependencies: about 3 minutes.
- Network: crates.io, PyPI, npm, the Go module proxy (`proxy.golang.org`) and
  the Ubuntu package archive work. GitHub works only for this repository.
  `static.rust-lang.org`, docs.rs and Docker registries are blocked, so
  `rustup target add wasm32-wasip2` fails here: build Rust WASM guests in CI.
- The dependency versions are newer than most model training data. Read the
  crate source in `~/.cargo/registry/src/*/<crate>-<version>/` before you use an API.
- Do not download binaries from unknown places. Build from the official
  source instead. This works without Docker:
  - PostgreSQL with pgvector: `apt-get install postgresql-16-pgvector`, then
    `initdb` and `pg_ctl` as the `postgres` user (the server refuses to run as root).
    PGroonga is not in the Ubuntu archive: test that path in CI.
  - NATS: `go install github.com/nats-io/nats-server/v2@latest`
    (binary in `~/go/bin`). Start it with `nats-server -js -sd <dir>`.
  - Gitea: `go mod download code.gitea.io/gitea@<version>` gives the source
    through the Go proxy. Copy it out of the module cache, then
    `go build -tags 'sqlite sqlite_unlock_notify'`. No frontend build is
    needed for the API: set `STATIC_ROOT_PATH` to the source folder. Gitea
    refuses to run as root: use a system user. Make an admin with
    `gitea admin user create` and a token with
    `gitea admin user generate-access-token --scopes all --raw`.
- Python: `pip install componentize-py` works (for the Python WASM guest).

## 8. Library facts that cost time to find

- rmcp 3.13 (official Rust MCP SDK). Server: implement `ServerHandler`
  (`get_info`, `list_tools`, `call_tool`) by hand. `ServerConfig::new(caps)
  .with_server_info(..).with_instructions(..)`. HTTP:
  `StreamableHttpService::new(factory, Arc<LocalSessionManager>, config)`;
  the config defaults to legacy sessions on and SSE answers; we use
  `with_legacy_session_mode(false)` and `with_json_response(true)`. Allowed
  hosts default to localhost only: set `with_allowed_hosts` for a public
  deployment. The request's `http::request::Parts` are in the tool context
  extensions; the auth middleware puts the `Actor` there. Client (tests):
  `StreamableHttpClientTransportConfig::with_uri(url).auth_header(token)`
  (raw token, it adds `Bearer`); `peer_info().server_info` is an `Option`.
- jsonwebtoken 12 (feature `rust_crypto`): `DecodingKey::from_jwk`,
  `EncodingKey::from_ed_der` (tests build Ed25519 PKCS#8 DER by hand, see
  `ygg-mcp/tests/gateway.rs`).
- reqwest 0.13: features `rustls-no-provider`, `json`, `http2`, `charset`;
  install the ring provider once (`ygg_http::install_crypto`).
- rustls 0.23: `crypto::ring::default_provider` is marked deprecated (no
  post-quantum); it is allowed on purpose with a comment.
- gix 0.91 needs the `parallel` feature, else `ThreadSafeRepository` is not `Sync`.
- Not read yet: sqlx 0.9, async-nats 0.53, wasmtime 51 (read the sources first).

## 9. Audit before every push

```sh
git diff --stat origin/main...HEAD
# secrets
git grep -nIE '(ghp_|github_pat_|sk-ant-|sk-[A-Za-z0-9]{20}|AKIA[0-9A-Z]{16}|xox[abpr]-|BEGIN [A-Z ]*PRIVATE KEY|AIza[0-9A-Za-z_-]{30})' -- . ':!HANDOFF.md'
# private names: the owner gives the list. Never write that list into the repository.
```

Test data that looks like a secret: build it from parts at run time, so that
secret scanners do not block the push.

## 10. How to run

```sh
cargo build --workspace --all-targets
cargo test --workspace
cargo clippy --workspace --all-targets
cargo fmt --all
```
