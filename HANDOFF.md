# Hand-off: where the implementation stopped

A working file for the AI or person that continues the implementation.
Keep it current: update it each time you stop. Remove it (or move what is
still useful into `docs/`) before the implementation pull request is merged.

- Last update: 2026-12-23 (sixth session)
- Branch: `feat/implementation`, made from `main` at `a52ad0e`
- State of the branch: all eight CI jobs are green. One of them starts the whole
  compose stack and sends a decision through it. More than 730 Rust tests and
  111 Python tests pass, and the adapter tests pass against real servers.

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

`docs/status.md` says for each part how it is tested and what is missing.

| Part | Where | State |
|---|---|---|
| Domain types, policy, rule language, scanner, slot traits | `crates/ygg-core` | done |
| Model clients and baseline models | `crates/ygg-models` | done |
| Memory store, PostgreSQL store, conformance suite | `crates/ygg-store` | done |
| Embedded queue, NATS queue, conformance suite | `crates/ygg-queue` | done |
| Local, Gitea/Forgejo and GitHub forges, conformance suite | `crates/ygg-forge` | done |
| Engine | `crates/ygg-engine` | works; the second review found about 80 gaps; those of planning and tree state are closed, the others are in work |
| MCP gateway | `crates/ygg-mcp` | done |
| Connectors: WASM sandbox, packages, webhooks, drop folders, recordings, MCP servers as sources | `crates/ygg-connect`, `connectors/` | done |
| Server binary | `crates/yggd` | done |
| ML tools | `ml/` | done |
| Deploy files, CI, docs | `deploy/`, `.github/`, `docs/` | done; the docs need a last check against the code |

### Work in progress

Built by agents in local git worktrees. Only `feat/implementation` is pushed.
What is not on that branch on GitHub does not exist: when a row below is
still here and the worktree is gone, build that part again.

| Part | Worktree and branch |
|---|---|
| Engine repairs, review rules: reviewers see everything that merges, levels, filters read links and people, drop patterns, broken policy files. Tests: `tests/rules.rs` | `.claude/worktrees/rules`, `wip/rules` |
| Engine repairs, privacy: copies that stay after a deletion, reminders for held items, a check of the stored text against its hash. Tests: `tests/privacy.rs` | `.claude/worktrees/privacy`, `wip/privacy` |
| Word search in PostgreSQL that stays under 200 ms with 300,000 texts | `.claude/worktrees/words`, `wip/words` |
| The tests of the reviewers in their first form, also `tests/crash.rs` (a stop or an error at each step) | `.claude/worktrees/review`, `wip/review` |

How a part is landed: a second agent reviews it as an attacker and fixes what
it can prove. Then the lead brings the diff to `feat/implementation` as one
commit, runs all checks, audits and pushes.

The account has a usage limit that can stop all agents at once. Keep each
step small, commit often, push after each finished part.

## 4. Code map

`docs/architecture.md` explains the parts and the flow. In short:

- `ygg-core/src/ports.rs`: the slot traits (`Decider`, `Writer`, `Embedder`,
  `Store`, `Queue`, `Forge`, `Notifier`, `Clock`).
- `ygg-core/src/repo.rs`: `Op`, `Workspace` (ops to file changes), `PrDiff`
  (the merge bot reads what a pull request really changes from its files; it
  never trusts the description).
- `ygg-core/src/policy.rs` + `defaults/*.yaml`: levels, filters, settings,
  connectors. `rules.rs`: the rule language of the levels file.
- `ygg-core/src/tree.rs`: the tree in Git:
  `tree/<top>/<2-hex bucket>/<node-id>/{node.yaml,cards.jsonl}`. Nodes have a
  fixed id and a `parent` pointer, so a move is a one-line change.
- `ygg-engine/src/`: `engine.rs`, `pipeline.rs` (`submit`, `run_pipeline`),
  `review.rs` (the merge bot), `off_record.rs`, `describe.rs` (one renderer for
  all pull request texts), `walk.rs`, `find.rs`, `upkeep.rs`, `admin.rs`.
- `<slot crate>/src/testkit.rs`: the conformance suite of that slot. Every new
  adapter must pass it (`testkit::run_all`).
- `ygg-mcp/src/server.rs`: the tool table and dispatch. `auth.rs`: sign-in.
- `ygg-connect/src/`: `config.rs` (`ConnectConfig`, `start`), `sandbox.rs`,
  `runner.rs`, `receiver.rs`, `folder.rs`, `mcp.rs` (MCP servers as sources),
  `ingest.rs`, `package.rs`.
- `yggd/src/`: `config.rs`, `slots.rs`, `workers.rs`, `run.rs`, `notify.rs`,
  `connector.rs`.

## 5. Next steps, in order

1. Land the rows of "Work in progress": rules, then privacy, and the word search
   at any time. Afterwards:
   - `Connectors::changes_from` gives the plain lines of what a new allowlist
     changes. Put them into the description of a policy change (`describe.rs`).
   - `tests/histories.rs`: add the step "the answer to opening a pull request
     gets lost" (`forge.lose_open_answers`). The rules part handles it. Then
     run some hundred random histories (`YGG_TEST_EXPLORE=500`).
   - `tests/graph.rs`: a test that an event off the record finds its card after
     the node of the card was split. The privacy part makes it pass.
2. Run `tests/crash.rs` of `wip/review` on the result and close what it finds.
3. The rest of the comparison between design and code: people read the text of a
   draft before it merges, a tool that shows the current policy, `browse` shows
   the owner and `fixed`, owners see their flagged cards in `review_queue`, links
   to related cards (`see_also`), a time after which the audit log is deleted,
   fewer single reads in `find`.
4. Write what is not built into `docs/status.md`, all of it.
5. Check the docs against the final code.
6. Verify everything once more: all tests with real servers, clippy, fmt,
   `cargo deny check`, the official Python MCP client, answer time and size
   (target: less than 1 s, less than 2,000 tokens), the audit of section 9.
7. ONE pull request from `feat/implementation` to `main` with an honest summary:
   built, verified, not verified, different from the design. **Do not merge.**

## 6. To state in the pull request

- The baseline models compare words. They are for dev mode and tests. Real
  quality needs real models. With a baseline decider the engine skips the
  judgments that need meaning (`Decider::semantic() == false`) and `health` warns.
- The default top-level summaries (`default_seed`) are long word lists, so the
  baseline can place cards. Real embedders do not need that.
- Not proven: real model APIs, real GitHub, more than 30,000 cards, LoRA
  training, the transformers backend, tuned thresholds. See `docs/status.md`.
- Not built: Kafka, Qdrant, Milvus, GitLab, S3 for files, SCIM, one repository
  per top-level branch. The slots are there. Pull request ids are strings, so
  sharding stays possible.
- No adapter for the "Jev" decision model: its API is not known. Use the
  generic HTTP decide contract or an OpenAI-compatible decider.
- Moving a node to another top-level branch is not supported.
- "Off the record" means: as if the event never came. A deletion does not bring
  an older decision back.
- TLS uses rustls with ring: a C compiler is enough. ring has no post-quantum key
  exchange; a move to aws-lc-rs can come later.
- Two advisories are recorded in `deny.toml` with reasons.
- PGroonga's Groonga library is LGPL-2.1. It runs only inside the database
  server and is optional. Gitea (MIT) is the default forge of the compose file,
  because Forgejo is GPL-3.0.
- `SECURITY.md` points to private vulnerability reporting. It must be turned on
  in the settings of the repository.

## 7. Environment facts

The cloud sandbox differs between sessions. Check first (`nproc`, `free -g`,
`df -h`, `which go psql`), then plan. This session: 4 cores, 15 GB RAM, no GPU,
no Docker daemon.

- Rust 1.97 is here. CI uses the newest stable (1.100) with `-D warnings`, so
  avoid functions that are newly deprecated.
- Two or three building agents at once are the practical limit. A target folder
  takes 10 to 25 GB: look at the free disk before you add a worktree.
- Network: crates.io, PyPI, npm, the Go module proxy and the Ubuntu archive
  work. GitHub works only for this repository. Docker registries are blocked.
- `rustup target add wasm32-wasip2` works now, so the Rust guest builds here.
  `pip install componentize-py` works for the Python guest.
- The dependency versions are newer than most model training data. Read the
  crate source in `~/.cargo/registry/src/*/<crate>-<version>/` before you use an API.
- Do not download binaries from unknown places. Build from the official source.
  This works without Docker:
  - PostgreSQL with pgvector: `apt-get install postgresql-16-pgvector`, then
    `initdb` and `pg_ctl` as the `postgres` user (the server refuses to run as root).
    PGroonga is not in the Ubuntu archive: CI tests that path.
  - NATS: `go install github.com/nats-io/nats-server/v2@latest`.
  - Gitea: `go mod download code.gitea.io/gitea@<version>` gives the source
    through the Go proxy. Copy it out of the module cache, then
    `go build -tags 'sqlite sqlite_unlock_notify'`. No frontend build is
    needed for the API: set `STATIC_ROOT_PATH` to the source folder. Gitea
    refuses to run as root: use a system user.
  - Forgejo: CI only.

### Tests with real servers

A missing server skips its tests. `YGG_REQUIRE_INTEGRATION=1` makes that a failure.

| Variable | Meaning |
|---|---|
| `YGG_TEST_POSTGRES_URL` | `postgres://postgres@127.0.0.1:5432/ygg_test` |
| `YGG_TEST_NATS_SERVER` | path of the `nats-server` program; the tests start it themselves |
| `YGG_TEST_GITEA_URL`, `_TOKEN`, `_OWNER` | a Gitea or Forgejo server |
| `YGG_TEST_GUEST_GITHUB_PRS` | path of the built `github_prs.wasm` |

`scripts/test-servers.sh start` starts all of them with Docker (this is what CI does).

## 8. Library facts that cost time to find

- rmcp 3.13 (official Rust MCP SDK). Server: implement `ServerHandler`
  (`get_info`, `list_tools`, `call_tool`) by hand. HTTP:
  `StreamableHttpService::new(factory, Arc<LocalSessionManager>, config)`;
  we use `with_legacy_session_mode(false)` and `with_json_response(true)`. Allowed
  hosts default to localhost only. The request's `http::request::Parts` are in
  the tool context extensions; the auth middleware puts the `Actor` there.
  Client (tests): `StreamableHttpClientTransportConfig::with_uri(url).auth_header(token)`
  (raw token, it adds `Bearer`).
- Every HTTP client needs `ygg_http::install_crypto()` first (rustls without a
  default provider).
- jsonwebtoken 12 (feature `rust_crypto`): `DecodingKey::from_jwk`,
  `EncodingKey::from_ed_der`.
- rustls 0.23: `crypto::ring::default_provider` is marked deprecated (no
  post-quantum); it is allowed on purpose with a comment.
- gix 0.91 needs the `parallel` feature, else `ThreadSafeRepository` is not `Sync`.
- serde: an internally tagged enum with `deny_unknown_fields` needs empty struct
  variants (`Baseline {}`), else an unknown field is accepted.
- serde_yaml_ng limits aliases only to 100 times the events: `ygg_core::yaml`
  has the stricter check. Use it for every YAML text from outside.
- chrono: `DateTime::<Utc>::from(SystemTime)` panics outside its range.
- wasmtime 51: a guest that computes without end holds its thread. The epoch makes
  it yield, so that the tokio timeout can end the call. Fuel limits the work.
- Gitea answers with an old merge base for a moment after a merge. Forgejo
  updates the commit list of a pull request in the background.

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
python3 -m pytest ml/tests -q
```
