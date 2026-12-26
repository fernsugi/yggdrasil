# Contributing

Thank you for your help. Issues, ideas and pull requests are welcome.

## Before you start

- [Architecture](docs/architecture.md) shows the parts. The
  [design log](docs/design-log.md) says why they are like this.
- For a big change, open an issue first. A change to an **AGREED** point of the
  design log needs a decision of the maintainer.

## Build and test

You need Rust 1.98 or newer and a C compiler (`cc`). OpenSSL and CMake are not needed.

```bash
cargo test --workspace
cargo clippy --workspace --all-targets
cargo fmt --all
```

Without more setup, the tests for PostgreSQL, NATS and Gitea print "skipped" and
pass. To run them for real you need Docker:

```bash
scripts/test-servers.sh start
set -a; . target/test-servers/env; set +a
cargo test --workspace
scripts/test-servers.sh stop
```

Three tests of the engine can look for trouble much longer than in a normal run.
Use them after a change of the pipeline, the merge bot or the upkeep:

```bash
# Random histories: people, votes, deletions and servers that fail.
YGG_TEST_EXPLORE=500 cargo test -p ygg-engine --test histories
YGG_TEST_EXPLORE=500 cargo test -p ygg-engine --test privacy random_histories
# Short stories. Each call to the store, the queue and the forge goes wrong once.
YGG_TEST_EXPLORE=100000 cargo test -p ygg-engine --test crash
```

A failure names the seed or the call. `YGG_TEST_SEED=17` and `YGG_TEST_CALL=17`
repeat only this one. Each run starts at seed 0. Use both variables to try other
histories: `YGG_TEST_SEED=5000 YGG_TEST_EXPLORE=500` tries 500 from seed 5000 on.

The machine-learning tools have their own tests: `python -m pytest ml/tests`.

## Rules for code

- Every change is a pull request with tests. The maintainer merges.
- No `unsafe`. No warnings from clippy.
- A new store, queue or forge passes the test suite of its slot
  (`testkit::run_all`).
- No language is hard-coded. Text handling must work for every script.
- Dependencies have a permissive license. `cargo deny check` tells you.
- The tool reference is made from the code. After a change of the tools:
  `YGG_UPDATE_DOCS=1 cargo test -p ygg-mcp tool_reference`
- Test data uses neutral names. No real company, product or person. Text that
  looks like a key or a password is put together from parts at run time, so that
  secret scanners stay quiet.

## Good first contributions

- **A connector.** You can write it in any language that compiles to a
  WebAssembly component: [Connectors](docs/connector-sdk.md).
- **Keywords and patterns** for the filters in your language:
  `crates/ygg-core/defaults/filters.yaml` and `crates/ygg-core/src/scan.rs`.
- **Test cases** for the decision model in your language: [`ml/`](ml/README.md).

## Docs

Short sentences, simple English. Say what is tested and what is not.

## License

Your contribution is under the [Apache License 2.0](LICENSE), like the project.
