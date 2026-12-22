# Contributing

Thank you for your help. Issues, ideas and pull requests are welcome.

## Before you start

- [Architecture](docs/architecture.md) shows the parts. The
  [design log](docs/design-log.md) says why they are like this.
- For a big change, open an issue first. A change to an **AGREED** point of the
  design log needs a decision of the maintainer.

## Build and test

You need Rust 1.97 or newer and a C compiler (`cc`). OpenSSL and CMake are not needed.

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
