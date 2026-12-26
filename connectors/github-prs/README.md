# GitHub pull requests

This connector reads the merged pull requests of one GitHub repository. Each
one becomes a `code` event: the title, the description (often the reason for
the change), a link, and the login of the author. Yggdrasil maps the login to
a person.

It is written in Rust:

- `src/pulls.rs` has all the logic. It makes no host calls, so its tests run
  on any machine.
- `src/guest.rs` joins it to the WebAssembly contract in
  `crates/ygg-connect/wit/`.

This folder is its own Cargo workspace. It is not part of the server build.

## Test

```sh
cargo test
cargo check --features check-guest   # also checks src/guest.rs, without WebAssembly
```

## Build

```sh
rustup target add wasm32-wasip2
cargo build --release --target wasm32-wasip2
```

The component is `target/wasm32-wasip2/release/github_prs.wasm`. To run it in
the real sandbox against a small local copy of the GitHub API:

```sh
cd ../..
YGG_TEST_GUEST_GITHUB_PRS=$PWD/connectors/github-prs/target/wasm32-wasip2/release/github_prs.wasm \
  cargo test -p ygg-connect --test guests
```

Then pack and sign it. `connectors/example-python/README.md` says how.

## Allow it

An entry in `config/connectors.yaml` of the tree repository:

```yaml
connectors:
  - name: github-prs
    version: 0.1.0
    sha256: <sha256 of the package file>
    publisher_key: <public key of the publisher>
    signature: <signature of the sha256>
    tier: community
    hosts: [api.github.com]
    secrets: [GITHUB_TOKEN]
    poll_seconds: 300
    config:
      repository: acme/payments
      team: payments
      since: 2026-01-01T00:00:00Z
```

Config fields:

| Field | Meaning |
|---|---|
| `repository` | `owner/name`. |
| `team` | The team that owns the repository (optional). |
| `since` | Where the first pass stops. Without it, the whole history is read. |
| `per_page` | Pull requests in one request, 1 to 100. The default is 50. Some requests ask for a few more or fewer. |
| `api_url` | The address of the REST API. The default is `https://api.github.com`. |

For GitHub Enterprise Server set `api_url: https://github.example.com/api/v3`
and grant that host: `hosts: [github.example.com]`.

The token needs read access to pull requests and nothing else. The server
reads it by default from the environment variable `YGG_SECRET_GITHUB_TOKEN`.

One entry reads one repository, because the cursor belongs to the entry. When
you change `repository` or `api_url`, the connector reads the new repository from
the beginning, or from `since`.
For a second repository, pack the component again with another `name` in the
manifest.
