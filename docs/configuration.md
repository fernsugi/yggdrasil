# Configuration

`yggd` reads one YAML file. It says where things are: addresses, parts, models,
sign-in. It does **not** hold the policy (levels, filters, limits). The policy is
in the tree repository and changes through pull requests: [policy.md](policy.md).

A complete example with comments is
[`crates/yggd/config.example.yaml`](../crates/yggd/config.example.yaml).

```sh
yggd check --config config.yaml   # finds mistakes, calls nothing, shows no secret
```

## Rules

- **Secrets are never in the file.** A field that ends in `_env` holds the *name*
  of an environment variable. `yggd` reads it at the start, and stops when it is
  missing or empty. Write the name in capital letters: a message shows other names
  not at all, because they can be the secret itself.
- **An unknown field is an error.** So a typing mistake does not go unseen.
- **A relative path** starts at the folder of the config file.
- **A change needs a restart.**
- Every section can be left out. Then its defaults count. Only `yggd serve` needs
  one: without a way to sign in ([`auth`](#auth)) it does not start.

## Top level

| Field | Default | Meaning |
|---|---|---|
| `listen` | `127.0.0.1:7878` | Address and port of the gateway. |
| `public_url` | | The address that clients use. It is in the sign-in metadata. |
| `allowed_hosts` | this machine only | Host names that clients use. `/mcp` refuses other `Host` headers. A public `listen` address needs it. `*` turns the check off. |
| `data_dir` | `.ygg` | Folder for local files. One process at a time can use it. It is not made when store, queue and forge are all servers. |

## `store`

| `kind` | For |
|---|---|
| `memory` | a trial on one machine |
| `postgres` | real use |

`memory`:

| Field | Default | Meaning |
|---|---|---|
| `snapshot` | `store.json` | The file under `data_dir`. `null` keeps nothing after a stop. |

`postgres`:

| Field | Default | Meaning |
|---|---|---|
| `url_env` | | The variable with the address: `postgres://user:password@host:5432/name`. Add `?sslmode=verify-full` for a server on another machine. Write special characters of the password as `%XX`. |
| `max_connections` | 10 | The most connections of this process. |
| `schema` | the default schema of the user, mostly `public` | Where the tables are. It is made when it is missing. |
| `word_search` | `auto` | `auto` takes PGroonga when the server has it, else pg_trgm. `pgroonga` and `trgm` insist on one. |

## `queue`

| `kind` | For |
|---|---|
| `embedded` | a trial on one machine |
| `nats` | real use |

`embedded`:

| Field | Default | Meaning |
|---|---|---|
| `folder` | `queue` | The folder under `data_dir`. |
| `visibility_seconds` | 300 | An event that a worker took and did not finish in this time is given out again. |

`nats`:

| Field | Default | Meaning |
|---|---|---|
| `url` | | `tls://host:4222`, or `nats://host:4222` on the same machine. Several servers: commas between them. |
| `token_env` | | One way to log in: a token. |
| `user_env`, `password_env` | | Another way: a user and a password. |
| `creds_file` | | Another way: the path of a NATS credentials file. |
| `stream` | `YGG_EVENTS` | The name of the stream. It is made when it is missing. |
| `consumer` | `ygg-pipeline` | The same name for all processes. |
| `visibility_seconds` | 300 | As above. It is also the longest wait for the events of a worker that was killed. |
| `dedup_window_seconds` | 86400 | An event that is sent twice in this time counts once. |
| `replicas` | 1 | Copies in a cluster. With 3, the queue survives the loss of one server. |

## `forge`

| `kind` | For |
|---|---|
| `local` | a trial on one machine |
| `gitea` | Gitea and Forgejo |
| `github` | GitHub and GitHub Enterprise Server |

| Field | Kind | Default | Meaning |
|---|---|---|---|
| `folder` | local | `forge` | The folder under `data_dir`. |
| `url` | gitea | | The address of the server, without `/api/v1`. |
| `api_url` | github | `https://api.github.com` | For Enterprise Server: `https://<host>/api/v3`. |
| `owner`, `repo` | gitea, github | | The repository. It must be empty for `yggd init`. |
| `token_env` | gitea, github | | The variable with the access token. |
| `branch` | gitea, github | `main` | The main branch. |

## `models`

Each slot has a `kind` and its own fields: [models.md](models.md).

| Slot | Default |
|---|---|
| `decider`, `confidential`, `writer`, `embedder` | `{ kind: baseline }`, a stand-in that compares words |
| `reviewers` | `main`, `judge` and `judge-2`, all `baseline`. The names are the ones in `config/levels.yaml`. |
| `auditor` | none. Then nobody checks a sample of the merges again. |
| `transcriber` | none. Then recordings in drop folders are not read. |

`prices` is no slot: it says what the models cost, for the tool `cost`. See
[Cost and speed](models.md#cost-and-speed).

## `auth`

| Field | Default | Meaning |
|---|---|---|
| `tokens` | none | Tokens for services. A list of `sha256` (from `yggd token-hash`), `id`, `groups` and `scopes` (`read`, `write`, `ingest`, `admin`, `emergency`). |
| `oidc` | none | Single sign-on for people, see below. |
| `dev_actor` | none | Everyone is this person with every permission. For a trial only. It is refused on a public address and together with the other two. |

`oidc`:

| Field | Default | Meaning |
|---|---|---|
| `issuer` | | The address of the identity provider, with `https`. |
| `audience` | | The value of `aud` that a token must have. |
| `jwks_uri` | from the provider | Where the public keys are, with `https`. |
| `id_claim` | `sub` | The claim with the person id. This id gets onto cards, so do not take the e-mail address. |
| `groups_claim` | `groups` | The claim with the groups: a list, or a text that is the name of one group. |
| `admin_groups` | none | Groups with the permission `admin`. |
| `emergency_groups` | none | Groups with the permission `emergency`. |
| `ingest_ids` | none | Ids that may send events for a source. |

Who can change the public keys on their way can sign in as anybody. So yggd reads
them only over `https`. `http` works for this machine and for a host name without
a dot, for example a container.

## `notifier`

`kind: log` writes notices to the log. `kind: webhook` sends them:

| Field | Default | Meaning |
|---|---|---|
| `url` | | The receiver. `https`, or `http` on this machine. |
| `secret_env` | | The variable with the signing secret. |
| `timeout_seconds` | 10 | The longest time of one request. |
| `queue_size` | 1000 | Notices that can wait, with those that are put aside. More are lost. |

Webhook notices are sent one after the other. A notice that does not work is sent
again after 5 seconds, then after twice as long each time, up to 5 minutes:

- **There is no connection to the receiver.** All notices wait and keep their order.
- **The receiver is too busy (408, 429), has an error of its own (500 and higher) or
  does not answer in time.** After three rounds the notice is put aside, and the next
  ones are sent. It is tried again later, so the order can change. As long as the
  receiver takes no notice at all, all of them wait. A round counts against a notice
  only when the receiver took another notice since the round before. After ten of
  these rounds the notice is lost: about half an hour at least.
- **The receiver gives another answer.** The notice is lost at once. So answer 400 to a
  notice that you cannot use.

Notices are also lost when the queue is full, or when `yggd` stops while they wait. The
log names each lost notice, and `health` says how many are lost and how many wait.

The lines of `kind: log` have the target `notice`. They are in the log at every
level, unless your own filter names `notice`.

## `workers`

An interval of 0 turns that worker off.

| Field | Default | Meaning |
|---|---|---|
| `enabled` | `true` | `false` makes a gateway without workers. It still takes signed webhooks, also for the WASM connectors, so it needs `connect.packages`. |
| `pipeline_seconds` | from the policy | Time between two passes of the pipeline. Without it, `settings.batch.window_minutes` of the policy counts. |
| `idle_seconds` | 5 | The same, when that policy value is 0. |
| `review_seconds` | 30 | Time between two passes of the merge bot. A gateway looks for merged changes in this interval. |
| `upkeep_seconds` | 3600 | Time between two upkeep runs. |
| `redteam_seconds` | 604800 | Time between two runs of the red team (7 days). |
| `flush_seconds` | 10 | Time between two writes of the memory store to its file. |
| `shutdown_seconds` | 25 | The longest time of a stop. Your supervisor must wait longer than that. |

## `connect`

Sources that bring events in: [connector-sdk.md](connector-sdk.md). Which WASM
connectors are allowed is policy (`config/connectors.yaml` in the tree repository).

| Field | Default | Meaning |
|---|---|---|
| `packages` | `packages`, next to the config file | The folder with the package files (`*.wasm`). |
| `secrets.env_prefix` | `YGG_SECRET_` | The secret `NAME` of a connector is in the variable `<prefix>NAME`. |
| `secrets.dir` | none | A folder with one file for each secret. It is asked first. |
| `webhooks` | none | Sources that send to `/ingest/<source>`: `source`, `secret_env` (a name, or a list of one or two), `team`, `kind`, `people`, `max_body_bytes`, `max_events`, `window_seconds`. |
| `folders` | none | Drop folders: `source`, `path`, `kind`, `team`, `people`, `settle_seconds`, `poll_seconds`, `max_file_bytes`, `max_events`, `on_success`, `keep_days` (30), `charset`. |
| `mcp` | none | MCP servers that are read like a connector: `source`, `url`, `token_env` (the variable with the bearer token), `tool`, `arguments`, `items`, `next`, `fields` (`id`, `time`, `content`, `title`, `people`, `lang`, `team`, `link`), `kind`, `team`, `people`, `since`, `poll_seconds`, `max_pages`, `timeout_seconds`, `max_response_bytes`. [How it works](connector-sdk.md#use-an-mcp-server-that-exists). |
| `limits` | see the example | Limits for one call into a WASM connector: `fuel`, `timeout`, `memory_bytes`, `max_events`, `max_requests` and more. |
| `runner` | see the example | How the connectors run: `max_parallel`, `max_batches`, `max_backoff`, `webhook_per_minute` and more. |
| `allow_http_loopback` | `false` | Lets connectors use plain HTTP to this machine. For tests only. |

[`crates/ygg-connect/connect.example.yaml`](../crates/ygg-connect/connect.example.yaml)
shows every field.

## `log`

| Field | Default | Meaning |
|---|---|---|
| `format` | `text` | `text` or `json`. |
| `level` | `info,rmcp=warn` | A filter, for example `info,ygg_engine=debug`. The variable `RUST_LOG` wins. When `RUST_LOG` is not a valid filter, there is a warning and `level` counts. |

## Environment variables

Besides the names that you choose for your secrets:

| Variable | Meaning |
|---|---|
| `RUST_LOG` | the log filter |
| `SSL_CERT_FILE` | a file with the certificate authorities to trust. It takes the place of the list of the system. So for an authority of your own, put the public ones into the file too. |
| `HTTPS_PROXY`, `HTTP_PROXY`, `ALL_PROXY`, `NO_PROXY` | the proxy for all HTTP calls, also those to the forge. Put your own servers into `NO_PROXY`. A model with `self_hosted: true` is always asked directly. |
