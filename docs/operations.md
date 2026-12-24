# Operations

This page is for the people who run Yggdrasil. For a first try see the
[quickstart](quickstart.md). Every config field is in
[configuration.md](configuration.md).

## What runs

`yggd` is one program. It needs three more parts, and each can be a local file
or a server:

| Part | For a trial | For real use |
|---|---|---|
| content store | memory, with a snapshot file | PostgreSQL with pgvector |
| event queue | a log file | NATS with JetStream |
| Git forge | a local Git repository | Gitea, Forgejo or GitHub |

The local parts belong to one process on one machine. If the machine loses
power, the memory store can lose the last few seconds. So use the servers for
anything that you want to keep.

Each deployment needs a database schema, a NATS server or account, and a
repository of its own. Never point two deployments at the same one.

## First start

```sh
yggd check --config config.yaml                        # reads the config, calls nothing
yggd init  --config config.yaml --organization "Acme"  # the first commit, once
yggd serve --config config.yaml
```

`init` needs an empty repository. It writes the top level of the tree and the
policy files. To start with your own, use `--seed` and `--policy-dir`.

A seed file is a list of nodes. Yggdrasil never renames or removes them, and it
does not write their summaries. It makes the nodes below them itself. A node
without `parent` is a top level. An `id` has only small letters, digits and `-`:

```yaml
- id: engineering
  title: Engineering
  summary: How we build and run our services.
- id: payments
  parent: engineering
  title: Payments
  summary: The payment API, its limits and its partners.
```

`serve` stops with one clear line when a part is missing or refuses the login.
It never shows a secret.

An example for systemd:

```ini
[Service]
User=yggd
EnvironmentFile=/etc/yggd/secrets.env
ExecStart=/usr/local/bin/yggd serve --config /etc/yggd/config.yaml
Restart=on-failure
TimeoutStopSec=40
```

`TimeoutStopSec` (or `terminationGracePeriodSeconds`, or `stop_grace_period`)
must be longer than `workers.shutdown_seconds`. A normal stop finishes the
current work and gives the leases back, so that another process goes on at once.

## TLS and the reverse proxy

`yggd` speaks plain HTTP. Put a reverse proxy in front of it that ends TLS.

- Set `public_url` to the address that people use, and put its host name into
  `allowed_hosts`. The gateway refuses every other `Host` header. So the proxy
  must pass the header on.
- Allow request bodies of 5 MB.
- Limit the rate for `/ingest/` and `/connectors/`. These two addresses have no
  sign-in. They check a signature, but only after they have read the body.
- Do not open `/metrics` to the internet. It needs an admin token, but nobody
  outside has to know it.

```nginx
location / {
    proxy_pass http://127.0.0.1:7878;
    proxy_set_header Host $host;
    client_max_body_size 5m;
    proxy_read_timeout 120s;
}
```

| Address | Sign-in |
|---|---|
| `/mcp` | a token or single sign-on |
| `/metrics` | the same, with the permission `admin` |
| `/healthz` | none. Says only that the process runs. |
| `/.well-known/oauth-protected-resource` | none. Tells MCP clients where to sign in. |
| `/ingest/<source>` | a signature: [connector-sdk.md](connector-sdk.md) |
| `/connectors/<name>/webhook` | the connector checks it |

## Sign-in

**People** use single sign-on with OpenID Connect. Set `auth.oidc` to your
provider. The groups in the token decide who is an admin
(`admin_groups`) and who may stop everything (`emergency_groups`). You can change
the keys of the provider at any time: yggd fetches them again without a restart.

**Services** use tokens that you make yourself. The config holds only the hash:

```sh
TOKEN=$(openssl rand -hex 32)
printf '%s' "$TOKEN" | yggd token-hash
```

To change a token without a gap: add the new hash, restart, change the
service, remove the old hash, restart. The same way works for every secret
that has two variables (`secret_env` of a webhook source).

A change of the config or of a secret needs a restart. A change of the policy
does not.

## PostgreSQL

- Version 16 or newer, with the extension pgvector.
- PGroonga gives fast word search in every language. Without it, yggd uses
  `pg_trgm`, which comes with PostgreSQL. Texts in Chinese, Japanese or Korean
  need PGroonga for good results. PGroonga has the PostgreSQL license. The
  library that it needs, Groonga, has the LGPL 2.1. Both run only inside your
  database server.
- The user must be able to make the schema and the extensions. If it may not,
  let an admin make them before the first start. The log then shows the SQL that
  an admin must run once, to keep readers away from the text.
- `max_connections` counts for each process.
- Turn on TLS when the database is on another machine: `?sslmode=verify-full`.
- The database holds the plain text of all cards and sources. Encrypt its disk
  and its backups.

The length of the search vectors is fixed at the first start. For an embedding
model with another length, use a new schema. See
[Change the embedding model](#change-the-embedding-model).

## NATS

- Turn on JetStream, and give it a disk.
- Set `max_payload: 8MB`. The default is 1 MB, and a long transcript is larger.
- Set `sync_interval: always`, or use three servers and `replicas: 3`. By default
  NATS writes to the disk every two minutes, and a power failure loses the newest
  events.
- `deploy/nats/nats.conf` is a small example.

An event stays in the queue until its pull request exists.

## The Git forge

- Make one service account and one private repository for it. Nobody else needs
  to push to it. `health` and the log warn when the repository is public.
- **Gitea and Forgejo:** the token needs `write:repository` and `write:issue`.
- **GitHub:** a fine-grained token for this one repository with "contents" and
  "pull requests" (read and write).
- Do not put a branch protection on the main branch that stops the service
  account.
- The review happens in Yggdrasil. An approval that somebody clicks in the forge
  does not count. When people must review, add `human:<group>` to a level. They
  answer with the tool `approve_change`.
- Let only the service account merge. A merge by hand in the forge skips the
  review, and Yggdrasil takes over what is on the main branch.
- Leave merge commits on. Yggdrasil merges with a merge commit.

GitHub allows 5000 requests in an hour. The merge bot needs about 3 in each pass
and 5 more for each open pull request. With the default of 30 seconds this is
enough for about 7 open pull requests at a time. For more, set
`workers.review_seconds` to 120 or higher.

## More than one process

When all three parts are servers, you can run several processes. They share the
work through the queue and through leases in the database: only one of them
merges at a time, and only one reads a source. Give all of them the same config
(only `listen` and `workers` can differ).

A common split:

- two or more gateways with `workers.enabled: false`. They answer people and take
  signed webhooks.
- one or two processes with workers. They also poll the connectors, call the MCP
  sources and read the drop folders.

When a process is killed, its leases end after five minutes. Until then no
other process merges. After a normal stop there is no wait.

`yggd job sync` reads every file of the main branch. With a big tree that can take
some minutes, and merges wait until it is done.

A process can also stand still, for example when its machine is paused. After
five minutes another process does its work. When the first one goes on, it looks
before each write if that happened, and stops its pass. When the pause comes
right between this look and a write, this one write still happens, and it is too
late. Then the next pass compares the store with every file of the main branch
and repairs it.

Without workers in the server you can run each pass by hand or from cron:

```sh
yggd job pipeline --config config.yaml   # events become pull requests
yggd job review   --config config.yaml   # the merge bot
yggd job upkeep   --config config.yaml   # tree, summaries, duplicates, cleanup
yggd job redteam  --config config.yaml   # attack texts against the checks
yggd job sync     --config config.yaml   # the store follows the main branch
yggd job connect  --config config.yaml   # one look at the connectors, MCP sources and drop folders
```

Each prints a report as JSON.

## Watch it

**The tool `health`** (permission `admin`) shows everything in one answer: the
queue, open pull requests, held items, connectors, model use, setup problems and
the newest errors. Let an agent ask it once a day.

**`/metrics`** has the numbers for Prometheus:

| Metric | Look at it when |
|---|---|
| `ygg_queue_depth` | it grows for hours: the models or the forge do not keep up |
| `ygg_open_changes{level}` | it grows: reviews wait for people, or a model does not answer |
| `ygg_holds` | it grows: owners do not answer |
| `ygg_stopped{switch}` | it is there: somebody pulled the emergency stop |
| `ygg_setup_warnings` | it is more than 0: ask `health` |
| `ygg_model_calls{slot}`, `ygg_model_tokens{slot,kind}` | cost. The kinds are `input`, `cached_input` (a part of `input`) and `output` |
| `ygg_cards`, `ygg_nodes` | size |

Model numbers count from the start of the process, and each process counts its
own calls.

**Notices** go to the log, or to a webhook that you choose (`notifier`). Each one
names its receiver: a team, a person or `admin`.

| Kind | Meaning |
|---|---|
| `hold` | an item waits for the decision of its owner |
| `hold_reminder` | a held item is deleted soon, and nobody decided yet |
| `hold_expired` | a held item was deleted, because nobody decided |
| `draft` | new cards name this person, and they wait for some hours before the merge (`drafts.wait_hours`) |
| `merged` | a change merged at a level that tells somebody (L1 and higher by default) |
| `escalation` | a pull request moved to a higher level, or waits too long at the highest one |
| `flagged` | somebody reported a problem with a card |
| `proposal_expired` | nobody decided a proposal in time |
| `off_the_record_refused` | a reviewer kept cards that somebody wanted out |
| `audit_failed` | the second check of a merge found a mistake |
| `bulk_read` | somebody read more cards than the limit of a day |
| `pipeline_stuck` | events fail again and again |
| `worker_failing` | a background worker fails for 5 minutes or more, for example because a server is away |
| `worker_works_again` | the end of `worker_failing` |
| `source_failing` | a connector, MCP source or drop folder has failed for an hour, a connector is refused, or a webhook has only refused calls for an hour: maybe a token or a secret changed |
| `source_works_again` | the end of `source_failing` |
| `file_failed` | a drop folder cannot use a file. It is in `failed/`. One notice an hour stands for all files |
| `missing_content` | the main branch has cards without a text in the store |
| `change_dropped` | a change that a person asked for does not fit the main branch any more; ask for it again |
| `quarantine_refused` | the pull request of a quarantine was closed, so the card is shown again |
| `cards_removed` | cards left the main branch without a deletion, for example by hand |
| `misplaced_files` | somebody moved or copied the folder of a node by hand. `health` says where the files belong |
| `policy_broken` | the main branch has a policy file that is not valid |
| `changed_content` | the text of a card was changed in the database, so nobody can read the card now |
| `redteam` | attack texts got past the checks |
| `emergency_stop` | somebody turned a switch |

A notice names the item: a hold, a card, an event or a pull request. It does not
quote its text, because nobody can take a notice back. `flagged` and
`emergency_stop` also hold the reason that a person typed. The tools show the
text to the people who may read it.

A webhook notice is a JSON body `{id, at, kind, to, title, detail}`. It is signed
in the same way as `/ingest`: `X-Ygg-Signature` is `v1=` and the HMAC-SHA256 of
`X-Ygg-Timestamp`, a dot and the body. A receiver can turn it into a chat
message or a mail. After a crash the same notice can come again, with another
`id`. A notice that waited for the webhook in the moment of the crash is lost.

**When a model has trouble with one text**, the upkeep goes on with the others. It
tries this node, or this pair of cards, again after 30 minutes, then after twice as
long each time, up to one day. `health` shows the error (`upkeep.models`).

**Logs** go to standard error, as text or JSON. They hold no card text and no
secrets.

## Backup

| What | How | Why |
|---|---|---|
| PostgreSQL | your normal backup (`pg_dump` or WAL) | the text of all cards and sources, the audit log |
| the tree repository | a mirror clone | the tree, the pointers, the policy |
| the config and the secrets | your secret store | |
| NATS | not needed | it holds only events that wait |

The database and the repository can come from different times. After a restore
run `yggd job sync`. The store then follows the main branch:

- A card that is in Git but has no text in the database is reported
  (`missing_content`) with its id. Its text is lost, unless a newer backup has it.
- A card that is in the database but not in Git is not shown. Its text and the
  text of its sources are deleted after `retention.staged_gc_hours`, unless the
  card comes back in Git before that. The admins get a notice (`cards_removed`).

If you restore the *repository* from an old backup, yggd stops at the start,
because the store knows a newer commit. Run `yggd job sync` once to say that this
is right.

A deletion is not in your old backups. Delete there too, or keep backups for a
short time. After a restore, the store deletes again what Git says is deleted,
with the text of its sources. But it does not know any more which events were
taken off the record since the backup. So take them off the record again. The
pull requests `Take ... off the record` name some of them. The others are written
down nowhere else: ask your people.

## Update yggd

Stop, replace the program, start. The database schema updates itself at the
start. Make a backup first: an older program cannot use a newer schema. With
several processes, stop all of them first.

## Change the embedding model

Search vectors of two models do not fit together. After a change, old cards are
found by words only, and duplicates of old cards are found less well. There is no
tool yet that makes the vectors again. So choose the model before you have many
cards. If you must change it, start with a new database schema and send the
sources again.

## When something is wrong

| You see | Do this |
|---|---|
| Wrong or dangerous things get merged | `emergency_stop` with `merge` or `all`. Then look at `audit_log`. |
| One card is wrong | `quarantine` hides it at once. `propose_update` corrects it. |
| Nothing merges | `health`: is a switch on? Do reviews wait for a person? Does the model answer? |
| New decisions do not show up | By default the pipeline runs once an hour (`batch.window_minutes`). Then `health` and `ygg_queue_depth`. |
| HTTP 403 for everyone after a change of the proxy | `allowed_hosts` and the `Host` header |
| A connector is `refused` | its `last_error` in `health` says why |
| The store and the main branch do not match | `yggd job sync`. It compares the store with every file of the main branch. |
| `health` names files in the wrong folder | Move them in the forge to the place that it names. Until then their cards can be read, and new cards come in, but changes of their cards wait. |
| `health` names cards whose text does not fit its hash | Somebody changed the database by hand. Find out who. Restore the rows of these cards in `ygg_card_versions` from a backup, or delete the cards with `request_deletion`. |

## How big, how fast

Measured on one machine with 4 cores that was busy with other work. Your numbers
will be different: measure them with `deploy/smoke_test.py`.

- Word search with PostgreSQL and 30,000 cards: 0.6 seconds for a question of 13
  words. The goal of the design is 0.2 seconds.
- A connector can use 256 MiB of memory, and four run at a time. Plan 2 GB for
  them in the worst case.
- The models need the most. See [models.md](models.md).
