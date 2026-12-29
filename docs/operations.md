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

`serve` stops with one clear line when a setting is wrong or a server refuses the
login. It never shows a secret.

When a server is away at the start, for example because the machine has just
booted, `serve` tries again for five minutes. The log has one warning with the
reason for each try. After that `serve` ends with an error. The other commands do
not wait.

An example for systemd:

```ini
[Unit]
Wants=network-online.target
After=network-online.target
StartLimitIntervalSec=0

[Service]
User=yggd
EnvironmentFile=/etc/yggd/secrets.env
ExecStart=/usr/local/bin/yggd serve --config /etc/yggd/config.yaml
Restart=on-failure
RestartSec=5
TimeoutStopSec=40

[Install]
WantedBy=multi-user.target
```

`StartLimitIntervalSec=0` belongs to `RestartSec`: without it, systemd gives up
after five starts in a short time, and yggd stays down until a person looks.

`TimeoutStopSec` (or `terminationGracePeriodSeconds`, or `stop_grace_period`)
must be longer than `workers.shutdown_seconds`. A normal stop refuses new
connections at once. The running calls get their answers, the workers finish
their pass, and the leases go back, so that another process goes on at once. What
needs longer than `workers.shutdown_seconds` is cut.

## TLS and the reverse proxy

`yggd` speaks plain HTTP. Put a reverse proxy in front of it that ends TLS.

- Set `public_url` to the address that people use, and put its host name into
  `allowed_hosts`. `/mcp` refuses every other `Host` header. So the proxy must pass
  the header on.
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
| `/healthz` | none. Says that the process runs, and which commit of the main branch it has loaded. |
| `/.well-known/oauth-protected-resource` | none. Tells MCP clients where to sign in. |
| `/ingest/<source>` | a signature: [connector-sdk.md](connector-sdk.md) |
| `/connectors/<name>/webhook` | the connector checks it |

## Sign-in

**People** use single sign-on with OpenID Connect. Set `auth.oidc` to your
provider. The groups in the token decide who is an admin
(`admin_groups`) and who may stop everything (`emergency_groups`). You can change
the keys of the provider at any time: yggd fetches them again without a restart.

An AI tool that calls `/mcp` without a token is told where to sign in. It asks your
provider for a token, opens the browser for the person, and sends the token with each
call. yggd only checks this token. So the provider must do three things:

- **Know the AI tool.** Let the tools register themselves (dynamic client
  registration), or register a client for each tool and give the tool its id.
- **Give access tokens that yggd can check:** signed JWTs (RSA, an elliptic curve or
  Ed25519) with `iss`, `aud`, `exp`, the id of the person and the groups. Some
  providers, for example Gitea, give access tokens that only they can use. yggd refuses
  such a token, and the answer says what is missing.
- **Write the value of `auth.oidc.audience` into `aud`.** The tools ask for a token for
  `<public_url>/mcp`. Some providers write this address, others the id of the client.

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
  `pg_trgm`, which comes with PostgreSQL. It is as fast for languages with spaces
  between the words. Texts in Chinese, Japanese, Korean or Thai need PGroonga:
  without it, such a search reads all cards. PGroonga has the PostgreSQL license. The
  library that it needs, Groonga, has the LGPL 2.1. Both run only inside your
  database server.
- The user must be able to make the schema and the extensions. If it may not,
  let an admin make them before the first start. With PGroonga, the log then shows
  the SQL that an admin must run once, to keep readers away from the text.
- `yggd` also makes the role `ygg_reader` on the database server, without a login, and
  gives it to nobody. Who gets it can read the text of all merged cards directly in
  the database, except hidden ones and those in quarantine. No limit counts there,
  and nothing is in the audit log. When `yggd` may not make roles, the log has a
  warning, and all else works.
- `max_connections` counts for each process.
- Turn on TLS when the database is on another machine: `?sslmode=verify-full`.
- The database holds the plain text of all cards and sources. Encrypt its disk
  and its backups.

All search vectors come from one embedding model. With another model in the config,
`yggd` does not start before you run a job. See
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
- You can push to an open pull request, or open one by hand. The merge bot reads all
  of it and merges only the commits that it has looked at. When somebody pushes in the
  last moment, it looks again.
- Symbolic links are not allowed. A pull request with one is closed. On the main
  branch a link in place of a file stops the sync with an error, until the file is
  back.
- A pull request with more than 1,000 commits, or one that took in the main branch
  many times, is not merged as it is. Yggdrasil makes the change again on the newest
  main branch.
- When the answer of the forge is lost, a branch without a pull request can stay
  there. You can delete it.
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

A gateway loads the WASM connectors that have a webhook at its start and after each
change of the allowlist. So it needs the packages folder too.

A process that has no good policy, or that cannot read the newest one, starts no
connector, and it leaves the state of the connectors alone. The others go on.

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
yggd job reembed  --config config.yaml   # new search vectors after a change of the embedding model
```

Each prints a report as JSON. All of them refuse a store that belongs to another
repository. Never put `--take-over` (see [Backup](#backup)) into cron: this flag
turns that check off.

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
| `discard_too_late` | somebody discarded a held card, but it was merged, for example by hand in the forge. `request_deletion` takes a whole card out. One of the people of an event or an admin can take out all that it gave, with `off_the_record` |
| `draft` | new cards name this person, and they wait for some hours before the merge (`drafts.wait_hours`) |
| `merged` | a change merged at a level that tells somebody (L1 and higher by default) |
| `escalation` | a pull request moved to a higher level, or waits too long at the highest one, or nobody can review it |
| `flagged` | somebody reported a problem with a card |
| `proposal_expired` | nobody decided a proposal in time, and the change that ends it has merged |
| `off_the_record_refused` | a reviewer kept cards that somebody wanted out |
| `audit_failed` | the second check of a merge found a mistake. `cards` names the cards that go into quarantine |
| `bulk_read` | somebody read more cards than the limit of a day |
| `many_writes` | somebody wrote more often than the limit of a minute. One notice a day for each person. Maybe a program is in a loop |
| `pipeline_stuck` | events fail again and again |
| `model_silent` | a reviewer, the auditor or the decision model gives no usable answer again and again. One notice an hour for each of them |
| `worker_failing` | a background worker fails for 5 minutes or more, for example because a server is away |
| `worker_works_again` | the end of `worker_failing` |
| `source_failing` | a connector, MCP source or drop folder has failed for an hour, a connector is refused, or a webhook (also the one of a connector) has only refused calls for an hour: maybe a token or a secret changed |
| `source_works_again` | the end of `source_failing`. For a drop folder: no file in it gives trouble any more, for example a recording that waits for its model |
| `file_failed` | a drop folder cannot use a file. It is in `failed/`. The notice says what is wrong, not what is in the file. One notice an hour stands for all files |
| `missing_content` | the main branch has cards without a text in the store |
| `change_dropped` | a change that a person asked for does not fit the main branch any more; ask for it again |
| `quarantine_refused` | the pull request of a quarantine was closed, so the card is shown again |
| `cards_removed` | cards left the main branch without a deletion, for example by hand |
| `misplaced_files` | somebody moved or copied the folder of a node by hand, or removed a top-level node that still has cards. `health` says where the files belong |
| `policy_broken` | the main branch has a policy file that is not valid. The notice comes once for each new commit, and it can come again after a restart, but not every day. `health` shows the problem until it is repaired |
| `changed_content` | the text of a card was changed in the database, so nobody can read the card now |
| `redteam` | attack texts got past the checks |
| `emergency_stop` | somebody turned a switch |

A notice names the item in `detail`: a hold, a card, an event or a pull request. It
does not quote its text, because nobody can take a notice back. `flagged` and
`emergency_stop` also hold the reason that a person typed. The tools show the
text to the people who may read it. Only a webhook gets `detail`. The log shows
`kind`, `to` and `title`.

A webhook notice is a JSON body `{id, at, kind, to, title, detail}`. It is signed
in the same way as `/ingest`: `X-Ygg-Signature` is `v1=` and the HMAC-SHA256 of
`X-Ygg-Timestamp`, a dot and the body. A receiver can turn it into a chat
message or a mail. After a crash the same notice can come again, with another
`id`. Notices wait while the receiver is away, but only in memory: when `yggd` ends
in that time, they are lost. See [Configuration](configuration.md#notifier).

**When a model has trouble with one text**, the upkeep goes on with the others. This
node, or this pair of cards, waits 30 minutes, then twice as long each time, up to one
day. The first run after that tries it again. By default there is one run an hour
(`workers.upkeep_seconds`). `health` shows the error (`upkeep.models`).

**Logs** go to standard error, as text or JSON. `yggd` writes no card text and no
secrets into them. A connector can write its own lines there, and only its secrets are
cut out of them. The level `trace` is different: a library then writes whole questions
and answers into the log. Do not use it with real data.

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
because the store knows a newer commit. The same happens when `forge` or `store` in
the config names the wrong one, so look at that first. If this repository is
right, say so once by hand:

```sh
yggd job sync --take-over --config config.yaml
```

The cards that are not in this repository then leave the store, as above.

**The word index of PGroonga** is not in the WAL of PostgreSQL. After a restore
from WAL, a failover to a standby or a power loss it can miss texts, and then the
search by words does not find them. The compose files switch on the crash-safe way
of PGroonga, which repairs the index after a crash. On your own server set the same
two options:

```
shared_preload_libraries = 'pgroonga_crash_safer'
pgroonga.enable_crash_safe = on
```

After a restore or a failover, make the index again. That takes a minute or two
with 300,000 cards:

```sql
reindex index ygg_card_versions_pgroonga;
```

With `schema` in the config, write this name before the one of the index:
`yggdrasil.ygg_card_versions_pgroonga`.

yggd also looks at every start: it searches for the 30 newest texts and for 70
others. When one is missing, it makes the index again and says so in the log. An
index that misses only a few old texts can stay unnoticed. A restore with `pg_dump`
needs none of this, because it makes all indexes new. `pg_trgm` has no such problem.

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

When the new version needs another index for the word search, the first start makes
it. With 300,000 cards that takes about a minute. The log says so.

## Change the embedding model

Search vectors of two models do not fit together. So after a change, every card
needs a new vector. `yggd job reembed` does that:

1. Make a [backup](#backup).
2. Put the new model into the config of every `yggd` process. When you wrote
   thresholds for the old model, look at them too: `duplicate_threshold` and
   `relevance_floor` in [Models](models.md#openai-compatible), and
   `dedup.similarity_threshold` in the [policy](policy.md).
3. Stop all `yggd` processes.
4. Run `yggd job reembed --config config.yaml`.
5. Start the processes again.

With the Docker stack, steps 3 to 5 are:

```sh
docker compose stop yggd
docker compose run --rm yggd job reembed --config /etc/yggd/config.yaml
docker compose up -d --force-recreate yggd
```

The job first asks the new model for one vector. When that fails, nothing changes.
Then it takes all old vectors away, and makes new ones from the texts in the
store. In the end it prints a report:

```json
{
  "model": "openai-compatible/new-model (dim 1024)",
  "before": "openai-compatible/old-model (dim 768)",
  "made": 1234,
  "refused": 0,
  "left": 0
}
```

`refused` counts texts that the model cannot read. The search finds them by words
only. It also counts texts that somebody changed in the database: nobody gets those
until you repair them. The audit log has an entry for each text: `error.embed` or
`error.changed_content`.

Often such a text is too long for the server, or the server needs more time for it.
Set `max_input_chars` or a longer `timeout_secs` in the config, and run the job
again. Each run tries the refused texts again.

Some model servers do not say that a text is too long. They fail with it, and work
with all others. Then the job makes the other vectors, and ends with an error that
names some of these texts. With ten or more of them it ends before all others are done:
run it again. `yggd serve` tries such a text 30 times, about once a
minute. After that the text counts as refused. All other texts get their vectors
first, but the events wait until each text has a vector or counts as refused. One
pass tries ten such texts at most, so 100 of them need about five hours. It takes
longer when a text takes the server down, because that ends the pass. Set
`max_input_chars` before you start, then no text is too long.

A new decision does not wait that long. After three tries it becomes a card that the
search finds by words, also when its text takes the model server down.

**How long it takes.** The switch itself takes seconds. Then the job sends 64 texts
at a time to the model. So 10,000 cards are about 160 requests. How long one takes
depends on your model. PostgreSQL needs some milliseconds more for each card. When
the model does not read 64 texts in `timeout_secs`, it gets them one by one, and that
takes longer: set a smaller `batch_size`.

**You do not have to wait for the end.** With PostgreSQL, start the processes when
the log of the job says `the store has a new embedding model`. Reading works then.
The search finds cards without a vector by words only. New events wait in the queue
until all cards have their vectors, and pull requests with new cards can wait too:
else a repeat becomes a second card. `health` says how many texts are still
without a vector. With local files, only one process can run, so wait for the job.

**You can stop the job.** What it made stays. Run it again, or start `yggd serve`:
its pipeline makes the missing vectors before it reads events.

`yggd` helps when you forget a step:

- A process does not start when its config names another model than the store: the new
  one before the job has run, or the old one after it. The error names both. When the
  store has no cards yet, it takes the model of the config at once.
- `yggd dev` and `yggd stdio` with local files need no job. They ask the new model for
  one vector. When it answers, they forget the old vectors and make new ones. With
  PostgreSQL they do not start, as `yggd serve`: other people use the same store.
- A process that still runs with the old model puts no vectors into the store. Its
  pipeline stops with an error that tells you to restart it, and the events stay in
  the queue. Until then it searches by words only.

To go back to the old model, do the same steps again. The same model on another
server is no change, when its name in the config stays the same.

Never start with an empty schema on the same repository, and never send old events
again to get new vectors:

- The text of the cards is only in the old schema. Without it, nobody can read
  them.
- Only the old schema knows which events are off the record, and from which events
  somebody deleted a card. The texts that people wanted out would come back.
- What people logged with a tool does not come again.

## When something is wrong

| You see | Do this |
|---|---|
| Wrong or dangerous things get merged | `emergency_stop` with `merge` or `all`. Then look at `audit_log`. |
| One card is wrong | `quarantine` hides it at once. `propose_update` corrects it. |
| Nothing merges | `health`: is a switch on? Do reviews wait for a person? Does the model answer? |
| New decisions do not show up | By default the pipeline runs once an hour (`batch.window_minutes`). Then `health` and `ygg_queue_depth`. An event that fails waits 30 seconds, then twice as long each time, up to an hour. The first run after that tries it again, so by default that is about one try an hour. |
| HTTP 403 for everyone after a change of the proxy | `allowed_hosts` and the `Host` header |
| A connector is `refused` | its `last_error` in `health` says why |
| The store and the main branch do not match | `yggd job sync`. It compares the store with every file of the main branch. |
| `health` names files in the wrong folder | Move them in the forge to the place that it names, and merge that by hand: the merge bot takes no change that moves files. Until then their cards can be read, and new cards come in, but changes of their cards wait. When it says that there is no such node, a top-level node is gone and still has cards: bring its file `node.yaml` back in the same way. |
| `health` names nodes that are gone, but still have cards | Somebody merged two changes by hand that do not fit together: one removed the node, and the other one brought a card into it. The cards can still be read. The next upkeep opens a pull request that brings the node back. Until that is merged, changes of its cards wait. When you do not want the node back, refuse this pull request, move the lines of its cards into the `cards.jsonl` of another node in the forge, and merge that by hand. |
| `health` names nodes in a node that does not exist | Somebody merged by hand, for example two changes that do not fit together. These nodes count as top-level nodes, and all goes on. Policy rules for the top-level node that they were in still count for them. Write another parent into their files in the forge, move the files into the folder of the new top-level node, and merge that by hand. |
| The log and the notice `worker_failing` say that a file on the main branch cannot be read | Repair the file in the forge, and merge that by hand. Until then nothing new from the main branch reaches the store, and nothing merges. |
| `health` says that texts have no search vector | The embedding model has changed, and the pipeline makes the vectors. When the number does not go down, look for errors of the `embedder` in the log, and look if `emergency_stop` holds `ingest`. |
| `health` says that the embedding model does not read some texts | Set `max_input_chars` or a longer `timeout_secs` for the `embedder`: see [Models](models.md#openai-compatible). Then run `yggd job reembed`. It tries them again. |
| `health` names cards whose text does not fit its hash | Somebody changed the database by hand. Find out who. Restore the rows of these cards in `ygg_card_versions` from a backup, with null as `embedding`, so that they get new search vectors. Or delete the cards with `request_deletion`. |

## How big, how fast

Measured on one machine with 4 cores that was busy with other work. Your numbers
will be different: measure them with `deploy/smoke_test.py` on a test installation,
because it writes a card. `find` and `search` also wait for your embedding model. The
target for the database alone is 200 ms: look at it with `--search-ms 200` and the
built-in embedder.

- One call into a connector can use 256 MiB of memory. Four polls run at a time, and
  four webhook calls for each connector. In the worst case, plan 1 GB for the polls and
  1 GB for each connector with a webhook.
- The models need the most. See [models.md](models.md).

### Word search in PostgreSQL

The goal of the design is 0.2 seconds. Measured on the same machine without other
work, with 132 questions of 1 to 32 words and cards of 640 characters:

| Cards | half of the searches take at most | 95 of 100 searches take at most |
|---|---|---|
| 5,000 | 0.09 seconds | 0.12 seconds |
| 30,000 | 0.11 seconds | 0.15 seconds |
| 300,000 | 0.13 seconds | 0.23 seconds |

These are the numbers with PGroonga. With `pg_trgm` they are a little lower: with
300,000 cards 95 of 100 searches take at most 0.19 seconds. So with that many cards
and PGroonga, some long questions miss the goal. The slowest one took 0.35 seconds.

A small store looks at every card that has a word of the question. For a question of
12 words that takes too long from about 5,000 cards on, for one of five words from
about 9,000. A larger store looks only at the most promising cards:

- It finds every card with a rare word of the question, and nearly every one with
  many of its words.
- It can miss a card that has only some frequent words of the question. Of the ten
  best cards of a complete search it finds 9 with 30,000 cards, and 8 with 300,000.
  `find` also searches by meaning and in the tree, so it can still find such a card.
- A word that is in more than half of the cards finds nothing when the question has
  other words. So a search can give fewer cards than you asked for.
- Only the first 64 characters of a word count, for example of a pasted hash.
- Only the first 64 different words of a question count. A question that long takes
  0.14 seconds with 30,000 cards. With 300,000 cards it takes 0.25 seconds, and
  sometimes 0.4.
- Without PGroonga, a question in Chinese, Japanese, Korean or Thai reads all cards.
  With 38,000 cards that takes 0.35 seconds, and with twice as many twice as long.
  With PGroonga it takes 0.06 seconds.
