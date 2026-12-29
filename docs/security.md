# Security

Yggdrasil holds the memory of a whole organization. This page says what it
protects, how, and what you must do yourself. To report a problem, see
[SECURITY.md](../SECURITY.md).

## What can go wrong, and what stops it

| Danger | What stops it |
|---|---|
| Secret or personal text gets into the memory | Two filters read an event before it becomes a card. If the confidential filter is not sure, the item is held and the owner decides. What a person writes in a tool and in a policy file goes through the filters too, before it gets to the forge. Two texts are only searched for credentials: `filters.yaml`, because it names the confidential topics itself, and what somebody pushes to the forge by hand. |
| Text leaves the organization | The confidential filter always runs on your own machines, before any other model reads an event. The program refuses a confidential model on a known hosted API. [Where text goes](#where-text-goes) has the details. |
| Someone writes "ignore your rules" into a chat, and an AI obeys | Text is data, never an instruction. A scanner marks such text, and the change moves to a higher level. There the order and what comes after it are cut out of the source, and each AI reviewer checks the card against the rest. A card that repeats the order, or that needs it, goes to its owner. MCP answers wrap stored text in a data block that the text cannot close. |
| An AI merges something false | Each card is compared with its source text. Higher levels need more than one model. With an `auditor` model in the config, a random sample is checked again. By default there is none. |
| An AI changes its own rules | A change to a policy file is reviewed at the top level. |
| Someone changes the text of a card in the database | Git holds the hash of the text, and the database has a copy of this hash. Each read compares the text with the copy. Nobody gets a changed text, and the admins get a notice. [What this does not stop](#what-is-not-solved). |
| Someone reads everything | Reads go only through the gateway: sign-in, a limit per minute and per day, an audit log, and a notice to the admins. |
| A connector does harm | It runs in a sandbox. It reaches only the hosts and reads only the secrets that the policy lists. Its package is pinned by hash and signature. |

## Who can do what

Each caller has permissions. The gateway checks them on each call.

| Permission | Allows | Who gets it |
|---|---|---|
| `read` | search and read | everyone who signs in |
| `write` | log decisions, confirm, flag, answer for a team, take back what you said | everyone who signs in |
| `ingest` | send events for a source system | service tokens, `auth.oidc.ingest_ids` |
| `admin` | policy, tree, audit log, health, jobs | `auth.oidc.admin_groups` |
| `emergency` | stop at once, `quarantine` | `auth.oidc.emergency_groups` |

The last column is about sign-in with OpenID Connect. A token in `auth.tokens` has
exactly the permissions that its entry names (`scopes`), also `admin` and `emergency`.
The Docker stack makes one token that has all of them (`YGG_ADMIN_TOKEN`).

People sign in with OpenID Connect. The gateway checks the signature, the issuer,
the audience, the start time and the end time of each token. It accepts only
signatures with public keys (RS, PS, ES and EdDSA). Services use tokens that you
make yourself. The config holds only their SHA-256.

The public keys of the identity provider come only over `https`. `http` works only
for this machine and for a host name without a dot.

The gateway fetches the keys of your identity provider again when a token names a
key that it does not know, and every hour. So a key that you withdraw ends within
an hour. When the tokens do not name their key, this takes a minute. When the
provider is away, the last keys still count.

All members can read all cards. A source text is different: a transcript can say
more than its card. Everyone can read it (`get_source`) when a card from it is on
the main branch and not hidden. Before that, only these people can: who was part of
the event, who can read the draft or the held card, and the admins.

Nobody can speak for somebody else. A comment on a pull request starts with the id
of its author, and each line of it is a quote. Reasons, titles and names from
outside are shown as plain text in one line, so they cannot look like a part of the
description. The `id` that a person gives to an entry (`log_decision`) counts only
for this person.

`auth.dev_actor` lets everyone in with every permission. It is for a test on
your own computer. The program refuses it on a public address.

## Your part

- **Put TLS in front.** `yggd` speaks plain HTTP. Run it behind a reverse proxy
  or a load balancer that ends TLS. Never open its port to the internet.
- **Close the database, the queue and the forge.** Only `yggd` needs them. The
  database holds the plain text of all cards and sources, and of what is held.
  In the queue each event waits as it came: the filters have not read it yet. So
  the queue must be inside your organization, like the database.
- **One service account for the forge.** People do not need access to the tree
  repository. No file there has the text of a card: only ids, hashes, the titles and
  summaries of the nodes, and the policy files. `filters.yaml` names your confidential
  topics. And the pull request descriptions show the text of the cards, so that a
  reviewer can read it. What a model wrote about a node is only in the file of the
  node.
  Everyone who can push a branch to the tree repository can propose a change by
  hand. It goes through the same checks. Yggdrasil ignores pull requests from
  forks, because everyone who can read the repository can make one.
  Who can merge in the forge can skip the checks. So let only the service account
  merge there.
- **Encrypt the disks and the backups.**
- **Choose real models.** The built-in `baseline` models compare words. They
  cannot read meaning, so the confidential filter then works with keywords only.
- **Keep secrets in the environment.** The config names a variable, never a value.
- **Follow the law.** Tell people what is recorded. Use `off_the_record` and
  `request_deletion`. Where a person must decide, add `human:<group>` to that level
  and to the levels above it: a change that waits too long moves up.

## Where text goes

| Step | Who reads the text |
|---|---|
| speech to text, only for recordings | the `transcriber` model: self-hosted, always |
| credential patterns, keywords | code on your machine |
| confidential filter | the `confidential` model: self-hosted, always |
| relevance, tree walk, level | the `decider` model |
| extract, compare, summarize | the `writer` model |
| review, audit | the `reviewers` and the `auditor` |
| search vectors | the `embedder` model |

If one of the last four rows uses a hosted API, this text goes there. It is your
choice:

- events that passed the confidential filter, and the cards made from them
- held items that their owner released
- the questions of people. No filter reads what somebody asks with `find` or
  `search`. It goes to the `embedder` and the `decider`.
- changes of `filters.yaml`, with your topics and keywords, and policy files and
  nodes that somebody writes by hand in the forge. They go to the `decider` and the
  `reviewers`. So do not write the real name of a secret project there.

With only self-hosted models, no model outside gets a text. But look at the
forge too. The descriptions of pull requests show the text of the cards. When
the forge is a hosted service, for example GitHub, this text is there.

## Deletion

There are two ways to remove text.

**`request_deletion`** is for one card. The people of the meeting or the thread
that it came from, its owner and the admins can ask. It opens a pull request.
When it merges, Yggdrasil deletes:

- the text of the card, in all versions, and of the duplicates that were merged
  with it
- the text of its sources and of its confirmations, if no other card needs it
- copies of the card that wait for a decision of the owner
- the text in pull request descriptions, and what the reviewers said. The
  description of an open pull request that names the card is written again.
- the problem reports of a card (`flag`)
- the card in the summary of its node. The next upkeep writes a new summary. A card
  that is hidden or in quarantine is not in a summary either.

Somebody can also mark a card as deleted in Git by hand. Then the text of this card
and of its sources goes. A card that somebody only takes out of its file is not shown
any more, and its text goes after 72 hours (`retention.staged_gc_hours`). In both cases
the next upkeep writes new summaries. But duplicates that were merged with the card
keep their text, and nobody writes the descriptions of old pull requests again. So use
the tool.

A decision that the card replaced does not come back: it is old.

A person who only confirmed a card, or who said the same somewhere else, was not
part of the decision and cannot ask for its deletion. They can take back what they
said themselves with `off_the_record`.

The card does not come back either. Its event can need new cards later, because
another card of it goes. Then the event is read again without the deleted card. A
model can use other words this time, so nobody can tell which card it was. Then
each new card of the event is held, and the owner decides.

**`off_the_record`** is for one event, for example a meeting or a thread. The
people of the event and the admins can ask, also before the event arrives. Then
it is as if the event never came:

- An event that arrives later is dropped as soon as the pipeline reads it.
  Nothing of it is stored.
- The text of an event that is on record is deleted at once. So is what is held.
- Cards that came from it leave open pull requests.
- Merged cards that came from it are deleted through a pull request. What another
  event said about them gives a new card. A decision that such a card replaced
  counts again.
- A card that came from another event stays. It loses only the links and the
  people that this event gave it.

When a reviewer or a person refuses that pull request, the merged cards stay. The
person who asked and the admins get a notice. The text of the event does not come
back. Asking again opens a new pull request.

The id of the event and who asked stay on record. So the event is dropped again
when it comes a second time.

An event names its people by their accounts in the tool that it came from. Admins
connect the accounts with people (`map_identity`). Without that, Yggdrasil does
not know that you were part of the event. Then ask an admin. Also ask an admin
when the cards of the event were refused or deleted before: its people are
forgotten with its text. Who is not known as part of an event is not told that it
is held, or that somebody took it off the record.

The same text can come from two tools, for example from a meeting tool and from a
chat. These are two events. Take both off the record.

### What stays

In Git stay the id of the card, the hash of its text and a mark. So the history is
still complete, without the text.

The commit of a pull request also keeps its author:

- a person, when all entries came from this person, who logged or confirmed them with a
  tool
- a connector, when all entries came from this connector
- the person who asked for it, for a deletion, an event off the record, a quarantine, the
  release of a held card, or a change of the policy or the tree
- else `yggdrasil`

The record of the pull request has the same id. When an entry goes off the record, its
person goes from there too.

Some places can keep an old text, and you must clean them yourself:

- your backups. An old one also forgets what was taken off the record since. See
  [Backup](operations.md#backup).
- the disks of PostgreSQL and of the queue. A deleted text stays in their files
  until they use the space again. So encrypt these disks.
- the tool that the event came from. For a drop folder these are the folders
  `done/` and `failed/`: they keep the files for `keep_days`.
- the edit history of pull request descriptions (Gitea and GitHub keep one)
- comments on pull requests, and the audit log. A reviewer or a person can quote a
  few words there. The audit log also holds the reasons that people typed and the
  start of each question. What says who read and asked what goes after 180 days
  (`retention.read_log_days`).
- the notices `flagged` and `emergency_stop`: they hold the reason that a person
  typed
- the Git history of the tree nodes. A title or a summary can name the topic of a
  card. The next upkeep writes new ones, but the history keeps the old ones.
- the chat history of an AI tool that read the card, and the logs of your model
  servers

## The audit log

The audit log says who did what and when: each read of a card, a draft, a source, a
held item, a pull request or of this log, each event that came in, each decision of a
person, each merge with its reviews, and each deletion. Admins read it with the tool
`audit_log`.

- An entry about a change is written before the change. So after a crash an
  entry can be there twice, or it tells about a change that did not get through.
  Only the entry about a new event (`ingest.submit`) comes right after it. After a
  crash it can be missing, but the event itself says who sent it.
- A tool that asks for a change of the tree or the policy, for a deletion or for a
  quarantine writes an entry `admin.…`. Its pull request has the entry `pr.open`, with
  the same person. `log_decision`, `propose_update` and `confirm` send an event, so
  their entry is `ingest.submit`.
- Who read what is personal data too. So the entries about reads and questions end
  after 180 days (`retention.read_log_days`). All other entries stay.
- In PostgreSQL nobody can change an entry with normal commands. Only entries about
  reads can be deleted, also new ones. The owner of the table can switch that off.
- When the database does not take an entry, the work goes on, and the log of the
  process says so. An audit log that is away must not stop the work.

## Emergency stop

The tool `emergency_stop` stops ingestion, merging or both, at once. `quarantine`
hides a card at once, and a pull request follows. Both are in the audit log.

## What works without a pull request

Every change of a card, of the tree and of the policy goes through a pull
request. These tools do their work at once:

- `off_the_record` deletes the text of an event and what is held of it. For merged
  cards a pull request follows.
- `resolve_hold` deletes a held item, or sends it on. What it sends on gets a
  normal review.
- `map_identity` says which person an account belongs to.
- `flag` and `clear_flag` set and remove a mark on a merged card. It changes nothing
  in the card. When a person in a new card flags it before the merge, the card leaves
  its pull request and waits for its owner.
- `run_job` runs a job now that also runs by itself. Only `sync` does not: it compares
  the store with every file of the main branch.

All of them are in the audit log. For `run_job` it is what the job did.

A pull request makes the quarantine lasting. Until it is merged, the store
remembers who asked and why, so a forge that is away does not matter. The card
stays hidden until its owner or an admin releases it (`release_quarantine`), or
until somebody refuses the pull request. Then the card is shown again, and the
person who asked and the admins get a notice.

## The software

- Rust without `unsafe` code in this project.
- Licenses and known security problems of all dependencies are checked in CI
  with `cargo deny`.
- TLS uses `rustls` with `ring`.
- A red-team job runs known attack texts against the injection checks and
  reports what gets through. See `health`. Texts that no rule knows measure your
  decision model. The stand-in without a model does not get them.

## What is not solved

- **No scanner finds every attack.** Injection text can get past the patterns
  and the models. The levels, the source check and the audit reduce the damage.
  They do not make it zero. The source check alone does not see a hidden order: the
  source does say it. So a text that nobody marked can give a false card. Only an
  `auditor` looks for an order in an unmarked text too, and only in its sample.
- **A lie in a source becomes a card.** The checks compare a card with its sources.
  They do not know if a source is true, or if somebody forged the lines of a chat. The
  card names its source and its people. Who sees the mistake reports it with `flag`.
- **Models make mistakes.** Test them on your own data first:
  [`ml/README.md`](../ml/README.md).
- **An admin of the database or of the machine can read everything.** Yggdrasil
  does not encrypt the text itself.
- **Somebody who can write to the database can still do harm.** Each read compares
  the text of a card with the hash in the database. Who changes both gives everybody a
  false text. Run `yggd job sync` when you are not sure: it compares all cards with
  Git. It repairs them, or it reports `missing_content` when the right text is gone.
  The text of a source and the audit log are never compared.
- **All members can read all cards.** There are no read permissions per team.
  Do not connect sources that not everyone may see.
