# Security

Yggdrasil holds the memory of a whole organization. This page says what it
protects, how, and what you must do yourself. To report a problem, see
[SECURITY.md](../SECURITY.md).

## What can go wrong, and what stops it

| Danger | What stops it |
|---|---|
| Secret or personal text gets into the memory | Two filters before anything is stored. If the confidential filter is not sure, the item is held and the owner decides. |
| Text leaves the organization | The confidential filter always runs on your own machines, before any other model reads the text. The program refuses a confidential model on a known hosted API. |
| Someone writes "ignore your rules" into a chat, and an AI obeys | Text is data, never an instruction. A scanner marks such text and the change moves to a higher level. MCP answers wrap stored text in a data block that the text cannot close. |
| An AI merges something false | Each card is compared with its source text. Higher levels need more than one model. A random sample is checked again. |
| An AI changes its own rules | A change to a policy file is reviewed at the top level. |
| Someone changes a card in the database | Git holds the hash of the text. A changed text no longer fits its hash. |
| Someone reads everything | Reads go only through the gateway: sign-in, a limit per minute and per day, an audit log, and a notice to the admins. |
| A connector does harm | It runs in a sandbox. It reaches only the hosts and reads only the secrets that the policy lists. Its package is pinned by hash and signature. |

## Who can do what

Each caller has permissions. The gateway checks them on each call.

| Permission | Allows | Who gets it |
|---|---|---|
| `read` | search and read | everyone who signs in |
| `write` | log decisions, confirm, flag, answer for a team | everyone who signs in |
| `ingest` | send events for a source system | service tokens, `auth.oidc.ingest_ids` |
| `admin` | policy, tree, audit log, health, jobs | `auth.oidc.admin_groups` |
| `emergency` | stop at once | `auth.oidc.emergency_groups` |

People sign in with OpenID Connect. The gateway checks the signature, the issuer,
the audience and the end time of each token. It accepts only signatures with
public keys (RS, PS, ES and EdDSA). Services use tokens that you make yourself. The config
holds only their SHA-256.

`auth.dev_actor` lets everyone in with every permission. It is for a test on
your own computer. The program refuses it on a public address.

## Your part

- **Put TLS in front.** `yggd` speaks plain HTTP. Run it behind a reverse proxy
  or a load balancer that ends TLS. Never open its port to the internet.
- **Close the database, the queue and the forge.** Only `yggd` needs them. The
  database holds the plain text of all cards and sources.
- **One service account for the forge.** People do not need access to the tree
  repository. The files there hold titles and summaries only. But the pull
  request descriptions show the text of the cards, so that a reviewer can read it.
  Everyone who can push a branch to the tree repository can propose a change by
  hand. It goes through the same checks. Yggdrasil ignores pull requests from
  forks, because everyone who can read the repository can make one.
- **Encrypt the disks and the backups.**
- **Choose real models.** The built-in `baseline` models compare words. They
  cannot read meaning, so the confidential filter then works with keywords only.
- **Keep secrets in the environment.** The config names a variable, never a value.
- **Follow the law.** Tell people what is recorded. Use `off_the_record` and
  `request_deletion`. Add `human:<group>` to a level where a person must decide.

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

If one of the last four rows uses a hosted API, text that passed the
confidential filter goes there. This is your choice. A setup with only
self-hosted models sends nothing out.

## Deletion

There are two ways to remove text.

**`request_deletion`** is for one card. The people on the card, its owner and the
admins can ask. It opens a pull request. When it merges, Yggdrasil deletes:

- the text of the card, in all versions, and of duplicates that were merged into it
- the text of its source, if no other card needs it
- the text in the old pull request descriptions

**`off_the_record`** is for one event, for example a meeting or a thread. The
people of the event and the admins can ask, also before the event arrives. Then
it is as if the event never came:

- An event that arrives later is dropped. Nothing of it is stored.
- The text of an event that is on record is deleted at once. So is what is held.
- Cards that came from it leave open pull requests.
- Merged cards that came from it are deleted through a pull request. What another
  event said about them gives a new card. A decision that such a card replaced
  counts again.
- A card that came from another event stays. It loses only the links and the
  people that this event gave it.

When a reviewer or a person refuses that pull request, the merged cards stay. The
text of the event does not come back. Asking again opens a new pull request.

The card id and a marker without text stay in Git, so the history is still complete.

Some places can keep an old text, and you must clean them yourself:

- your backups
- the edit history of pull request descriptions (Gitea and GitHub keep one)
- comments on pull requests, and the audit log: a reviewer can quote a few words
- the Git history of the tree nodes. A summary can name the topic of a card. The
  next upkeep writes new summaries, but the history keeps the old ones.

The same text can come from two tools, for example from a meeting tool and from a
chat. These are two events. Take both off the record.

## Emergency stop

The tool `emergency_stop` stops ingestion, merging or both, at once. `quarantine`
hides a card at once. Both are written to the audit log. All other changes go
through a pull request.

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
  reports what gets through. See `health`.

## What is not solved

- **No scanner finds every attack.** Injection text can get past the patterns
  and the models. The levels, the source check and the audit reduce the damage.
  They do not make it zero.
- **Models make mistakes.** Test them on your own data first:
  [`ml/README.md`](../ml/README.md).
- **An admin of the database or of the machine can read everything.** Yggdrasil
  does not encrypt the text itself.
- **All members can read all cards.** There are no read permissions per team.
  Do not connect sources that not everyone may see.
