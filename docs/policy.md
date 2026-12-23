# Policy

Policy says how Yggdrasil works for your organization: who reviews a change,
what is held, what is dropped, how long things are kept. It is four files in the
tree repository, under `config/`. The program's own config (`config.yaml`) is
something else: see [Configuration](configuration.md).

**Every policy change is a pull request.** Ask an agent with the admin
permission to call `propose_policy` with the new text of a file. Or open a pull
request in the forge. By default a policy change is reviewed at the highest level.

A file that is not valid never takes effect: the merge bot closes such a pull
request and says why. `settings.yaml` can leave out settings. Then the default
counts.

| File | Content |
|---|---|
| `config/levels.yaml` | who reviews which change |
| `config/filters.yaml` | what is held, what is dropped |
| `config/settings.yaml` | batches, limits, tree shape, retention |
| `config/connectors.yaml` | the connectors that can run |

The default files are in
[`crates/ygg-core/defaults/`](../crates/ygg-core/defaults/).

## Levels

A level says who must approve a change. Levels go from low risk to high risk.

```yaml
order: [L0, L1, L2, L3]
default: L0
levels:
  L0: { approve: ai }
  L1: { approve: ai, notify: owner }
  L2: { approve: ["ai:main", "ai:judge"] }
  L3: { approve: ["ai:main", "ai:judge", "ai:judge-2"], require: all }
```

| Field | Meaning |
|---|---|
| `approve` | One name or a list. `ai` means `ai:main`. `ai:<name>` is an AI reviewer from the program's config. `human:<group>` is any person in that group. |
| `require` | `all` (the default), `any`, or a number of approvals. |
| `notify` | Who gets a notice after the merge: `owner`, or another name. |

**To add a person**, add a group to a level:

```yaml
  L2: { approve: ["ai:main", "human:architects"] }
```

A member of `architects` then sees the change in the tool `review_queue` and
answers with `approve_change`. You can name, add and remove levels as you like.

### Rules

Rules give a change its level. They are code, not AI, so they always give the
same answer. The level is the highest one that a rule or the AI gives. The AI
can raise a level. It can never lower one.

```yaml
rules:
  - { if: "config_changed || top_level_changed", then: L3 }
  - { if: "cards_changed > 20 || nodes_changed > 8", then: L2 }
  - { if: 'branch == "finance"', then: L2 }
  - { if: "strict", raise: 1 }
```

`then` sets the lowest level for the change. `raise` adds levels. A condition can use
`&&` (or `and`), `||` (`or`), `!` (`not`), `==`, `!=`, `<`, `<=`, `>`, `>=`, brackets, numbers, `true`,
`false` and text in quotes. These facts exist:

| Fact | Meaning |
|---|---|
| `cards_added`, `cards_changed` | new cards; all cards that the change touches |
| `updates` | cards that replace an older card, or get a new text |
| `status_changes`, `deletions`, `quarantines`, `conflicts` | cards that get this state |
| `duplicates` | cards that only get a new source or more people |
| `cards_moved` | cards that move to another node |
| `nodes_added`, `nodes_changed`, `nodes_removed` | tree nodes |
| `config_changed` | the change touches a policy file |
| `top_level_changed` | the change touches a fixed node |
| `injection_suspected` | text that looks like an instruction to an AI |
| `unverified` | an owner released a card that a reviewer could not verify |
| `strict` | the branch failed an audit a short time ago |
| `source_trust` | 0 to 1. Goes down when cards of a source fail an audit. |
| `author_cards_7d` | cards from the same author in the last 7 days |
| `branch` | id of the top-level node. Empty when the change touches more than one. |
| `author`, `team`, `kind` | who, for which team, what kind of pull request |

### Escalation and guard

```yaml
escalation: { after_hours: 24 }
guard: { enabled: true }
```

A change that waits longer than `after_hours` for an approval moves one level up.
The guard puts every change of a policy file at the top level, so one AI cannot
lower its own guard. `guard: { enabled: true, level: L2 }` picks another level.
`enabled: false` turns it off.

## Filters

Two filters with opposite defaults:

- **confidential:** if not sure, *hold* the item and ask the owner.
- **relevance:** if not sure, *keep* the item.

```yaml
confidential:
  hold_threshold: 0.35     # hold at this probability
  keyword_floor: 0.5       # a keyword gives at least this probability
  topics:
    - id: insider
      prompt: "Does the text discuss a merger, ...?"
      keywords: ["merger", "買収"]
  secret_patterns: ["AKIA[0-9A-Z]{16}"]
relevance:
  drop_threshold: 0.85     # drop at this probability of "not about work"
  prompt: "Is the text only about private life ...?"
  drop_patterns: []
injection:
  extra_patterns: []
```

- `topics` are yes/no questions for the confidential model. Write them for your
  organization. Keywords work without a model, in any language.
- `secret_patterns` are regular expressions for keys and passwords. A match is
  held at once. No model sees the text.
- `drop_patterns` drop a text without a model.
- `extra_patterns` add to the built-in patterns that find instructions to an AI.

A held item waits for its team. A member of the team decides with
`resolve_hold`: release or discard. After `retention.hold_hours` the item is
deleted.

> The built-in `baseline` models cannot read meaning. With them, only the
> keywords and patterns protect you. Set up a real confidential model before
> you connect real sources: see [Models](models.md).

## Settings

| Setting | Default | Meaning |
|---|---|---|
| `dedup.similarity_threshold` | `auto` | How similar two cards must be to be compared, 0 to 1. `auto` fits the embedding model. |
| `dedup.max_candidates` | 5 | How many similar cards are compared. |
| `tree.max_children` | 16 | A node with more is split. |
| `tree.min_children` | 4 | A node with fewer is merged into a neighbor. |
| `tree.summary_max_tokens` | 100 | Longest summary of a node. |
| `batch.window_minutes` | 60 | One pull request per team in this time. 0 = at once. |
| `batch.max_events` | 200 | Most events in one batch. |
| `batch.parallel` | 8 | How many events, or checks of cards, go to the models at the same time. |
| `proposed.review_days` | 30 | Days until a proposed card must be decided. |
| `audit.sample_rate` | 0.01 | Share of AI-only merges that are checked again. |
| `audit.penalty_days` | 14 | Days with a stricter level after a failed check. |
| `limits.reads_per_minute` | 120 | Read calls per person and minute. |
| `limits.cards_per_day` | 5000 | Cards per person and day. More is a bulk read: refused, and the admins get a notice. |
| `limits.answer_max_tokens` | 2000 | Longest answer of a read tool. |
| `retention.staged_gc_hours` | 72 | Text without an open pull request is deleted after this time. |
| `retention.hold_hours` | 72 | A held item is deleted after this time. |
| `find.search_k` | 24 | Candidates from each search. |
| `find.beam` | 2 | Branches that the tree walk follows. |
| `find.results` | 5 | Cards in an answer. |
| `find.model_timeout_ms` | 3000 | How long a search waits for a model. |

## Connectors

`config/connectors.yaml` lists the connectors that can run, each one pinned to an
exact package. [Connector SDK](connector-sdk.md) says how to make a package and its
entry. No connector runs by default.

Each entry has a `tier`:

| Tier | Meaning |
|---|---|
| `official` | From the core team of the connector format. |
| `verified` | From a publisher that you know and that you reviewed. |
| `community` | Everybody else. |

`official` and `verified` are more than a word. The package must be signed with a
key from your own list of publishers:

```yaml
publishers:
  - name: Acme
    tier: verified         # the highest tier of its connectors
    keys: ["<ed25519 public key, hex>"]
    names: ["acme-"]       # only Acme can use names that start like this
connectors: []
```

The list also protects against names that only look familiar:

- A name that starts like one of the `names` must be signed by that publisher.
- A connector of a publisher that is not in the list cannot have almost the same
  name as a connector of a known one: `githu-prs`, `g1thub-prs` and `github_prs`
  are refused next to `github-prs`.

When such a name is right all the same, add its publisher to the list. That is a
change of the policy, so it gets the review of the highest level.

## The tree

The top levels of the tree are fixed: only a pull request at the highest level
changes them. Use the tool `propose_nodes`. Below them the tree keeps itself in
shape. Do not copy your organization chart into the tree: teams change more
often than topics.
