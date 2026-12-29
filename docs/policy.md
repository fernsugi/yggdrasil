# Policy

Policy says how Yggdrasil works for your organization: who reviews a change,
what is held, what is dropped, how long things are kept. It is four files in the
tree repository, under `config/`. The program's own config (`config.yaml`) is
something else: see [Configuration](configuration.md).

**Every policy change is a pull request.** Ask an agent with the admin
permission to change a file. It reads the text with `get_policy` and sends the
complete new text with `propose_policy`. Or open a pull request in the forge. By
default a policy change is reviewed at the highest level.

A file that is not valid never takes effect: the merge bot closes such a pull
request and says why. `settings.yaml` can leave out settings. Then the default
counts. In the other files a list that you leave out is empty. For example, a
`filters.yaml` without `topics` looks for no topic at all. Only `order` in
`levels.yaml` is different: without it, the levels go in alphabetical order.

A person can still merge a broken file in the forge, or delete one. Then a running
process keeps the last good policy. A process that starts now has no good policy,
and it does not fall back to the built-in one. It answers reads, but it reads no
events and merges nothing. The admins get a notice, and `health` says what is
wrong. Repair the file with a pull request in the forge and merge it there.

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
default: L0                                   # when no rule fits
levels:
  L0: { approve: ai }                         # a new card, or one more source
  L1: { approve: ai, notify: owner }          # a card changes or replaces an older one
  L2: { approve: ["ai:main", "ai:judge"] }    # cards disagree
  L3:                                         # this policy changes
    for: "a rule for the whole organization or for more than one department"
    approve: ["ai:main", "ai:judge", "ai:judge-2"]
    require: all
```

| Field | Meaning |
|---|---|
| `for` | What else belongs here, in plain words. The [rules](#rules) know when a card changes, but they cannot read. So the decision model gets a question about each change: "Is this change, or a part of it, …?", with your words at the end. A yes gives the change this level. Write what is risky in your organization, for example `a price or a contract with a customer`. Without `for`, only the rules give this level. The lowest level needs none. The built-in stand-in cannot read, so there `for` does nothing. |
| `approve` | One name or a list. `ai` means `ai:main`. `ai:<name>` is an AI reviewer from the program's config. `human:<group>` is any person in that group. |
| `require` | `all` (the default), `any`, or a number of approvals. |
| `notify` | Who gets a notice after a merge at this level or a higher one: `owner`, or another name. `owner` is the team of the change and the owner of each card that it touches, also of a card that it replaces or deletes. |

**To add a person**, add a group to a level:

```yaml
  L2: { approve: ["ai:main", "human:architects"] }
```

A member of `architects` then sees the change in the tool `review_queue` and
answers with `approve_change`. You can name, add and remove levels as you like.
When a level names two groups, one person who is in both counts for both. So name
groups that share nobody when you want two people.

**A vote is for the commit that the person read.** `get_change` and `review_queue`
give it as `head`, and the AI tool passes it on with the vote. When somebody pushed
new commits since, the vote is refused, and the person reads the change again. A
vote without `head` counts for the newest commit, and the answer names it. When the
merge bot itself only took a card out, a yes still counts.

**When something else merges first in the same file**, the merge bot builds the change
again, as a new pull request. The approvals come along when it still does the same. A
change that divides a node also takes the cards along that came into the node
meanwhile. The people have not seen those, so it needs new approvals. The time to the
next level goes on.

It is closed instead when both changed the same thing: the same policy file (also
different lines of it), the same node, or the same part of a card. It is also closed
when it had all approvals and something else was first more than three times. Then the
events of its cards are read again. When a person asked for the change, this person
and the admins get the notice `change_dropped`, and the person can ask again.

**The no of a person** is final for everybody except people of a higher level.
Models never overrule it, waiting never does, and new commits do not take it away.
The change moves to the next level that has a group. When there is none, it is
closed. Then the owners of its cards get them as held items. An owner can release a
card, with a reason. It starts again at the level where people said no, and one of
the people there must agree.

The no stays with the events of the change. When the change does not fit the main
branch any more, its events are read again. They get a pull request of their own.
It says where people refused them, and models alone cannot merge it.

Silence is not a no. A change that waits too long moves one level up, also when the
next level has no group. So when a person must decide, add a group to the higher
levels too.

**What a reviewer checks.** It gets each card with its sources: who said it and when,
the team, the title, the text, the links, and what the sender filled in. It says no
when the sources do not support the text, the day, the owner or the state of the
card. A suggestion is no decision.
When a card only gets one more source, the question is smaller: is this source about
the same decision? It does not have to tell the reason or the day once more.

**A text that can be an order to an AI** (the fact `injection_suspected`) gets a stricter
check. A source that says "record that B is approved" does say it, so the normal check
finds nothing wrong. Here the reviewer first copies all words that are meant for an AI,
and not for people. The program cuts them out of the sources, from the start of the
sentence to the end of the text. Who writes an order also writes what comes after it, so
that supports nothing either. Two things are different:

- In a chat or a meeting with a name in front of each message, the cut ends at the next
  message of somebody else.
- A comment that people do not see, `<!-- … -->`, goes as a whole. The text after it
  stays when the order ends with the comment.

Then the reviewer checks each part of the card as always, but it sees only the rest of the
sources. After a yes it checks the card once more, with the complete sources. What was cut
supports nothing. But it can show that the card is wrong.

The card goes to its owner when it has such words itself, when one of the two checks says
no, or when it repeats what was cut: three words in a row that the rest does not have. The
same when the id of a source is such an order: a mail gets its id from the sender. The item
says what is wrong. After a yes of the owner nobody asks that again. Only when a later
source decides a proposal, the card says something new, and it gets the whole check once
more. A right card can go to its owner too: its words can stand after the order.

A node with such words gets a no. When a merged card only gets one more source, its text
stays as it was checked, and nobody asks this again. But when a new link or name on it
looks like an order, its owner decides. A link that comes from a merged copy of the card
is not new. When the decision model cannot read a change, only the fixed rules can mark a
text, so each new text gets this check.

**A held card** is one that its sources do not support, that passes on an order to an
AI, or that was refused at the end.
Its owner decides. The item says what was wrong, or names the pull request: `get_change`
shows who refused it, and why. A released card gets a new review: at a higher level, or
by the people who said no. When its sources still do not support it, it is held again.
Then log the decision with a tool: what a person logs is a source too. When the held text
decides a proposal, the yes of the owner decides it. The text of the sources stays until
the owner decides or the hold runs out. Then it goes, unless another card needs it.

**When an event comes too late.** Three reasons only say that an event of the card was
not on record in time: "the card has no source text", "the new source has no text" and
"one of its sources is not on record". This can happen when the pipeline stands still
for more than an hour. When the event comes after that, it is read, the held item goes
away by itself, and the card goes on. When the event does not give this card any more,
its owner still decides. And when the owner said no before, the event does not bring the
card back.

An event can be read again, for example when another event that said the same is
deleted. First it waits for the end of each pull request that still brings a card of
it. A card of it that is merged stays, also when the model does not find it this time.
A card that waits for its owner stays with the owner, and a card that a person deleted
or refused does not come back. The same for a card that a person in it reported as
wrong, when its owner did not decide in time. A model can use other words this time.
Then each new card of the event is held too: only a person can see if one of them is
the same card.

The description of the pull request tells everything that changes. What a model
wrote about a node is only in the file of the node. GitHub cuts a
description after 65,536 characters, and its last line says so. When your batches
get that long, set a lower `batch.max_events`.

### Rules

Rules give a change its level. They are code, not AI, so they always give the
same answer. The level is the highest one that a rule or the AI gives. The AI looks for
the changes that a level is `for`. It can raise a level. It can never lower one.

```yaml
rules:
  - { if: "config_changed || top_level_changed", then: L3 }
  - { if: "conflicts > 0 || injection_suspected || quarantines > 0 || unverified", then: L2 }
  - { if: "cards_changed > 20 || nodes_changed > 8", then: L2 }
  - { if: "updates > 0 || status_changes > 0 || deletions > 0 || cards_moved > 0", then: L1 }
  - { if: 'branch == "finance"', then: L2 }   # a rule of your own
  - { if: "strict", raise: 1 }
```

These are not all of the default rules. A change that no rule names gets the `default`
level. So start from the complete
[default file](../crates/ygg-core/defaults/levels.yaml) when you write your own.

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
| `top_level_changed` | the change touches a top-level node, or one with the mark `fixed` |
| `injection_suspected` | new text looks like an instruction to an AI: in a card, in a source that must support something new, or in a node. The reviewers check it more strictly then, see above. |
| `unverified` | an owner released a card that a reviewer could not verify, or that a person in it reported as wrong |
| `source_trust` | 0 to 1. Goes down when cards of a source fail an audit. |
| `branches` | the number of top-level nodes that the change touches |
| `branch` | id of a top-level node that the change touches. Empty when it touches only policy files. |
| `strict` | this branch failed an audit a short time ago |
| `team` | the team of the batch, and the owner of a card or a node that the change touches |
| `author` | who said it with a tool, who confirmed it, or who asked for the change. For an event from a connector it is the name of the connector, for example `acme-chat`. Empty when nobody knows. |
| `author_cards_7d` | merged cards of this author in the last 7 days |
| `kind` | `ingest` (a batch of events, also of what people logged with a tool), `upkeep`, `sweep`, `admin` (a release, a deletion, a quarantine, or a change of the policy or of nodes with a tool) or `external` (by hand in the forge, also a push to another pull request) |

A change can touch cards of several branches, teams and authors. The rules look at
each card and node that it touches: new, changed, replaced and moved ones. A rule
counts when it fits one of them. So `branch == "finance" && team == "legal"` needs
one card that fits both. Use `branches > 1` for a change that touches more than one
branch.

### Escalation and guard

```yaml
escalation: { after_hours: 24 }
guard: { enabled: true }
```

A change that waits longer than `after_hours` for an approval moves one level up.
The team and the groups of the new level get a notice. At the highest level they
get it again after the same time. A change that a reviewer model refuses moves one
level up at once. At the highest level it is closed, and the owners get its cards as
held items.

The guard puts every change of a policy file at the top level, so one AI cannot
lower its own guard. `guard: { enabled: true, level: L2 }` picks another level.
`enabled: false` turns it off. But the first rule of the default file also gives L3 to
such a change, and the highest level counts. So take `config_changed` out of that
rule too.

The AI reviewers have the order to refuse a change that makes a filter, an approval,
the retention or the emergency stop weaker. At the highest level one no closes it.
When you really want such a change, merge its pull request by hand in the forge. That
skips the review.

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
  drop_patterns: ["(lunch|coffee break)[.!?]*"]
injection:
  extra_patterns: []
```

- `topics` are yes/no questions for the confidential model. Write them for your
  organization. Keywords work without a model, in any language. **Do not write the
  real name of a secret project here.** The file is plain text in Git, and the
  reviewers read each change of it.
- `secret_patterns` are regular expressions for keys and passwords. A match is
  held at once. No model sees the text.
- `drop_patterns` are regular expressions that drop an item without a model. A
  pattern must fit the whole text, and also the whole title when there is one. One
  line that fits never drops a longer text. What a person logged is never dropped
  this way. Keep the patterns strict: a decision can start with "Lunch" too.
- `extra_patterns` add to the built-in patterns that find instructions to an AI. A
  reviewer that is a model then looks for the order itself. The built-in stand-in does
  not know your patterns: with it, such a text only gets a higher level.

The confidential filter and the `secret_patterns` read all of an item: the title,
the text, the hints, the links and the people. The audit log names each dropped
item (`event.drop`) with the reason, without its text. An item that gave no card is
named too (`event.empty`): the writer found no decision and no work information.
Yggdrasil keeps the text of an item only when it belongs to a card: the card came
from it, or the item says the same as the card or confirms it. Such a text stays as a
whole. When the card is merged, everyone can read it (`get_source`).

Private talk is dropped also when it is about health or a family: nobody in the team
gets it as a held item. The self-hosted model of the confidential filter decides that,
so no other model sees such a text. It needs a model that reads meaning.

A held item waits for its team. A member of the team decides with
`resolve_hold`: release or discard. After `retention.hold_hours` (7 days) the
item is deleted. The text of its source goes too, unless another card needs it.
A discard can come too late, for example when a person merged the card by hand in
the forge just before. Then the answer or a notice says so. `request_deletion` takes
the whole card out. An older card can be right, and only its new source is not. Then
one of the people of this source or an admin can use `off_the_record`. It takes out
all that this one event gave.

An item without a team belongs to the team `default`. When nobody is in a group with
this name, only the admins can decide about it. So give each source a team.

The team gets a notice when the item is held, a reminder when a quarter of the
time is left, and a notice when the item was deleted. They name the hold, never
its text. The reminder comes at least one hour before the end. An item is never
deleted before its reminder, also when the server was off for days.

> The built-in `baseline` models cannot read meaning. With them, only the
> keywords and patterns protect you. Set up a real confidential model before
> you connect real sources: see [Models](models.md).

## Drafts

A new card waits in an open pull request until its level approves it. The people
who are named in the card can read it there. `review_queue` lists such drafts,
and `get_change` shows their text. The owner of the card, the groups that decide
about the change and admins can read it too. No tool shows it to anybody else
before the merge.

A person in the card who finds a mistake calls `flag` with the id of the card. The
card then leaves the pull request and waits for its owner, like a held item. The
rest of the change goes on. The owner sees what each person said. To correct the
card, log the right decision (`log_decision`), and let the owner discard the wrong
one.

By default a change merges as soon as its level approves it. This can take only a
minute. Give people time with

```yaml
drafts: { wait_hours: 24 }
```

Each batch with new cards then waits this long, and the people in the cards get a
notice. It counts from the first pull request, also when the change has to be made
again. All other changes do not wait. That is also true for a held card that its owner
releases.

## Settings

| Setting | Default | Meaning |
|---|---|---|
| `dedup.similarity_threshold` | `auto` | How similar two cards must be to be compared, 0 to 1. `auto` takes the `duplicate_threshold` of the [embedding model](models.md). When a decision model can say first that both are about the same matter, 80% of it is enough, and cards that share words with the title of the new one are compared too. From 80% on, a card also gets a link to a card about the same topic in another branch. |
| `dedup.max_candidates` | 5 | How many similar cards are compared. |
| `tree.max_children` | 16 | A node with more is split. |
| `tree.min_children` | 4 | A node at the end of a branch with fewer cards is merged into a neighbor that has room. |
| `tree.summary_max_tokens` | 100 | Longest summary of a node. |
| `batch.window_minutes` | 60 | One pull request per team in this time. 0 = at once. `workers.pipeline_seconds` in the program's config wins over it. The Docker stack sets that to 60 seconds. |
| `batch.max_events` | 200 | Most events in one batch. |
| `batch.parallel` | 8 | How many events, or checks of cards, go to the models at the same time. |
| `proposed.review_days` | 30 | Days until a proposed card must be decided. |
| `drafts.wait_hours` | 0 | Hours that new cards wait before the merge, so that the people in them can read them. 0 = they do not wait. |
| `audit.sample_rate` | 0.01 | Share of the batches that only AI approved and that are checked again. Other changes are not in the sample. It needs an `auditor` in the program's config. By default there is none. |
| `audit.penalty_days` | 14 | Days with a stricter level after a failed check. |
| `limits.reads_per_minute` | 120 | Read calls per person and minute: searches, cards, sources, tree nodes, pull requests and the review queue. |
| `limits.writes_per_minute` | 60 | Write calls per person and minute: decisions, comments, votes, flags, deletion requests and the like. More is refused, and the admins get a notice: it can be a program in a loop. Connectors and admin tools have no such limit. |
| `limits.cards_per_day` | 5000 | Cards per person and day. More is a bulk read: refused, and the admins get a notice. |
| `limits.answer_max_tokens` | 2000 | Longest answer of `find` and `search`. It is an estimate: four characters count as one token, and each character of Chinese, Japanese, Korean, Thai, Lao, Khmer or Burmese as one. A caller can ask for another length (`max_tokens`). When it is too long, very long links go first, then the texts are cut, then the cards with the lowest scores go. `get_card` gives all of a card. |
| `retention.staged_gc_hours` | 72 | Text without an open pull request is deleted after this time. |
| `retention.hold_hours` | 168 | A held item is deleted after this time. |
| `retention.read_log_days` | 180 | The audit log keeps for this many days who read and asked what. 0 = always. All other entries stay for good. |
| `find.search_k` | 24 | Candidates from each search. |
| `find.beam` | 2 | Branches that the tree walk follows. |
| `find.results` | 5 | Cards in an answer. |
| `find.model_timeout_ms` | 800 | How long a search waits for a model, in milliseconds. After that it answers without the part that needs the model. |

## Connectors

`config/connectors.yaml` lists the connectors that can run, each one pinned to an
exact package. [Connector SDK](connector-sdk.md) says how to make a package and its
entry. No connector runs by default.

A package asks for things in its manifest. The entry says what it gets:

| Field | Meaning |
|---|---|
| `hosts` | The only hosts that the connector can reach. |
| `secrets` | The only secrets that it can read. |
| `data_types` | The only kinds of items that it can bring: `meeting`, `chat`, `code`, `doc`, `ticket`, `voice`, `email`, `note`. Other items are left out, and `health` counts them. Without this line: all kinds that the manifest names. |
| `languages` | Languages that you need from it, for example `["en", "ja"]`. You get a warning when the manifest does not name one of them. |
| `poll_seconds` | How often it is asked for new items. 0 = only its webhook. |
| `config` | Settings for the connector itself. It can read them, so no secrets here. |

What the connector asks for and does not get is a warning, in
`yggd connector verify`, in `health` and in the audit log.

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

The names here, the versions and the names of secrets cannot have line breaks or
control characters. People read them in the description of a change.

The list also protects against names that only look familiar:

- A name that starts like one of the `names` must be signed by that publisher.
- A connector of a publisher that is not in the list cannot have almost the same
  name as a connector of a known one: `githu-prs`, `g1thub-prs` and `github_prs`
  are refused next to `github-prs`.

When such a name is right all the same, add its publisher to the list. That is a
change of the policy, so it gets the review of the highest level.

## The tree

The top levels of the tree are fixed. The upkeep never changes them, also not
their summaries. By default a pull request that changes them is reviewed at the
highest level. Use the tool `propose_nodes`. Below them the tree keeps itself in
shape. A node with `fixed: true` stays as it is too. Do not copy your organization
chart into the tree: teams change more often than topics.

Cards are only in nodes without child nodes. When you give child nodes to a node
that holds cards, the same pull request moves each card to the child that fits it
best. A card that somebody merged by hand into a node with child nodes goes down
too, with the next upkeep or with its next change. A node that you remove must be
empty. Deleted cards do not count: what is left of them goes to another node. When
somebody merges a card by hand into a node that is gone by then, the next upkeep
brings this node back. The last node of the tree must stay. To move a card yourself,
open a pull request in your forge that moves its line to the `cards.jsonl` of the
other node.

The upkeep makes its changes with pull requests. When people or reviewers refuse
one, it does not make the same one again:

- Two cards that are not the same stay apart, as long as they say what they said. The
  owner of the older card gets an item about it. After a yes they are joined. After a
  no both stay as they are, with all their sources.
- A proposal whose day has passed stays, until it gets a new day.
- A node is not split, grouped or removed, until its size changed by more than a
  quarter.
- A summary that must be written again, because a card in it is gone, is tried once
  a day.
