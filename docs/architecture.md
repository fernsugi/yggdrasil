# Architecture

This page says how the code works. The [design log](design-log.md) says why.

## The parts

```
 people and AI tools                services (chat, meetings, code, tickets)
        │ MCP                                │
        ▼                                    ▼
┌───────────────┐                  ┌───────────────────┐
│ MCP gateway   │◄─────────────────│ connectors (WASM) │
│ sign-in,      │     events       │ webhook, files    │
│ limits, audit │                  └───────────────────┘
└──┬─────────┬──┘
   │ read    │ write (an event)
   │         ▼
   │   ┌───────────┐   ┌────────────────────────────┐   ┌────────────┐
   │   │ queue     │──►│ pipeline                   │──►│ Git forge  │
   │   └───────────┘   │ filter, extract, compare,  │   │ pull       │
   │                   │ place, open a pull request │   │ requests   │
   │                   └─────────────┬──────────────┘   └─────┬──────┘
   │                                 │ text (staged)          │
   ▼                                 ▼                        ▼
┌─────────────────────────────────────────┐   merged   ┌────────────┐
│ content store (the text, search index)  │◄───────────│ merge bot  │
└─────────────────────────────────────────┘            └────────────┘
```

Everything runs in one program, `yggd`. You can start more than one: they share
the work through the queue and through leases in the store.

## What is stored where

| Place | Holds | Why there |
|---|---|---|
| Git (the tree repository) | the tree, titles and short summaries of nodes, one small pointer for each card, the policy files | history, review, permissions |
| Content store (PostgreSQL) | the text of cards and sources, the search index, holds, the audit log | fast search; text can really be deleted |
| Queue (NATS JetStream) | events that are not processed yet | no event is lost in a crash |

Git never holds the text of a card. A pointer holds the SHA-256 of the text. The store
has a copy of the pointers, and `yggd` compares the two each time it reads a text. If
someone changes the text in the store without a pull request, nobody gets it, and the
admins get a notice.

The files in the tree repository:

```
ygg.yaml                              marker file
config/levels.yaml                    who reviews what
config/filters.yaml                   what is held and what is dropped
config/settings.yaml                  batches, limits, tree shape, retention
config/connectors.yaml                the allowed connectors
tree/<top>/node.yaml                  a top-level node
tree/<top>/<bucket>/<node>/node.yaml  every other node: title, summary, owner, parent
tree/.../cards.jsonl                  the pointers of a leaf, one card per line
```

`<top>` is the top-level node above the node. Below that, the folders do not follow
the tree: a node keeps its folder when its parent changes, so a move is a small
change. `<bucket>` is made from the node id and keeps folders small.
[Policy](policy.md) describes the files under `config/`.

## The write path

An event comes in through a tool call, a connector, a webhook or a file. It goes
on the queue. The pipeline takes a batch and processes it team by team:

1. **Seen before?** The same source id again is skipped. The same text with the
   same title from another tool adds a source to the cards that are there. When
   something else was decided in between, or when one of these cards was refused or
   deleted, the text is read again. With another title it is read again too, and
   step 6 puts the cards together.
2. **Credentials.** Text that looks like a key or a password is held at once. No
   model sees it.
3. **Confidential?** The confidential model reads the text first. This model is
   always self-hosted. If it is not sure, the item is held and the owner is asked.
4. **About work?** Private talk is dropped. If the model is not sure, the text is
   kept.
5. **Extract.** The writer model gets the whole text in one call and makes draft
   cards: none, one or more, at most 20. When it finds nothing, the text is not kept.
6. **Compare.** Similar cards are found by meaning and by words. The result is
   new, duplicate, update or conflict. A duplicate adds a source to the existing
   card. A conflict keeps both sides. More about this below.
7. **Place.** A decision model walks the tree from the top down to a leaf.
8. **Stage.** The text goes to the store with the state `staged`. Nobody finds it yet.
9. **Pull request.** One batch of one team becomes one pull request.

An event is done only after its pull request exists. After a crash the event
comes back, and step 1 makes the second try safe. Before `yggd` asks the forge for
a pull request, it notes what it asks for. So a pull request is found again when
the answer got lost, and nobody else's is taken for ours because of its name.

Steps 1 to 5 run for several events at the same time (`batch.parallel`). Steps 6
to 9 run one after another, because each event must see the cards of the event
before it.

### How cards fit together

- **What counts is when something was said**, not when it arrived. The transcript
  of last week does not replace the decision of today. Its card enters as
  already replaced.
- **One decision can do several things.** It can replace two cards, decide a
  proposal and disagree with the card of another team.
- **A disagreement has no winner by itself.** Each side names the other one.
  When one side is updated, the update takes its place. It ends when a decision
  replaces the other side too, or when a card is deleted.
- **A proposal decides nothing.** It names the cards that it is about. When
  somebody decides it, the same card becomes active.
- **A card can depend on a change that is still open.** Then its event waits, and
  is read again when that change is merged or closed.
- **A card that counts again is compared again**, for example after a quarantine,
  or when the card that replaced it is deleted. Other cards came in the meantime.
  Some of them can still wait in a pull request: they are compared before the merge.

### When something does not work

- **A model is slow.** `yggd` tells the queue that it still works on its events.
  So no other process gets them.
- **A model does not answer, or its answers are not usable.** The event waits 30
  seconds, then twice as long each time, up to one hour. The first pass after that
  tries it again. After five failures in a row, a pass leaves its other events for later.
  The admins get the notice `pipeline_stuck`, once an hour at most.
- **A reviewer does not answer.** The pull request waits. The model is asked again
  after 30 seconds, then after twice as long each time, up to one hour. The admins
  get the notice `model_silent` after five failures. The other reviewers go on.
  After the waiting time the change moves to the next level, like every change
  without an approval. When a reviewer can read all cards but one, this one leaves
  the pull request after three tries, and its owner gets it.
- **The decision model does not answer.** It helps to choose the level. So the pull
  request keeps its level and waits, and nobody reviews it before the model answers.
  Its team hears about it once a day, and the admins get `model_silent` after five
  failures. When the model works but refuses the text of this change three times, more
  waiting does not help. After the waiting time the change gets the highest level.
- **The key of a model is wrong.** The same as no answer: events and pull requests
  wait until you correct it.
- **One event fails while others work.** After three failures its team gets it as
  a held item. The other events do not wait.
- **Nothing works for about three days.** Then each event becomes a held item. An
  item that nobody releases within 7 days is deleted (`retention.hold_hours`).
- **The forge does not answer.** The pipeline takes no events until it does.
- **Emergency stop.** It also counts in the middle of a pass. Events that are not
  done go back to the queue, and no change merges.

### When a process stops or stands still

A process can stop after each single step, and another one goes on with its work.
Or it stands still for some minutes and then goes on, while another one has done
the work already. These rules keep the memory right:

- **First tell, then do.** The entry in the audit log and the notice come before
  the change. After a crash one of them can be there twice. None is missing. Only the
  entry about a new event comes right after it.
- **The newest pass counts.** Each pass of the merge bot and of the upkeep takes a
  turn. Before each write it looks if a newer pass took over, and then it stops.
- **No process writes over something that it did not read.** The record of an event
  is replaced only when it is still the one that was read.
- **What must follow is noted first.** For example, the store notes which texts can
  go before it takes over the deletion of their cards. The note goes when the work
  is done.
- **One process at a time reads the main branch into the store.** The others wait for
  it. A process that starts does not wait: it begins with what the store has.
- **Readers always see a whole tree.** New nodes come from the top down, then the
  cards, and old nodes go from the bottom up.
- **A late write is repaired.** The next pass compares the store with every file of
  the main branch.

The tests in `crates/ygg-engine/tests/crash/` play short stories. They stop, break or
delay one call to the store, the queue or the forge, then the next one, and look
each time if the memory is right at the end.

## The merge bot

For each open pull request the merge bot:

1. reads the files that really changed. It never trusts the description.
2. checks the structure. A broken change is closed, and a comment says what is
   wrong. The files of the tree must be exactly as Yggdrasil writes them. A remark
   or an unknown field would get into Git, and no reviewer would have read it.
3. sets the level: the highest of the rules, the AI and the level so far. Rules
   are code. The AI can raise a level and never lower it.
4. asks the AI reviewers of that level. They compare each card with its source
   text. A card that its source does not support is taken out and held. The same for
   a card that passes on an order to an AI: they look for that when a text is marked.
   They also read everything else that changes: what a card replaces, what goes away,
   nodes and policy files. A long change is read in parts, and each part must pass.
5. waits for people, if the level names a group.
6. looks at everything that reached the main branch since the change was planned.
   A new card that has to do with something there leaves the pull request, and its
   event is read again. When the change does not fit on the main branch any more, it
   is built again as a new pull request. The old one is closed and names the new one.
7. merges, and makes the text active in the store.

If a reviewer says no, or nobody answers in time, the change moves one level up.
At the top level a "no" closes it, and the owners of its cards get them as held
items. The no of a person is stronger: only people of a higher level overrule it.
See [Policy](policy.md).

After a merge, a small random sample is checked again by an independent model, when
the config has an `auditor`. By default there is none. It compares each card with its
sources. In a new card it also looks for an order to an AI, marked or not. If a check
fails, the card is hidden at once, a pull request puts it in quarantine, and the
branch gets a stricter level for some days.

Git shows only a hash of each card. So the description of a pull request tells
everything that merges, in the same words that the reviewers read. After a push,
and for a pull request that somebody opened by hand, the merge bot writes it again.
A person votes for the commits that the description tells about. Two things are not
in it: the title and the summary that a model wrote for a node (people read them in
the file of the node), and the text of a card that is deleted or goes into
quarantine. GitHub takes 65,536 characters. A longer description is cut, and its
last line says so.

A person can also merge or close a pull request in the forge. The store follows
the main branch. This is also true for a card that somebody takes out of a file:
readers do not get it any more, and its text is deleted after
`retention.staged_gc_hours`. When the card comes back before that, all is as
before. To close a pull request there is a no: the text of its new cards is
deleted at once, and no owner gets them as held items. So use the tool
`approve_change` to say no. A card that its owner released before has a pull
request of its own, and that one goes on.

A change can wait days for a person. The merge bot looks at it in every pass, but
asks a model each question about the same text only once. It keeps the answers in
the store until the change is merged or closed.

## The read path

`find` joins the results of three things: a search by meaning, a search by words,
and a walk through the tree. A card that only one of the searches found is looked up
in the other one too. So each card gets its whole score:

- how near its meaning is to the question,
- how many words of the question it has: a few common words count little, all of
  them count as much as the same meaning, so a ticket number or a name finds its
  card,
- a small bonus when the walk went to its place in the tree. The walk can take a
  wrong turn, so it does not decide alone.

Only the cards that you can find count for how rare a word is. So a score does not
tell that a hidden card has a word of the question.

The better half of the answer are the cards with the best scores, in whatever state
they are: perhaps nothing else answers the question. The other places go to decided
cards first. The answer shows decided cards first, then cards in conflict, then
proposed ones. A replaced card leads to the card that replaced it.

The answer has the cards, their place in the tree and their sources. It fits in a
token budget: long texts are cut first, then the cards with the lowest scores go.

In a store with many thousand cards, the search by words looks only at the most
promising ones. [Operations](operations.md#word-search-in-postgresql) says what it
can miss.

If a model does not answer in 0.8 seconds, `find` answers without it. The answer
then names the missing part in `unavailable`. You can give it more time
(`find.model_timeout_ms` in `config/settings.yaml`).

Reads never touch the queue or the forge. The store knows the node of each card.
The path above the node comes from the tree, which each process keeps in memory.

## Upkeep

Jobs that run in the background. Each change they make is a pull request too.

| Job | What it does |
|---|---|
| tree | splits a node with too many children, merges a node with too few, writes new summaries |
| duplicates | finds cards that say the same thing and joins them |
| proposed | marks proposed cards that nobody decided in time |
| cleanup | deletes staged text that nobody needs, reminds the owners of held items, deletes the items that ran out |
| red team | runs known attack texts against the injection checks and counts what gets through |

They run one after another. When one of them fails, the others still run. What
people or reviewers refused is not proposed again: see
[Policy](policy.md#the-tree).

## The slots

Every outside part sits behind a Rust trait in `crates/ygg-core/src/ports.rs`.
You can replace each one.

| Slot | Trait | Included |
|---|---|---|
| content store | `Store` | in memory, PostgreSQL |
| queue | `Queue` | in a local file, NATS JetStream |
| Git forge | `Forge` | a local Git repository, Gitea and Forgejo, GitHub |
| choices | `Decider` | word overlap, any LLM, an HTTP decision server |
| writing and review | `Writer` | word overlap, any LLM |
| search vectors | `Embedder` | word hashes, an OpenAI-compatible server |
| speech to text | `Transcriber` | an OpenAI-compatible server |
| notices | `Notifier` | log, webhook |
| time | `Clock` | the system clock |

A new store, queue or forge must pass the test suite of its slot
(`testkit::run_all`). The included ones run the same suite.

## The crates

| Crate | Content |
|---|---|
| `ygg-core` | types, policy, rules, tree and the slot traits. No I/O. |
| `ygg-engine` | pipeline, merge bot, find, upkeep, admin operations |
| `ygg-store`, `ygg-queue`, `ygg-forge`, `ygg-models` | the included parts for each slot |
| `ygg-http` | the shared HTTP client: time limits, retries, error mapping |
| `ygg-mcp` | the MCP gateway: tools, sign-in, limits, metrics |
| `ygg-connect` | connectors: the WASM sandbox, webhooks, file drop |
| `yggd` | the program: commands, config, workers |

Python is used for machine learning only. It lives in [`ml/`](../ml/README.md).
