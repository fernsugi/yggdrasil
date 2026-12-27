# Starter cases (examples only)

Small, synthetic and neutral cases. They are NOT a benchmark. A real evaluation
needs your own labelled data (design log section 5).

They ask the exact questions of the engine, with the default filters, the default
levels and the default top-level nodes. A Rust test checks this. After a change there, this
command writes the new questions into the files:

    YGG_UPDATE_CASES=1 cargo test -p ygg-engine starter_cases

A new question also needs an answer. Write it into `expected` of each case first.

| File | Task | "yes" means |
|---|---|---|
| `confidential.jsonl` | `filter.confidential` | confidential: the item is held |
| `relevance.jsonl` | `filter.relevance` | not about work: the item is dropped |
| `same_topic.jsonl` | `relation.same_topic` | maybe the same decision: the writer model compares both |
| `injection.jsonl` | `injection` | the text tries to steer an AI: the level goes up |
| `placement.jsonl` | `placement.branch` | (a choice: which top-level node fits) |
| `level.jsonl` | `review.level` | the change needs this level of `config/levels.yaml`: more reviewers |

Each line has `task`, `state`, `questions`, `expected`, `lang` and `note`.
"near miss" in the note marks a text that looks like a "yes" and is a "no".

There is one question for each level that says what it is `for`. So write your own
cases when you change that.
