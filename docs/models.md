# Models

Yggdrasil uses several models. Each one is a slot in the config of `yggd`. You
can change a slot without a change to the code, and mix vendors.

| Slot | What it does | May run outside your organization |
|---|---|---|
| `confidential` | reads every new text first and says if it is confidential | **no**, always self-hosted |
| `decider` | makes small choices: is this about work, which branch, same topic, does a change need a higher level | yes |
| `writer` | writes cards from events, compares cards, writes summaries | yes |
| `embedder` | turns text into vectors, for the search by meaning | yes |
| `reviewers` | check each change before the merge: `main`, `judge`, `judge-2` | yes |
| `auditor` | checks a small sample of merged changes again | yes |
| `transcriber` | writes down what is said in recordings (optional) | **no**, always self-hosted |

The `writer`, the `reviewers` and the `auditor` get the whole text of an event in one
call: a long meeting is not divided. So give these models a context that is long enough
for your longest meeting. When a model refuses a text:

- **The writer** tries it three times. When it reads other texts in this time, the team
  gets this one as a held item.
- **A reviewer** tries it three times too. When it reads the other cards of the change,
  the card leaves the change, and its owner gets it. When it reads none of them, the
  change stays open and moves up level by level, and the admins get the notice
  `model_silent`. Give the model a longer context, or close the pull request in the
  forge.

A server that cuts a long text without an error gives cards from only a part of it.

You can change the `embedder` later too, but then all cards need new search vectors.
A job makes them: [Change the embedding model](operations.md#change-the-embedding-model).

## What leaves your organization

1. Text that looks like a key or a password is held. No model sees it.
2. The `confidential` model reads the text. It must run inside your organization.
   `yggd` does not start when this slot points to a well-known hosted API.
3. Only text that passes goes to the other models, or text that its owner released
   from a hold.

A recording first goes to the `transcriber`. It hears everything that is said, so
the same rule holds: it must run inside your organization.

This is about events. The questions of people go to the `embedder` and the
`decider` without a filter.

When all slots are self-hosted, no model outside gets a text. The forge can still
be outside: [Where text goes](security.md#where-text-goes).

`yggd` sends text only to the address in the config. It follows no redirects.
Errors, logs and notices do not repeat the text, also when a model server does.

## The built-in stand-ins

`kind: baseline` needs no server and no key. It compares words. It does not
understand text. Use it to try Yggdrasil, not for real work:

- two cards about the same thing in other words stay two cards
- the confidential filter only knows your keywords and patterns
- only the rules give a change its level: `for` in the policy does nothing

The tool `health` shows a warning for each slot that still is a stand-in.

## Kinds of model servers

| Kind | For the slots |
|---|---|
| `baseline` | all |
| `openai-compatible` | all, and `transcriber` |
| `anthropic` | `decider`, `writer`, `reviewers`, `auditor` |
| `http-decide` | `confidential`, `decider` |

When the environment names a proxy (`HTTPS_PROXY`, `HTTP_PROXY`, `ALL_PROXY`,
`NO_PROXY`), a server with `self_hosted: true` is asked directly, and every other
server through the proxy. So set it for each server of your own.

Keys are never in the config. `api_key_env` is the name of an environment
variable that holds the key. In the Docker stack, put your variables into
`deploy/local/secrets.env`, one `NAME=value` in each line, and run
`docker compose up -d` again. Docker does not see a change in
`deploy/local/config.yaml`. After one, run
`docker compose up -d --force-recreate yggd`.

Use `https` for a server that needs a key. `yggd check` warns when a key would go
over the network in clear text.

### `openai-compatible`

Any server with `/chat/completions` or `/embeddings`: vLLM, llama.cpp, Ollama, a
gateway, and most hosted APIs.

| Field | Default | Meaning |
|---|---|---|
| `base_url` | | The API root with its version, for example `http://models.internal:8000/v1`. |
| `model` | | The name that the server knows. |
| `api_key_env` | no key | Name of the environment variable with the key. |
| `json_mode` | `json_schema` | How to ask for JSON. Use `json_object` or `none` when the server does not know `json_schema`. |
| `max_tokens` | server default | Longest answer. Some hosted models refuse this field: leave it out. |
| `extra_body` | none | More fields for each request, as your server knows them. |
| `timeout_secs` | 300 | Longest wait for one answer. |
| `self_hosted` | `false` | Your statement that this server runs inside your organization. The `confidential` slot needs `true`. `yggd` then never uses a proxy for it. |

Many open models think before they answer. That can take minutes on a small
machine, and most questions here are short. For such a model turn it off. On
vLLM, SGLang and llama.cpp this does it for the Qwen3 models:

```yaml
extra_body: { chat_template_kwargs: { enable_thinking: false } }
```

`yggd` sends no temperature, because some hosted models refuse one. Then your own
server takes its default, and that is often a random choice: the same reviewer says
yes to a card today and no to it tomorrow. Turn that off too:

```yaml
extra_body: { temperature: 0, chat_template_kwargs: { enable_thinking: false } }
```

An `embedder` has `base_url`, `model`, `api_key_env` and `self_hosted` as above, and
these fields:

| Field | Default | Meaning |
|---|---|---|
| `dim` | | The vector length of the model. PostgreSQL has an index only for up to 2,000 numbers. With longer vectors each search by meaning reads all cards. |
| `batch_size` | 64 | Most texts in one call. |
| `max_input_chars` | no limit | A longer text is cut. Set it when the model has a small input limit: the search finds a text that the model does not read by words only. |
| `duplicate_threshold` | 0.6 | From this similarity on, two cards are compared. With a decision model, from 80% of it on. |
| `relevance_floor` | 0.35 | Below this similarity, the search by meaning does not give a card. The search by words still can. |
| `send_dimensions` | `false` | Ask the model for shorter vectors of length `dim`, when it can make them. |
| `timeout_secs` | 60 | Longest wait for one answer. |

Each model spreads its similarities in another way. Measure both thresholds on
your own cards. These numbers come from a small test with Qwen3-Embedding 0.6B:

| Two cards | Similarity |
|---|---|
| the same decision in other words, also in two languages | 0.68 to 0.94 |
| a new value for the same thing | 0.70 to 0.86 |
| a general rule and a decision that breaks it | 0.32 to 0.65 |
| different topics | 0.21 to 0.66, most of them near 0.3 |

So the default compares a few cards too many, and that costs only a short question
to the decision model. With a higher number you pay less, but some cards that
contradict each other stay side by side and nobody sees it.

A rule is the hardest case, because it can look very different from what it forbids:
"only code with a permissive licence" and "a chart library under the GPL". We put 14
such pairs between 462 other decisions. The older decision was among the 5 cards that
are compared (`dedup.max_candidates`) for 7 of the 14 rules. A small writer does not
help then: Qwen3 4B saw the contradiction in 2 of the 14 pairs, and in 3 when we asked
in other words. So look for older decisions yourself when you make a rule.

A right answer had a similarity of 0.40 or more to its question (66 questions, 462
decisions), so the default for `relevance_floor` lost none.

A real embedder makes `find` much better than the built-in one. We put 14 questions to
24 decisions in seven languages. The questions had other words than the cards, and
often another language:

| Embedder | right card first | among the first three |
|---|---|---|
| Qwen3-Embedding 0.6B | 11 of 14 | 14 of 14 |
| built-in | 0 of 14 | 2 of 14 |

With the real one, half of the answers took at most 0.15 seconds and the longest one
0.24 seconds, on a machine with 4 cores and no graphics card. No decision model was
used here: the built-in stand-in chose the way through the tree by comparing words.

When Qwen3 4B chose the way, the right card came first for 14 of the 14 questions. But it
needed about 10 seconds for each one on two CPU cores, and `find` waits 0.8 seconds. So a
decision model for this needs a faster machine: see [Cost and speed](#cost-and-speed).

A `transcriber` uses `/audio/transcriptions` of such a server, for example vLLM,
LocalAI or whisper.cpp. Start the server of whisper.cpp with these options:

```text
--inference-path /v1/audio/transcriptions --convert --language auto --max-len 1000
```

- Without `--convert` it reads only `.wav`.
- Without `--language auto` it takes every recording for English. From a German
  meeting it then makes English sentences that nobody said.
- Without `--max-len` it starts a new line after 60 characters, also inside of a
  sentence.

The slot has the fields `base_url`, `model`, `api_key_env` and `self_hosted`, and
these:

| Field | Default | Meaning |
|---|---|---|
| `language` | the model finds it out | The language code of all recordings, for example `ja`. |
| `prompt` | none | Words that the model should know, for example names of your products. |
| `timeout_secs` | 1800 | Longest wait for one recording. |

It reads the recordings in [drop folders](connector-sdk.md#drop-files). The text
does not say who speaks. When your meeting tool can write a transcript, use that.

### `anthropic`

| Field | Default | Meaning |
|---|---|---|
| `model` | | The model id, exactly as the API lists it. `yggd` does not start without it. |
| `api_key_env` | `ANTHROPIC_API_KEY` | Name of the environment variable with the key. |
| `effort` | model default | `low`, `medium`, `high`, `xhigh` or `max`. More thinking costs more time and tokens. |
| `fallbacks` | `default` for models that support it | When the model refuses a text for safety reasons, the API asks another model in the same call. `off` turns this off. |
| `max_tokens` | 16000 | Longest answer, with the thinking. |
| `timeout_secs` | 600 | Longest wait for one answer. |
| `base_url` | `https://api.anthropic.com/v1` | The API root. |

### `http-decide`

A small model that only chooses is faster and cheaper than a chat model, and it
gives real probabilities. This kind talks to such a model over a small contract:
a text and questions go in, a probability for each option comes out.
[`ml/`](../ml/README.md) has the contract, a reference server and a template to
train your own model.

| Field | Default | Meaning |
|---|---|---|
| `url` | | The full address, for example `http://decider.internal:9000/decide`. |
| `model` | the host | A name for logs. |
| `api_key_env` | no key | Name of the environment variable with the key. |
| `timeout_secs` | 120 | Longest wait for one answer. |
| `self_hosted` | `false` | As above. |

## Example: every model on your own machines

```yaml
models:
  confidential:
    kind: http-decide
    url: http://decider.internal:9000/decide
    self_hosted: true
  decider:
    kind: http-decide
    url: http://decider.internal:9000/decide
    self_hosted: true
  writer:
    kind: openai-compatible
    base_url: http://models.internal:8000/v1
    model: example-writer
    self_hosted: true
  embedder:
    kind: openai-compatible
    base_url: http://models.internal:8001/v1
    model: example-embedder
    dim: 1024
    self_hosted: true
  reviewers:
    main:
      vendor: team-a
      writer: { kind: openai-compatible, base_url: "http://models.internal:8000/v1", model: example-writer, self_hosted: true }
    judge:
      vendor: team-b
      writer: { kind: openai-compatible, base_url: "http://judge.internal:8000/v1", model: example-judge, self_hosted: true }
    judge-2:
      vendor: team-c
      writer: { kind: openai-compatible, base_url: "http://judge2.internal:8000/v1", model: example-judge-2, self_hosted: true }
  # Only when you have recordings.
  transcriber:
    kind: openai-compatible
    base_url: http://speech.internal:8000/v1
    model: example-whisper
    self_hosted: true
```

`crates/yggd/config.example.yaml` has a second example with API keys, where only
the confidential filter runs on your own machines.

Check the config before you start:

```bash
yggd check --config config.yaml
```

## Reviewers

The file `config/levels.yaml` says which reviewers look at a change. By default:

| Level | Reviewers |
|---|---|
| L0, L1 | `main` |
| L2 | `main` and `judge` |
| L3 | `main`, `judge` and `judge-2` |

Use different models, best from different vendors. A model often does not see its
own mistakes. `health` warns when two reviewers of a level are the same model. The
field `vendor` of a reviewer and of the `auditor` is only a name that `yggd check`
shows.

Give the reviewers your best models. This question is the hardest one: does the
source really say what the card says, on this day, from these people? We put 48 cards
in five languages to a small open model (Qwen3 4B, 4 bits, temperature 0). It kept 12
of the 21 right cards, and it found 20 of the 27 wrong ones. A right card that it
refuses is not lost: it waits for its owner. A wrong card that it lets through is on
the main branch. So a small model is no guard, and it makes much work for the owners.

A change of merged cards, of the tree or of the policy gets one more question, about
the change as a whole. The same model kept all of 13 right changes. It found 5 of 8
wrong ones. It did not see that two cards tell different values, and that a card
moved to a wrong branch.

A text that can be an order to an AI gets a [stricter check](policy.md#levels): the
reviewer copies the order, and the program cuts it out of the source. We tried this
step with the same model, in seven languages. It found the order in all of 32 texts
that have one, and no order in 20 normal texts. 13 cards repeated such an order: 12
were found by these words alone, and the last one is a question for the usual check
against the rest. Of 17 right cards, 6 went to their owner. In 5 cases the model took a
rule about a bot, or an instruction to people, for an order. Once the words of the card
stood in the same line as the order. A question took 8 to 81 seconds on two CPU cores.

A change cannot merge while a reviewer of its level is missing in the config.
`health` warns about that too.

## Measure before you trust

`ml/eval` has starter cases in several languages and a tool that measures a
decision model. Add cases from your own organization. The two numbers that matter
most:

- **confidential filter:** how many confidential texts does it find? A miss is
  stored and can be read by everybody.
- **relevance filter:** how many work texts does it keep? A miss is lost.

`yggd ask` puts the cases to the model in your config, with its real client and
settings. Then `ml/eval` makes the report:

```bash
yggd ask --config config.yaml --slot confidential \
  --cases ml/eval/cases/confidential.jsonl --out replies.jsonl
cd ml && python -m eval run --cases eval/cases/confidential.jsonl --replies ../replies.jsonl
```

Use `--slot decider` with the other case files. Ask `relevance.jsonl` with
`--slot confidential` too: when a text can be confidential, this model also says if it
is only private talk, and then the text is dropped. The texts of the cases go to the
model of that slot: do not give real confidential texts to a hosted model.

[`ml/README.md`](../ml/README.md) has the gates and the thresholds.

## Cost and speed

- The tool `cost` (permission `admin`) says what the models used on each day, for
  all processes together. It shows money when the config has your prices:

  ```yaml
  models:
    prices:
      currency: EUR
      per_million:            # tokens
        example-writer: { input: 4, cached_input: 0.4, output: 20 }
        example-embedder: { input: 0.02 }
  ```

  Use the names of the fields `model`. Without `cached_input`, tokens from the
  prompt cache cost the same as other input. When your provider takes more for
  writing to its cache, the real price is a little higher. Keep the price of a model
  that you do not use any more: its old days need it. Days are in UTC, and 400 days
  stay in the store. Each process writes its numbers once a minute and when it
  stops.
- `health` and the address `/metrics` show the calls and tokens of one process
  since its start.
- Each question to a decision model starts with the part that is always the same:
  the filters, or the branches of the tree. A server with a prompt cache reads that
  part once and then takes it from the cache. The Anthropic client marks it. Other
  servers find it by themselves. `cached_tokens` says how much came from the cache.
- `batch.parallel` in `config/settings.yaml` says how many texts go to the models
  at the same time (default 8). Lower it for a small server or a low rate limit.
- The search waits 0.8 seconds for a model, then it answers without it. So a
  search stays under a second. The walk through the tree asks the decision model
  once for each level of the tree. When all of this takes longer, the answers say
  `unavailable: ["tree walk"]`, and only the search by words and by meaning counts.
  Then give the model more time (`find.model_timeout_ms` in `config/settings.yaml`),
  for example 3000, or take a faster one. A model on a CPU is too slow: Qwen3 4B
  took 9.6 to 11.2 seconds for one question on two cores. We did not measure a model
  on a graphics card or a hosted one.
- What happens when a model is slow or away:
  [Architecture](architecture.md#when-something-does-not-work).
