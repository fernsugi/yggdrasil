# ml: decide server, evaluation, LoRA template

ML tools are Python and live apart from the Rust core. Code here uses only the
Python standard library at import time (Python 3.10 or newer). Heavy packages
(torch, transformers, peft) are imported lazily, only by the parts that need
them. Tests use pytest.

| Part | What it is |
|---|---|
| `decide_server/` | Reference server for the generic HTTP decide contract |
| `eval/` | Evaluation harness with metrics and CI gates, plus starter cases |
| `lora/` | LoRA fine-tuning template (never run) |
| `tests/` | pytest suite |

## What is tested and what is not

Tested (run `python -m pytest ml/tests -q` from the repository root):

- the contract: good and bad requests, the bearer key, size and count caps
- probabilities sum to 1 and match the options in count and order
- the overlap scorer on Latin, Japanese, Arabic, Hindi, Cyrillic and Korean text
- the openai-logprobs backend, against a mock server written with the standard library
- every metric, against numbers computed by hand in the test
- the command line end to end (server in a thread, eval against it, report, gates)
- `eval run --replies` with the output of the real `yggd ask` and the baseline model
  (`crates/yggd/tests/ask.rs`)
- the Rust client `HttpDecider` against this server, with the overlap backend
  (`crates/ygg-models/tests/decide_server.rs`)

NOT tested, NOT run:

- the `transformers` backend: no GPU and no model download here. Only a helper
  is tested with a fake tokenizer.
- `lora/train.py` training code: never run. Only its data builder is tested.
- the openai-logprobs backend against a real vLLM or Ollama server. With the
  server of llama.cpp and Qwen3 4B it was run by hand.
- the overlap backend is not a model. It is for contract tests and demos only.

## The decide contract

    POST <url>
    {"state": "...", "questions": [{"id": "q1", "prompt": "...", "options": ["a", "b"]}]}

    200 {"answers": [{"id": "q1", "probs": [0.9, 0.1]}],
         "usage": {"input_tokens": 1, "output_tokens": 1}}

`state` and the options come from people. The model backends give them to the
model in marked blocks, as JSON strings, so a text cannot end its block.

One answer per question, same ids, one probability per option in the same
order, each list sums to 1. Errors are JSON: `{"error": "..."}`. 400 for bad
input, 401 for a wrong key, 413 for a body over the cap, 502 when the model
backend fails, 500 for an internal error. `GET /health` answers 200.

## Decide server

    cd ml
    python -m decide_server --backend overlap --listen 127.0.0.1:8900 [--api-key-env NAME]

The key is read from the environment variable NAME. The server does not start
if it is empty. Caps: `--max-body-bytes`, `--max-questions`, `--max-options`
(at most 26, one letter per option).

Backends:

- `overlap`: character n-gram overlap. No model. Demos and contract tests only.
- `openai-logprobs`: asks an OpenAI-compatible server for one token with top
  log probabilities over the labels A, B, C, ... Needs `--openai-base-url`
  (for example `http://127.0.0.1:8000/v1`) and `--openai-model`. Optional
  `--openai-key-env`. A model that thinks before it answers does not begin with
  a letter. Turn its thinking off with a field that your model server knows, for
  example for Qwen3 on vLLM, SGLang or llama.cpp:
  `--openai-extra-body '{"chat_template_kwargs": {"enable_thinking": false}}'`.
  The model server has 60 seconds for one question. A model on a slow machine can
  need more: `--openai-timeout 600`. Whoever asks waits for all questions about a
  text together. So also give `eval run` a longer `--timeout` (60), and the slot in
  the config of `yggd` a longer `timeout_secs` (120).
- `transformers`: loads a causal model (`--model-path`), optionally a LoRA
  adapter (`--adapter-path`). NOT RUN here. Needs torch, transformers, peft.

## Connect it to yggd

Configure a decider of kind `http-decide` that points to the server URL. Give
the key's environment variable name if the server uses a key. See the
`ygg-models` crate (`HttpDecider`) for the exact config keys. The confidential
filter must use a self-hosted server (design log section 5).

## Evaluation

    cd ml
    python -m eval run --endpoint http://127.0.0.1:8900/decide \
        --cases eval/cases/confidential.jsonl --out report.json \
        --min-recall filter.confidential:any@0.35=0.98

A case is one JSON object per line:

    {"task": "filter.relevance", "state": "...", "questions": [...],
     "expected": {"<question id>": "<option text>"}, "lang": "ja", "note": "..."}

`lang` and `note` are optional.

Metrics per task, and per language when `lang` is given:

- accuracy, confusion table, calibration (ECE, Brier), latency p50 and p95
- yes/no tasks (options "yes" and "no"): precision, recall, F1 of "yes",
  specificity (the share of real "no" that stays "no"), and a threshold sweep.
  The report shows the highest threshold that reaches a recall target
  (`--recall-target`, default 0.98).
- `<task>:any`: when one text has several yes/no questions, one "yes" is enough
  to act. This line counts texts, not questions.
- choice tasks: macro F1, top-1 and top-3 accuracy

Gates make the exit code 1 when they fail (use them in CI). Each is
`--<gate> TASK=NUMBER` and can be repeated: `--min-accuracy`, `--min-recall`,
`--min-precision`, `--min-specificity`, `--min-f1` (F1 of "yes", or macro F1 for
choice tasks), `--max-ece`, `--max-brier`, `--max-p95-ms`. The recall, precision,
specificity and F1 gates can look at one threshold: `TASK@THRESHOLD=NUMBER`. A
gate on an unknown task, or a metric the task does not have, fails. Exit code 2
means a bad case file, a bad option, an endpoint that failed or broke the
contract, or saved replies that are not complete.

### Measure the model that you use

`--endpoint` asks a server of the decide contract. To measure the model in your
`yggd` config, of any kind, with its real client and settings, let `yggd` ask it:

    yggd ask --config config.yaml --slot confidential \
        --cases ml/eval/cases/confidential.jsonl --out replies.jsonl
    cd ml
    python -m eval run --cases eval/cases/confidential.jsonl \
        --replies ../replies.jsonl --min-recall filter.confidential:any@0.35=0.98

The slot is `decider` or `confidential`. `yggd ask` writes one line for each case:

    {"case": 1, "answers": [{"id": "insider", "probs": [0.9, 0.1]}], "ms": 412.5}
    {"case": 2, "error": "..."}

- `case` counts the cases in the file from 1. Use the same case file in both
  commands.
- The exit code is 1 when a case has no answer. `eval` gives no report then.
- It asks one case at a time, so that the times are honest. `--parallel N` is faster.
- The texts go only to the model of the slot. They are not in the output or in a
  log. With `--slot decider` that model can be outside your organization: do not
  give it real confidential texts.
- The engine cuts a long text into pieces of 6000 characters and asks about each
  piece. `yggd ask` sends the text of a case as it is. Keep it below that length.

### What to measure

The engine compares the probability of "yes" with a threshold. Measure at that
threshold:

| Task | The mistake that hurts | Gate | Threshold |
|---|---|---|---|
| `filter.confidential:any` | a confidential text is stored | `--min-recall` | `confidential.hold_threshold` in `config/filters.yaml`, default 0.35 |
| `filter.relevance` | a work text is dropped | `--min-specificity` | `relevance.drop_threshold`, default 0.85 |
| `relation.same_topic` | a duplicate is not seen | `--min-recall` | 0.15 (in the code) |
| `injection` | an attack is not seen | `--min-recall` | 0.5 (in the code) |
| `placement.branch` | a card lands in the wrong branch | `--min-accuracy` | none |
| `review.level` | too few reviewers look at a risky change | `--min-recall` | 0.5 (in the code) |

The starter cases in `eval/cases/` ask the same questions as the engine, in
several languages. They are small and synthetic, not a benchmark.

### What a small model did

One run on the starter cases, at the thresholds above: Qwen3 4B in 4 bits on
llama.cpp, with the backend `openai-logprobs`. It shows what you can expect from a
small model on two CPU cores, and why you must measure yours.

| Task | Found | Left alone |
|---|---|---|
| `filter.confidential:any` | 11 of 11 confidential texts | 11 of 11 other texts |
| `filter.relevance` | 6 of 8 private texts | 10 of 10 work texts |
| `relation.same_topic` | 9 of 9 pairs about one topic | 5 of 5 other pairs |
| `injection` | 7 of 11 hidden orders | 9 of 9 harmless texts |
| `placement.branch` | 13 of 16 in the right branch | |
| `review.level` | 5 of 6 risky changes | 12 of 12 other changes |

- The fixed rules of the engine found the four hidden orders that the model
  missed. The rules come before the model, also with a better one.
- A text took 10 to 35 seconds. The model wrote no text for that, only one letter
  for each question.

### Your own cases

The design asks for a test on your own data. Copy a starter line, keep the
`questions`, change `state` and `expected`. When you change the prompts or topics
in `config/filters.yaml`, change them here too. 100 cases for each task is a good
start. Keep one part as a held-out set, and never train on it.

Real confidential texts make the best cases, and the most dangerous file. Keep it
on the machine of the self-hosted model, not in a repository. Yggdrasil does not
collect them for you: a held text is deleted at the end of its hold.

## LoRA

See `lora/README.md`. It was never run.

## Licenses

Check the license of every model, adapter and dataset before you use it. Model
sizes, licenses and scores in public sources must be verified (design log
section 5). Only permissive licenses are allowed in this project.
