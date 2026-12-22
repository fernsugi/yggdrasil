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

NOT tested, NOT run:

- the `transformers` backend: no GPU and no model download here. Only a helper
  is tested with a fake tokenizer.
- `lora/train.py` training code: never run. Only its data builder is tested.
- the openai-logprobs backend against a real vLLM, llama.cpp or Ollama server.
- the Rust client `HttpDecider` against this server.
- the overlap backend is not a model. It is for contract tests and demos only.

## The decide contract

    POST <url>
    {"state": "...", "questions": [{"id": "q1", "prompt": "...", "options": ["a", "b"]}]}

    200 {"answers": [{"id": "q1", "probs": [0.9, 0.1]}],
         "usage": {"input_tokens": 1, "output_tokens": 1}}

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
  `--openai-key-env`.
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
        --min-recall filter.confidential=0.98

A case is one JSON object per line:

    {"task": "filter.confidential", "state": "...", "questions": [...],
     "expected": {"<question id>": "<option text>"}, "lang": "ja", "note": "..."}

`lang` and `note` are optional. Without `expected`, the line has the shape of a
recorded decide call, so recorded calls can become cases after someone labels
them. The switch that records calls on the Rust side is planned by the lead and
does not exist yet.

Metrics per task, and per language when `lang` is given:

- accuracy, confusion table, calibration (ECE, Brier), latency p50 and p95
- yes/no tasks (options "yes" and "no"): precision, recall, F1 of "yes", and a
  threshold sweep. The report shows the highest threshold that reaches a recall
  target (`--recall-target`, default 0.98). The two filters have opposite
  defaults: the confidential filter needs high recall for "confidential", the
  relevance filter needs high recall for "keep". In the starter cases "yes"
  means "confidential" or "keep".
- choice tasks: macro F1, top-1 and top-3 accuracy (placement is a choice
  among child nodes)

Gates make the exit code 1 when they fail (use them in CI). Each is
`--<gate> TASK=NUMBER` and can be repeated: `--min-accuracy`, `--min-recall`,
`--min-precision`, `--min-f1` (F1 of "yes", or macro F1 for choice tasks),
`--max-ece`, `--max-brier`, `--max-p95-ms`. A gate on an unknown task, or a
metric the task does not have, fails. Exit code 2 means a bad case file, a
bad option, or an endpoint that failed or broke the contract.

Starter cases are in `eval/cases/`: confidential filter, relevance filter,
duplicate relation (new, duplicate, update, conflict) and placement. They are
small, synthetic examples in several languages. They are not a benchmark.
Real evaluation needs the organization's own labelled data (design log
section 5). Use a held-out set, never the training cases.

## LoRA

See `lora/README.md`. It was never run.

## Licenses

Check the license of every model, adapter and dataset before you use it. Model
sizes, licenses and scores in public sources must be verified (design log
section 5). Only permissive licenses are allowed in this project.
