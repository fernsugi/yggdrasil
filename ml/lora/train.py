"""LoRA fine-tuning template for a decide model.

*** NEVER RUN. *** This file was written without a GPU and without a model
download. Only the data part (`build_examples`) is tested. The training part
(transformers, peft) has not been run even once. Expect to fix things.

It builds prompts from the same case format as the eval harness, so labelled
cases can be used for training. The model learns to answer with the letter of
the right option. Loss is on the answer token only. The prompt is the plain
prompt and the answer token is the one the server reads, so serve the adapter
with the transformers backend and --prompt-format plain (the default with an
adapter).

Usage:  python train.py --config config.example.yaml
Needs:  pip install torch transformers peft pyyaml
Check the license of the base model before you train or share an adapter.
"""

from __future__ import annotations

import argparse
import json
import os
import random
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from decide_server import prompt as P  # noqa: E402  (stdlib only)
from decide_server.backends.transformers_backend import label_token_ids  # noqa: E402  (stdlib only)


def build_examples(cases: list[dict], shuffle_options: bool = False, seed: int = 0) -> list[dict]:
    """One example per labelled question: {"prompt": str, "answer": "B"}.

    With shuffle_options the option order is shuffled, so the model cannot learn
    the position of the right answer. Questions without "expected" are skipped.
    """
    rng = random.Random(seed)
    out = []
    for case in cases:
        expected = case.get("expected") or {}
        for q in case["questions"]:
            if q["id"] not in expected:
                continue
            options = list(q["options"])
            if shuffle_options:
                rng.shuffle(options)
            idx = options.index(expected[q["id"]])
            out.append({
                "prompt": P.plain_prompt(case["state"], q["prompt"], options),
                "answer": P.label(idx),
                "n_options": len(options),
            })
    return out


def answer_token_id(tok, idx: int, n_options: int) -> int:
    """The token id of the answer label. It is the same id the transformers
    backend reads at serving time (label_token_ids), so train and serve agree."""
    return label_token_ids(tok, n_options)[idx]


def load_jsonl(path: str) -> list[dict]:
    with open(path, encoding="utf-8") as fh:
        return [json.loads(line) for line in fh if line.strip() and not line.startswith("#")]


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--config", required=True)
    args = ap.parse_args(argv)

    # Heavy imports are here on purpose: the data part above needs none of them.
    import yaml
    import torch  # noqa: F401
    from peft import LoraConfig, get_peft_model
    from transformers import (AutoModelForCausalLM, AutoTokenizer, Trainer,
                              TrainingArguments)

    with open(args.config, encoding="utf-8") as fh:
        cfg = yaml.safe_load(fh)
    cases = [c for path in cfg["cases"] for c in load_jsonl(path)]
    examples = build_examples(cases, cfg.get("shuffle_options", True), cfg.get("seed", 0))
    if not examples:
        raise SystemExit("no labelled questions in the cases")

    tok = AutoTokenizer.from_pretrained(cfg["base_model"])
    if tok.pad_token is None:
        tok.pad_token = tok.eos_token
    model = AutoModelForCausalLM.from_pretrained(cfg["base_model"])
    lora = cfg["lora"]
    model = get_peft_model(model, LoraConfig(
        r=lora["r"], lora_alpha=lora["alpha"], lora_dropout=lora["dropout"],
        target_modules=lora["target_modules"], task_type="CAUSAL_LM"))

    def encode(ex: dict) -> dict:
        p = tok(ex["prompt"], add_special_tokens=True)["input_ids"]
        a = [answer_token_id(tok, P.LABELS.index(ex["answer"]), ex["n_options"])]
        return {"input_ids": p + a, "labels": [-100] * len(p) + a}

    data = [encode(e) for e in examples]

    class DS(torch.utils.data.Dataset):
        def __len__(self): return len(data)
        def __getitem__(self, i): return data[i]

    def collate(batch):
        n = max(len(b["input_ids"]) for b in batch)
        ids = [b["input_ids"] + [tok.pad_token_id] * (n - len(b["input_ids"])) for b in batch]
        lab = [b["labels"] + [-100] * (n - len(b["labels"])) for b in batch]
        att = [[1] * len(b["input_ids"]) + [0] * (n - len(b["input_ids"])) for b in batch]
        return {"input_ids": torch.tensor(ids), "labels": torch.tensor(lab),
                "attention_mask": torch.tensor(att)}

    t = cfg["train"]
    targs = TrainingArguments(
        output_dir=cfg["output_dir"], num_train_epochs=t["epochs"],
        per_device_train_batch_size=t["batch_size"], learning_rate=t["learning_rate"],
        logging_steps=10, save_strategy="epoch", report_to=[])
    Trainer(model=model, args=targs, train_dataset=DS(), data_collator=collate).train()
    model.save_pretrained(cfg["output_dir"])
    print("adapter saved to", cfg["output_dir"])
    return 0


if __name__ == "__main__":
    sys.exit(main())
