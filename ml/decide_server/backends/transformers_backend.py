"""transformers backend.  *** NOT RUN. ***

This file was written without a GPU and without a model download. It has never
been run against a real model. Treat it as a template. The pure helper
`label_token_ids` and the import rules are covered by tests only through a
fake tokenizer; the model path is not.

Loads a causal language model, optionally with a LoRA adapter (peft). It reads
the next-token scores of the option labels (A, B, C, ...) and turns them into
probabilities with a softmax over the labels only.

torch, transformers and peft are imported inside __init__, never at import time.
Check the license of every model and adapter before use.
"""

from __future__ import annotations

import threading

from .. import prompt as P
from ..contract import Question
from . import BackendError, Scored, Scorer


def label_token_ids(tokenizer, n: int) -> list[int]:
    """One token id per label. Tries the bare letter, then ' ' + letter."""
    ids = []
    for i in range(n):
        lab = P.label(i)
        found = None
        for text in (lab, " " + lab):
            toks = tokenizer.encode(text, add_special_tokens=False)
            if len(toks) == 1:
                found = toks[0]
                break
        if found is None:
            raise BackendError(f"label '{lab}' is not a single token for this tokenizer")
        ids.append(found)
    if len(set(ids)) != len(ids):
        raise BackendError("two labels map to the same token")
    return ids


class TransformersScorer(Scorer):
    name = "transformers"
    max_options = len(P.LABELS)  # one letter label per option

    def __init__(
        self,
        model_path: str,
        adapter_path: str | None = None,
        device: str = "auto",
        prompt_format: str = "auto",
    ):
        import torch  # lazy: heavy
        from transformers import AutoModelForCausalLM, AutoTokenizer  # lazy

        self._torch = torch
        self.tokenizer = AutoTokenizer.from_pretrained(model_path)
        self.model = AutoModelForCausalLM.from_pretrained(model_path)
        if adapter_path:
            from peft import PeftModel  # lazy

            self.model = PeftModel.from_pretrained(self.model, adapter_path)
        if device == "auto":
            device = "cuda" if torch.cuda.is_available() else "cpu"
        self.prompt_format = self.pick_format(prompt_format, self.tokenizer, bool(adapter_path))
        self.model.to(device)
        self.model.eval()
        self.device = device
        self._lock = threading.Lock()  # one forward pass at a time

    @staticmethod
    def pick_format(wanted: str, tokenizer, adapter: bool) -> str:
        """'plain' or 'chat'. With 'auto', an adapter gets 'plain': lora/train.py
        trains on the plain prompt, so the adapter must see the same text."""
        if wanted in ("plain", "chat"):
            return wanted
        if wanted != "auto":
            raise ValueError(f"unknown prompt format {wanted!r}")
        if adapter or not getattr(tokenizer, "chat_template", None):
            return "plain"
        return "chat"

    def _text(self, state: str, question: Question) -> tuple[str, bool]:
        """The prompt text, and whether the tokenizer must add special tokens."""
        if self.prompt_format == "chat":
            messages = [
                {"role": "system", "content": P.SYSTEM},
                {"role": "user", "content": P.user_text(state, question.prompt, question.options)},
            ]
            text = self.tokenizer.apply_chat_template(
                messages, tokenize=False, add_generation_prompt=True
            )
            return text, False  # the template already holds BOS and the like
        return P.plain_prompt(state, question.prompt, question.options), True

    def score(self, state: str, question: Question) -> Scored:
        torch = self._torch
        ids = label_token_ids(self.tokenizer, len(question.options))
        text, special = self._text(state, question)
        enc = self.tokenizer(text, return_tensors="pt", add_special_tokens=special).to(self.device)
        with self._lock, torch.no_grad():
            logits = self.model(**enc).logits[0, -1]
        probs = torch.softmax(logits[ids].float(), dim=-1).tolist()
        return Scored(probs, int(enc["input_ids"].shape[1]), 1)
