"""Overlap backend: no dependencies, no model.

FOR CONTRACT TESTS AND DEMOS ONLY. It does not understand text. It counts
shared character n-grams between (state + prompt) and each option. Do not use
it to decide anything real.

Character n-grams need no word splitting, so it works for any script.
"""

from __future__ import annotations

import math
import unicodedata

from ..contract import Question
from . import Scored, Scorer


def _norm(text: str) -> str:
    return " ".join(unicodedata.normalize("NFKC", text).casefold().split())


def ngrams(text: str, sizes: tuple[int, ...] = (2, 3)) -> set[str]:
    t = _norm(text)
    out: set[str] = set()
    for n in sizes:
        out.update(t[i : i + n] for i in range(len(t) - n + 1))
    if not out and t:
        out.add(t)  # text shorter than the smallest n
    return out


class OverlapScorer(Scorer):
    name = "overlap"

    def __init__(self, sharpness: float = 6.0) -> None:
        self.sharpness = sharpness

    def score(self, state: str, question: Question) -> Scored:
        context = ngrams(state + " " + question.prompt)
        sims = []
        for option in question.options:
            grams = ngrams(option)
            sims.append(len(grams & context) / len(grams) if grams else 0.0)
        top = max(sims)
        exps = [math.exp(self.sharpness * (s - top)) for s in sims]
        total = sum(exps)
        return Scored([e / total for e in exps])
