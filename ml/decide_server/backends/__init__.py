"""Scorers: the backends behind the decide server."""

from __future__ import annotations

from dataclasses import dataclass

from ..contract import Question


class BackendError(RuntimeError):
    """The backend failed (network, bad reply). The server answers 502."""


@dataclass(frozen=True)
class Scored:
    probs: list[float]
    input_tokens: int = 0
    output_tokens: int = 0


class Scorer:
    """One question in, one probability per option out (same order)."""

    name = "scorer"
    # The most options one question may have. None means no own limit.
    max_options: int | None = None

    def score(self, state: str, question: Question) -> Scored:  # pragma: no cover
        raise NotImplementedError
