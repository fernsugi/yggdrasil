"""The HTTP decide contract: request checks and answer building.

Request:  {"state": str, "questions": [{"id": str, "prompt": str, "options": [str, ...]}]}
Response: {"answers": [{"id": str, "probs": [float, ...]}], "usage": {...}}
"""

from __future__ import annotations

import json
import math
from dataclasses import dataclass


class ContractError(ValueError):
    """The request breaks the contract. The server answers 400."""


@dataclass(frozen=True)
class Limits:
    max_body_bytes: int = 1_000_000
    max_questions: int = 64
    # Backends with letter labels (A-Z) lower this to 26 (see Scorer.max_options).
    max_options: int = 256


@dataclass(frozen=True)
class Question:
    id: str
    prompt: str
    options: tuple[str, ...]


@dataclass(frozen=True)
class Request:
    state: str
    questions: tuple[Question, ...]


def parse_request(body: bytes, limits: Limits = Limits()) -> Request:
    if len(body) > limits.max_body_bytes:
        raise ContractError("body too large")
    try:
        data = json.loads(body.decode("utf-8"))
    except (ValueError, RecursionError):  # RecursionError: nested too deep
        raise ContractError("body is not valid UTF-8 JSON") from None
    if not isinstance(data, dict):
        raise ContractError("body must be a JSON object")
    state = data.get("state")
    if not isinstance(state, str):
        raise ContractError("'state' must be a string")
    raw = data.get("questions")
    if not isinstance(raw, list) or not raw:
        raise ContractError("'questions' must be a non-empty list")
    if len(raw) > limits.max_questions:
        raise ContractError(f"too many questions (max {limits.max_questions})")
    questions: list[Question] = []
    seen: set[str] = set()
    for i, q in enumerate(raw):
        where = f"questions[{i}]"
        if not isinstance(q, dict):
            raise ContractError(f"{where} must be an object")
        qid, prompt, options = q.get("id"), q.get("prompt"), q.get("options")
        if not isinstance(qid, str) or not qid:
            raise ContractError(f"{where}.id must be a non-empty string")
        if qid in seen:
            raise ContractError(f"duplicate question id '{qid}'")
        seen.add(qid)
        if not isinstance(prompt, str):
            raise ContractError(f"{where}.prompt must be a string")
        if not isinstance(options, list) or not options:
            raise ContractError(f"{where}.options must be a non-empty list")
        if len(options) > limits.max_options:
            raise ContractError(f"{where} has too many options (max {limits.max_options})")
        if not all(isinstance(o, str) for o in options):
            raise ContractError(f"{where}.options must be strings")
        questions.append(Question(qid, prompt, tuple(options)))
    return Request(state, tuple(questions))


def normalize(scores: list[float]) -> list[float]:
    """Make a valid distribution: finite, non-negative, sums to 1.

    Bad scores (NaN, negative, all zero) fall back to a uniform split.
    """
    n = len(scores)
    clean = [s if math.isfinite(s) and s > 0 else 0.0 for s in scores]
    total = math.fsum(clean)
    if total <= 0:
        return [1.0 / n] * n
    probs = [s / total for s in clean]
    # Put the rounding error on the largest entry so the sum is exact.
    probs[probs.index(max(probs))] += 1.0 - math.fsum(probs)
    return probs


def build_response(request: Request, results: list[tuple[list[float], int, int]]) -> dict:
    """results: one (probs, input_tokens, output_tokens) per question."""
    answers = []
    tin = tout = 0
    for q, (probs, a, b) in zip(request.questions, results):
        if len(probs) != len(q.options):
            raise ValueError("scorer returned the wrong number of probabilities")
        answers.append({"id": q.id, "probs": normalize(list(probs))})
        tin += a
        tout += b
    return {"answers": answers, "usage": {"input_tokens": tin, "output_tokens": tout}}
