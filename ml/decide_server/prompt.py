"""Prompt text shared by the model backends and the LoRA template.

Options get letter labels A, B, C, ... The model answers with one letter.
No language is assumed: the state and the options are copied as they are.
"""

from __future__ import annotations

import string

LABELS = string.ascii_uppercase

SYSTEM = (
    "You are a decision model. Read the text and answer the question. "
    "Answer with the letter of one option and nothing else."
)


def label(index: int) -> str:
    return LABELS[index]


def user_text(state: str, prompt: str, options: list[str] | tuple[str, ...]) -> str:
    lines = [f"Text:\n{state}", "", f"Question: {prompt}", "", "Options:"]
    lines += [f"{label(i)}. {o}" for i, o in enumerate(options)]
    lines += ["", "Answer:"]
    return "\n".join(lines)


def plain_prompt(state: str, prompt: str, options: list[str] | tuple[str, ...]) -> str:
    """One string with the system text first. For models without a chat template."""
    return SYSTEM + "\n\n" + user_text(state, prompt, options)
