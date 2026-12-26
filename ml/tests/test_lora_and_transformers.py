import sys

import pytest

import train  # imports only the standard library at module level

from decide_server.backends import BackendError
from decide_server.backends.transformers_backend import label_token_ids

CASES = [
    {"state": "s1", "questions": [
        {"id": "a", "prompt": "p", "options": ["x", "y", "z"]},
        {"id": "b", "prompt": "p", "options": ["yes", "no"]}], "expected": {"a": "z"}},
    {"state": "s2", "questions": [{"id": "a", "prompt": "p", "options": ["yes", "no"]}]},
]


def test_build_examples_uses_labels_and_skips_unlabelled():
    ex = train.build_examples(CASES)
    assert len(ex) == 1
    assert ex[0]["answer"] == "C"
    assert 'C. "z"' in ex[0]["prompt"] and '"s1"' in ex[0]["prompt"]


def test_shuffle_keeps_the_answer_consistent():
    for seed in range(5):
        ex = train.build_examples(CASES, shuffle_options=True, seed=seed)[0]
        letter = ex["answer"]
        assert f'{letter}. "z"' in ex["prompt"]


def test_heavy_packages_are_not_imported():
    import decide_server.backends.transformers_backend  # noqa: F401

    for name in ("torch", "transformers", "peft"):
        assert name not in sys.modules


class FakeTok:
    def __init__(self, table):
        self.table = table

    def encode(self, text, add_special_tokens=False):
        return self.table.get(text, [1, 2])


def test_label_token_ids_with_a_fake_tokenizer():
    tok = FakeTok({"A": [10], " B": [21], "C": [12]})
    assert label_token_ids(tok, 3) == [10, 21, 12]
    with pytest.raises(BackendError):
        label_token_ids(FakeTok({}), 1)
    with pytest.raises(BackendError):
        label_token_ids(FakeTok({"A": [5], "B": [5]}), 2)
