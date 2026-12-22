import math

import pytest

from decide_server.backends.overlap import OverlapScorer, ngrams
from decide_server.contract import Question

SCORER = OverlapScorer()


@pytest.mark.parametrize(
    "state,options,best",
    [
        ("The meeting is in Tokyo next week.", ["Paris", "Tokyo", "Lima"], 1),
        ("会議は東京で行います。", ["大阪", "東京"], 1),
        ("سيعقد الاجتماع في القاهرة غداً", ["الرياض", "القاهرة"], 1),
        ("बैठक दिल्ली में होगी", ["मुंबई", "दिल्ली"], 0 + 1),
        ("Мы выбрали Берлин для встречи", ["Берлин", "Москва"], 0),
        ("회의는 서울에서 열립니다", ["부산", "서울"], 1),
    ],
)
def test_picks_the_option_that_appears_in_the_text(state, options, best):
    s = SCORER.score(state, Question("q", "Where?", tuple(options)))
    assert len(s.probs) == len(options)
    assert math.isclose(sum(s.probs), 1.0, abs_tol=1e-9)
    assert s.probs.index(max(s.probs)) == best


def test_ngrams_work_without_spaces_and_for_short_text():
    assert "東京" in ngrams("東京で")
    assert ngrams("A") == {"a"}
    assert ngrams("") == set()
    assert ngrams("ＡＢＣ") == ngrams("abc")  # NFKC and case folding


def test_empty_option_does_not_crash():
    s = SCORER.score("text", Question("q", "p", ("", "text")))
    assert math.isclose(sum(s.probs), 1.0)
    assert s.probs[1] > s.probs[0]
