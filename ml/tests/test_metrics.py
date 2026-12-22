"""Every number here was computed by hand (see the comments)."""

import math

import pytest

from eval import metrics as M
from eval.metrics import Item


def item(i, options, probs, expected, lat=10.0, task="t", lang=None):
    return Item(task, lang, i, f"q{i}", tuple(options), tuple(probs), expected, lat)


YN = ["yes", "no"]
# expected yes,yes,no,no; p(yes) 0.9, 0.4, 0.6, 0.1 -> predicted yes,no,yes,no
YES_ITEMS = [
    item(0, YN, (0.9, 0.1), "yes"),
    item(1, YN, (0.4, 0.6), "yes"),
    item(2, YN, (0.6, 0.4), "no"),
    item(3, YN, (0.1, 0.9), "no"),
]
ABCD = ["a", "b", "c", "d"]
CHOICE_ITEMS = [
    item(0, ABCD, (0.5, 0.3, 0.1, 0.1), "a"),  # pred a
    item(1, ABCD, (0.1, 0.5, 0.3, 0.1), "c"),  # pred b, rank 2
    item(2, ABCD, (0.1, 0.1, 0.7, 0.1), "c"),  # pred c
    item(3, ABCD, (0.4, 0.1, 0.2, 0.3), "b"),  # pred a, rank 4
]


def test_yes_no_precision_recall_f1():
    s = M.summarize(YES_ITEMS)
    assert s["kind"] == "yesno"
    assert s["accuracy"] == 0.5  # tp=1 fp=1 fn=1 tn=1
    assert s["yes"] == {"precision": 0.5, "recall": 0.5, "f1": 0.5, "specificity": 0.5, "support": 2}


def test_threshold_sweep_and_best_threshold():
    sweep = {r["threshold"]: r for r in M.threshold_sweep(YES_ITEMS, M.THRESHOLDS)}
    # t=0.4: says yes for 0.9, 0.4, 0.6 -> tp=2 fp=1 fn=0
    assert sweep[0.4]["recall"] == 1.0
    assert math.isclose(sweep[0.4]["precision"], 2 / 3)
    # t=0.5: says yes for 0.9, 0.6 -> tp=1 fp=1 fn=1
    assert sweep[0.5]["recall"] == 0.5 and sweep[0.5]["precision"] == 0.5
    # t=0.95: nobody
    assert sweep[0.95] == {"threshold": 0.95, "precision": 0.0, "recall": 0.0, "f1": 0.0, "specificity": 1.0}
    # specificity: of the two real "no" (0.6 and 0.1), how many stay "no"
    assert [sweep[t]["specificity"] for t in (0.05, 0.1, 0.15, 0.6, 0.65)] == [0.0, 0.0, 0.5, 0.5, 1.0]
    rows = list(sweep.values())
    # recall 1.0 needs t <= 0.4; the highest such threshold is 0.4
    assert M.best_threshold_for_recall(rows, 1.0)["threshold"] == 0.4
    # recall >= 0.5 holds up to t=0.9 (only 0.9 >= t says yes: tp=1, fn=1)
    assert M.best_threshold_for_recall(rows, 0.5)["threshold"] == 0.9
    assert M.best_threshold_for_recall([{"threshold": 0.5, "recall": 0.2}], 0.9) is None


def test_calibration_by_hand():
    s = M.summarize(YES_ITEMS)
    # confidences 0.9,0.6,0.6,0.9; correct T,F,F,T
    # bin 9: 2 items, acc 1.0, conf 0.9 -> 0.1 * 2/4 = 0.05
    # bin 6: 2 items, acc 0.0, conf 0.6 -> 0.6 * 2/4 = 0.30
    assert math.isclose(s["calibration"]["ece"], 0.35)
    # Brier per item: 0.02, 0.72, 0.72, 0.02 -> mean 0.37
    assert math.isclose(s["calibration"]["brier"], 0.37)


def test_confusion_table():
    assert M.summarize(YES_ITEMS)["confusion"] == {
        "yes": {"yes": 1, "no": 1},
        "no": {"yes": 1, "no": 1},
    }
    assert M.confusion(CHOICE_ITEMS) == {"a": {"a": 1}, "c": {"b": 1, "c": 1}, "b": {"a": 1}}


def test_choice_metrics():
    s = M.summarize(CHOICE_ITEMS)
    assert s["kind"] == "choice"
    assert s["accuracy"] == 0.5
    assert s["top1"] == 0.5
    assert s["top3"] == 0.75  # item 3 ranks the right answer fourth
    # a: tp1 fp1 fn0 -> f1 2/3 ; b: tp0 -> 0 ; c: tp1 fn1 -> p1 r.5 f1 2/3
    assert math.isclose(s["macro_f1"], 4 / 9)


def test_percentiles_and_latency():
    assert M.percentile([10, 20, 30, 40], 0.5) == 25
    assert math.isclose(M.percentile([10, 20, 30, 40], 0.95), 38.5)
    assert M.percentile([7], 0.95) == 7
    assert M.percentile([], 0.5) is None
    items = [item(i, YN, (0.9, 0.1), "yes", lat=l) for i, l in enumerate([10, 20, 30, 40])]
    lat = M.summarize(items)["latency_ms"]
    assert lat["p50"] == 25 and math.isclose(lat["p95"], 38.5)


def test_latency_counts_each_request_once():
    a = item(0, YN, (0.9, 0.1), "yes", lat=100)
    b = Item("t", None, 0, "q2", tuple(YN), (0.9, 0.1), "yes", 100)  # same request
    c = item(1, YN, (0.9, 0.1), "yes", lat=200)
    s = M.summarize([a, b, c])
    assert s["requests"] == 2 and s["latency_ms"]["p50"] == 150


def test_unlabelled_items_are_counted_but_not_scored():
    s = M.summarize(YES_ITEMS + [item(9, YN, (0.5, 0.5), None)])
    assert s["unlabelled"] == 1 and s["accuracy"] == 0.5
    only = M.summarize([item(9, YN, (0.5, 0.5), None)])
    assert only["kind"] is None and "accuracy" not in only


def test_argmax_ties_take_the_first():
    assert M.argmax([0.5, 0.5]) == 0


def test_specificity_needs_a_real_no():
    s = M.summarize([item(0, YN, (0.9, 0.1), "yes")])
    assert s["yes"]["specificity"] is None and s["sweep"][0]["specificity"] is None


def test_any_yes_joins_the_questions_of_one_case():
    def q(case, qid, p, expected):
        return Item("t", "en", case, qid, tuple(YN), (p, 1 - p), expected, 10.0)

    items = [
        q(0, "a", 0.2, "yes"), q(0, "b", 0.7, "no"),   # the wrong question finds it: still a hit
        q(1, "a", 0.1, "no"), q(1, "b", 0.4, "no"),    # nothing to find, highest p(yes) 0.4
        q(2, "a", 0.9, "yes"),                         # one question only: no joined item
        q(3, "a", 0.9, "yes"), q(3, "b", 0.9, None),   # not fully labelled: no joined item
    ]
    got = M.any_yes(items)
    assert [(i.case, i.qid, i.probs[0], i.expected) for i in got] == [(0, "any", 0.7, "yes"), (1, "any", 0.4, "no")]
    from eval.runner import build_report

    tasks = build_report(items)["tasks"]
    assert set(tasks) == {"t", "t:any"}
    assert tasks["t:any"]["accuracy"] == 1.0 and tasks["t:any"]["by_lang"]["en"]["labelled"] == 2
    # A choice question in the case: nothing to join.
    mixed = [q(0, "a", 0.2, "yes"), Item("t", None, 0, "b", ("x", "y"), (0.5, 0.5), "x", 1.0)]
    assert M.any_yes(mixed) == []


def test_ece_edge_cases():
    assert M.ece([], []) is None
    assert M.ece([1.0], [True]) == 0.0  # confidence 1.0 lands in the last bin
    assert math.isclose(M.ece([1.0], [False]), 1.0)


def test_by_lang_groups():
    from eval.runner import build_report

    items = [
        item(0, YN, (0.9, 0.1), "yes", lang="ja"),
        item(1, YN, (0.9, 0.1), "no", lang="ja"),
        item(2, YN, (0.9, 0.1), "yes", lang="ar"),
    ]
    t = build_report(items)["tasks"]["t"]
    assert t["by_lang"]["ja"]["accuracy"] == 0.5
    assert t["by_lang"]["ar"]["accuracy"] == 1.0
    assert t["accuracy"] == pytest.approx(2 / 3)
