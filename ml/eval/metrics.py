"""Metrics. Pure functions, standard library only.

Definitions (all on labelled questions only):
- accuracy: share of questions where the top option equals the expected one.
- yes/no questions (two options "yes" and "no", any case): precision, recall and
  F1 of the class "yes", specificity (the share of real "no" that stays "no"),
  and a threshold sweep: predict "yes" when p(yes) >= t.
- choice questions: macro F1 over the labels seen, top-1 and top-3 accuracy.
- ECE: 10 equal-width bins on the top probability; sum of (bin share) *
  |accuracy - mean confidence|.
- Brier: mean over questions of the sum over options of (p - 1[expected])^2.
  For two options this is twice the usual binary Brier score.
- "any": some tasks ask several yes/no questions about one text, and one "yes"
  is enough to act. Then the case counts as "yes" with the highest p(yes) of its
  questions, and its label is "yes" when one label is.
- latency: per request, linear-interpolated percentiles.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, replace


@dataclass(frozen=True)
class Item:
    task: str
    lang: str | None
    case: int  # index of the case (one request per case)
    qid: str
    options: tuple[str, ...]
    probs: tuple[float, ...]
    expected: str | None
    latency_ms: float

    @property
    def predicted(self) -> str:
        return self.options[argmax(self.probs)]


def argmax(xs) -> int:
    best = 0
    for i, x in enumerate(xs):
        if x > xs[best]:
            best = i
    return best


def yes_index(options) -> int | None:
    folded = [o.strip().casefold() for o in options]
    if len(options) == 2 and sorted(folded) == ["no", "yes"]:
        return folded.index("yes")
    return None


def is_yesno(item: Item) -> bool:
    return yes_index(item.options) is not None


def percentile(values: list[float], q: float) -> float | None:
    """Linear interpolation between closest ranks. q in [0, 1]."""
    if not values:
        return None
    s = sorted(values)
    pos = q * (len(s) - 1)
    lo = math.floor(pos)
    hi = min(lo + 1, len(s) - 1)
    return s[lo] + (s[hi] - s[lo]) * (pos - lo)


def prf(tp: int, fp: int, fn: int) -> tuple[float, float, float]:
    p = tp / (tp + fp) if tp + fp else 0.0
    r = tp / (tp + fn) if tp + fn else 0.0
    f = 2 * p * r / (p + r) if p + r else 0.0
    return p, r, f


def specificity(tn: int, fp: int) -> float | None:
    """None without a real "no": then there is nothing to measure."""
    return tn / (tn + fp) if tn + fp else None


def any_yes(items: list[Item]) -> list[Item]:
    """One item for each case with several yes/no questions, all labelled."""
    cases: dict[int, list[Item]] = {}
    for it in items:
        cases.setdefault(it.case, []).append(it)
    out = []
    for group in cases.values():
        if len(group) < 2 or not all(is_yesno(i) and i.expected is not None for i in group):
            continue
        p = max(i.probs[yes_index(i.options)] for i in group)
        truth = any(i.expected.strip().casefold() == "yes" for i in group)
        out.append(replace(group[0], qid="any", options=("yes", "no"), probs=(p, 1.0 - p),
                           expected="yes" if truth else "no"))
    return out


def ece(confidences: list[float], correct: list[bool], bins: int = 10) -> float | None:
    n = len(confidences)
    if not n:
        return None
    total = [0] * bins
    hits = [0] * bins
    conf = [0.0] * bins
    for c, ok in zip(confidences, correct):
        b = min(int(c * bins), bins - 1)
        total[b] += 1
        hits[b] += ok
        conf[b] += c
    return sum(abs(hits[b] / total[b] - conf[b] / total[b]) * total[b] / n for b in range(bins) if total[b])


def brier(items: list[Item]) -> float | None:
    if not items:
        return None
    s = 0.0
    for it in items:
        s += sum((p - (1.0 if o == it.expected else 0.0)) ** 2 for o, p in zip(it.options, it.probs))
    return s / len(items)


def threshold_sweep(items: list[Item], thresholds: list[float]) -> list[dict]:
    rows = []
    for t in thresholds:
        tp = fp = fn = tn = 0
        for it in items:
            p_yes = it.probs[yes_index(it.options)]
            said = p_yes >= t
            truth = it.expected.strip().casefold() == "yes"
            tp += said and truth
            fp += said and not truth
            fn += (not said) and truth
            tn += (not said) and (not truth)
        p, r, f = prf(tp, fp, fn)
        rows.append({"threshold": round(t, 4), "precision": p, "recall": r, "f1": f,
                     "specificity": specificity(tn, fp)})
    return rows


def best_threshold_for_recall(sweep: list[dict], target: float) -> dict | None:
    """The highest threshold whose recall reaches the target (keeps precision up)."""
    ok = [row for row in sweep if row["recall"] >= target]
    return max(ok, key=lambda r: r["threshold"]) if ok else None


def confusion(items: list[Item]) -> dict[str, dict[str, int]]:
    table: dict[str, dict[str, int]] = {}
    for it in items:
        row = table.setdefault(it.expected, {})
        row[it.predicted] = row.get(it.predicted, 0) + 1
    return table


def macro_f1(items: list[Item]) -> float | None:
    labels = sorted({it.expected for it in items} | {it.predicted for it in items})
    if not labels:
        return None
    fs = []
    for lab in labels:
        tp = sum(1 for i in items if i.expected == lab and i.predicted == lab)
        fp = sum(1 for i in items if i.expected != lab and i.predicted == lab)
        fn = sum(1 for i in items if i.expected == lab and i.predicted != lab)
        fs.append(prf(tp, fp, fn)[2])
    return sum(fs) / len(fs)


def top_k_accuracy(items: list[Item], k: int) -> float | None:
    if not items:
        return None
    hit = 0
    for it in items:
        order = sorted(range(len(it.probs)), key=lambda i: (-it.probs[i], i))[:k]
        hit += it.expected in [it.options[i] for i in order]
    return hit / len(items)


THRESHOLDS = [round(0.05 * i, 2) for i in range(1, 20)]


def summarize(items: list[Item], recall_target: float = 0.98,
              thresholds: list[float] = THRESHOLDS) -> dict:
    """All metrics for one group of items (one task, or one task and language)."""
    labelled = [i for i in items if i.expected is not None]
    out: dict = {
        "questions": len(items),
        "labelled": len(labelled),
        "unlabelled": len(items) - len(labelled),
    }
    cases = {i.case: i.latency_ms for i in items}
    lat = list(cases.values())
    out["requests"] = len(lat)
    out["latency_ms"] = {"p50": percentile(lat, 0.5), "p95": percentile(lat, 0.95)}
    if not labelled:
        out["kind"] = None
        return out
    out["kind"] = "yesno" if all(is_yesno(i) for i in labelled) else "choice"
    correct = [i.predicted == i.expected for i in labelled]
    out["accuracy"] = sum(correct) / len(labelled)
    out["calibration"] = {
        "ece": ece([max(i.probs) for i in labelled], correct),
        "brier": brier(labelled),
    }
    out["confusion"] = confusion(labelled)
    if out["kind"] == "yesno":
        tp = fp = fn = tn = 0
        for i in labelled:
            said = i.predicted.strip().casefold() == "yes"
            truth = i.expected.strip().casefold() == "yes"
            tp += said and truth
            fp += said and not truth
            fn += (not said) and truth
            tn += (not said) and (not truth)
        p, r, f = prf(tp, fp, fn)
        out["yes"] = {"precision": p, "recall": r, "f1": f,
                      "specificity": specificity(tn, fp), "support": tp + fn}
        sweep = threshold_sweep(labelled, thresholds)
        out["sweep"] = sweep
        out["recall_target"] = recall_target
        out["best_threshold_for_recall"] = best_threshold_for_recall(sweep, recall_target)
    else:
        out["macro_f1"] = macro_f1(labelled)
        out["top1"] = top_k_accuracy(labelled, 1)
        out["top3"] = top_k_accuracy(labelled, 3)
    return out
