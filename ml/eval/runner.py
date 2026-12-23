"""Load cases, call the endpoint or read saved replies, build the report, check gates."""

from __future__ import annotations

import http.client
import json
import math
import time
import urllib.error
import urllib.request
from dataclasses import replace

from . import metrics
from .metrics import Item


class EvalError(RuntimeError):
    """Bad case file, a broken endpoint or bad saved replies. The command exits with 2."""


def _lines(fh, path: str):
    try:
        yield from fh
    except UnicodeDecodeError:
        raise EvalError(f"{path}: not a UTF-8 file") from None


def load_cases(path: str) -> list[dict]:
    cases = []
    with open(path, encoding="utf-8") as fh:
        for n, line in enumerate(_lines(fh, path), 1):
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            where = f"{path}:{n}"
            try:
                c = json.loads(line)
            except (ValueError, RecursionError) as e:
                raise EvalError(f"{where}: bad JSON ({e})") from None
            if not isinstance(c, dict) or not isinstance(c.get("task"), str):
                raise EvalError(f"{where}: 'task' (string) is required")
            if not isinstance(c.get("state"), str) or not isinstance(c.get("questions"), list):
                raise EvalError(f"{where}: 'state' and 'questions' are required")
            ids = set()
            for q in c["questions"]:
                if (
                    not isinstance(q, dict)
                    or not isinstance(q.get("id"), str)
                    or not isinstance(q.get("options"), list)
                ):
                    raise EvalError(f"{where}: bad question (needs a string 'id' and an 'options' list)")
                if q["id"] in ids:
                    raise EvalError(f"{where}: question id '{q['id']}' is used twice")
                ids.add(q["id"])
            exp = c.get("expected") or {}
            if not isinstance(exp, dict):
                raise EvalError(f"{where}: 'expected' must be an object of question id to option")
            for qid, text in exp.items():
                q = next((q for q in c["questions"] if q.get("id") == qid), None)
                if q is None:
                    raise EvalError(f"{where}: expected for unknown question '{qid}'")
                if text not in q["options"]:
                    raise EvalError(f"{where}: expected '{text}' is not an option of '{qid}'")
            if c.get("lang") is not None and not isinstance(c["lang"], str):
                raise EvalError(f"{where}: 'lang' must be a string")
            cases.append(c)
    if not cases:
        raise EvalError(f"{path}: no cases")
    return cases


def call_endpoint(url: str, case: dict, api_key: str | None, timeout: float) -> tuple[dict, float]:
    # Plain ASCII with escapes: a broken half character in a case file cannot stop the run here.
    body = json.dumps({"state": case["state"], "questions": case["questions"]}).encode("ascii")
    headers = {"Content-Type": "application/json"}
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"
    req = urllib.request.Request(url, body, headers, method="POST")
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
    except urllib.error.HTTPError as e:
        raise EvalError(f"endpoint answered {e.code}: {e.read()[:200].decode('utf-8', 'replace')}") from None
    except (OSError, http.client.HTTPException) as e:
        raise EvalError(f"endpoint failed: {e}") from None
    ms = (time.perf_counter() - t0) * 1000.0
    try:
        return json.loads(raw.decode("utf-8")), ms
    except (ValueError, RecursionError):
        raise EvalError("endpoint reply is not JSON") from None


def _number(p) -> bool:
    # NaN and infinity fail the range check. No float conversion: a huge integer would raise.
    return isinstance(p, (int, float)) and not isinstance(p, bool) and 0 <= p <= 1


def check_answers(case: dict, reply: dict) -> dict[str, list[float]]:
    """The client side of the contract, with the same rules as the Rust HttpDecider.

    Answers may come in any order. Every question is answered once, no unknown
    ids, one number per option, each finite and in [0, 1], not all zero. The
    numbers are scaled to sum to 1. A broken reply stops the run.
    """
    answers = reply.get("answers") if isinstance(reply, dict) else None
    if not isinstance(answers, list):
        raise EvalError("reply has no 'answers' list")
    qs = {q["id"]: q for q in case["questions"]}
    by_id: dict[str, list] = {}
    for a in answers:
        qid = a.get("id") if isinstance(a, dict) else None
        if not isinstance(qid, str) or qid not in qs:
            raise EvalError(f"reply answers an unknown question id {qid!r}")
        if qid in by_id:
            raise EvalError(f"reply answers question '{qid}' twice")
        by_id[qid] = a.get("probs")
    out = {}
    for qid, q in qs.items():
        if qid not in by_id:
            raise EvalError(f"reply has no answer for question '{qid}'")
        probs = by_id[qid]
        if not (
            isinstance(probs, list)
            and len(probs) == len(q["options"])
            and all(_number(p) for p in probs)
            and math.fsum(probs) > 0
        ):
            raise EvalError(f"bad probabilities for question '{qid}'")
        total = math.fsum(probs)
        out[qid] = [float(p) / total for p in probs]
    return out


def collect(url: str, cases: list[dict], api_key: str | None, timeout: float = 60.0) -> list[Item]:
    return _items(cases, (call_endpoint(url, case, api_key, timeout) for case in cases))


def load_replies(path: str, cases: list[dict]) -> list[tuple[dict, float]]:
    """The saved replies of `yggd ask`, in the order of the cases: (reply, ms).

    One JSON object per line: {"case": <number, from 1>, "answers": [...], "ms": <number>}
    or {"case": <number>, "error": "..."}. The lines may come in any order. Every
    case has one good line, else there is no report: a report about a part of the
    cases would look better than the model is.
    """
    found: dict[int, tuple[dict, float]] = {}
    with open(path, encoding="utf-8") as fh:
        for n, line in enumerate(_lines(fh, path), 1):
            if not line.strip():
                continue
            where = f"{path}:{n}"
            try:
                r = json.loads(line)
            except (ValueError, RecursionError) as e:
                raise EvalError(f"{where}: bad JSON ({e})") from None
            number = r.get("case") if isinstance(r, dict) else None
            if not isinstance(number, int) or isinstance(number, bool):
                raise EvalError(f"{where}: 'case' (a number from 1) is required")
            if not 1 <= number <= len(cases):
                raise EvalError(f"{where}: case {number} does not exist, there are {len(cases)} cases")
            if number in found:
                raise EvalError(f"{where}: case {number} is there twice")
            if "error" in r:
                raise EvalError(f"{where}: case {number} has no answer: {r['error']}")
            ms = r.get("ms")
            if not isinstance(ms, (int, float)) or isinstance(ms, bool) or not 0 <= ms < math.inf:
                raise EvalError(f"{where}: case {number}: 'ms' must be a number, 0 or more")
            try:
                check_answers(cases[number - 1], r)
            except EvalError as e:
                raise EvalError(f"{where}: case {number}: {e}") from None
            found[number] = (r, float(ms))
    missing = [n for n in range(1, len(cases) + 1) if n not in found]
    if missing:
        more = f" (and {len(missing) - 1} more)" if len(missing) > 1 else ""
        raise EvalError(f"{path}: case {missing[0]}{more} is missing")
    return [found[n] for n in range(1, len(cases) + 1)]


def collect_replies(path: str, cases: list[dict]) -> list[Item]:
    """The same as `collect`, from saved replies."""
    return _items(cases, load_replies(path, cases))


def _items(cases: list[dict], replies) -> list[Item]:
    items = []
    for idx, (case, (reply, ms)) in enumerate(zip(cases, replies)):
        probs = check_answers(case, reply)
        for q in case["questions"]:
            items.append(
                Item(
                    task=case["task"],
                    lang=case.get("lang"),
                    case=idx,
                    qid=q["id"],
                    options=tuple(q["options"]),
                    probs=tuple(probs[q["id"]]),
                    expected=(case.get("expected") or {}).get(q["id"]),
                    latency_ms=ms,
                )
            )
    return items


def build_report(items: list[Item], recall_target: float = 0.98, thresholds=()) -> dict:
    """`thresholds`: more points for the threshold sweep, on top of the fixed grid."""
    grid = sorted({*metrics.THRESHOLDS, *(round(t, 4) for t in thresholds)})
    tasks: dict = {}
    # "<task>:any" is made here, see `metrics.any_yes`.
    items = items + [replace(i, task=f"{i.task}:any") for i in metrics.any_yes(items)]
    for task in sorted({i.task for i in items}):
        group = [i for i in items if i.task == task]
        entry = metrics.summarize(group, recall_target, grid)
        langs = sorted({i.lang for i in group if i.lang})
        entry["by_lang"] = {
            lang: metrics.summarize([i for i in group if i.lang == lang], recall_target, grid)
            for lang in langs
        }
        tasks[task] = entry
    return {"tasks": tasks}


# gate name -> (direction, how to read the value from a task summary)
def _recall(t): return (t.get("yes") or {}).get("recall")
def _precision(t): return (t.get("yes") or {}).get("precision")
def _specificity(t): return (t.get("yes") or {}).get("specificity")
def _f1(t): return (t.get("yes") or {}).get("f1") if t.get("kind") == "yesno" else t.get("macro_f1")
def _p95(t): return t["latency_ms"]["p95"]

GATES = {
    "min-accuracy": ("min", lambda t: t.get("accuracy")),
    "min-recall": ("min", _recall),
    "min-precision": ("min", _precision),
    "min-specificity": ("min", _specificity),
    "min-f1": ("min", _f1),
    "max-ece": ("max", lambda t: (t.get("calibration") or {}).get("ece")),
    "max-brier": ("max", lambda t: (t.get("calibration") or {}).get("brier")),
    "max-p95-ms": ("max", _p95),
}


# Gates that can look at one threshold (TASK@THRESHOLD=NUMBER), and the column of the sweep.
AT_THRESHOLD = {
    "min-recall": "recall",
    "min-precision": "precision",
    "min-specificity": "specificity",
    "min-f1": "f1",
}


def parse_gate(name: str, text: str) -> tuple[str, str, float | None, float]:
    """`TASK=NUMBER` or `TASK@THRESHOLD=NUMBER`. Gives name, task, threshold, limit."""
    left, sep, value = text.rpartition("=")
    task, at, threshold = left.partition("@")
    try:
        if not sep or not task:
            raise ValueError
        limit = float(value)
        t = float(threshold) if at else None
        if math.isnan(limit) or (t is not None and not 0 <= t <= 1):
            raise ValueError
    except ValueError:
        raise EvalError(f"--{name} needs TASK=NUMBER or TASK@THRESHOLD=NUMBER, got '{text}'") from None
    if t is not None and name not in AT_THRESHOLD:
        raise EvalError(f"--{name} does not take a threshold, got '{text}'")
    return name, task, None if t is None else round(t, 4), limit


def _at(summary: dict, threshold: float, column: str) -> float | None:
    """The value at one threshold. `build_report` must know the threshold."""
    rows = [r for r in summary.get("sweep") or [] if r["threshold"] == threshold]
    return rows[0][column] if rows else None


def check_gates(report: dict, gates: list[tuple[str, str, float | None, float]]) -> list[dict]:
    results = []
    for name, task, threshold, limit in gates:
        direction, read = GATES[name]
        summary = report["tasks"].get(task)
        value = None
        reason = None
        if summary is None:
            reason = "no such task in the cases"
        else:
            value = read(summary) if threshold is None else _at(summary, threshold, AT_THRESHOLD[name])
            if value is None:
                reason = "metric not available for this task"
        passed = reason is None and (value >= limit if direction == "min" else value <= limit)
        row = {"gate": name, "task": task, "limit": limit, "value": value, "passed": passed}
        if threshold is not None:
            row["threshold"] = threshold
        if reason:
            row["reason"] = reason
        results.append(row)
    return results
