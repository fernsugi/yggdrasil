"""Saved replies (`yggd ask`) in the place of an endpoint."""

import json

import pytest

from conftest import post
from eval.__main__ import main as eval_main

YN = ["yes", "no"]


def case(state, label, lang="ja"):
    return {"task": "demo.yn", "lang": lang, "state": state,
            "questions": [{"id": "q", "prompt": "p", "options": YN}], "expected": {"q": label}}


CASES = [case("yes yes", "yes"), case("no no no", "no"), case("支払い yes", "yes", "ar")]


def write(path, rows):
    path.write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows), encoding="utf-8")
    return str(path)


def good():
    return [{"case": n, "answers": [{"id": "q", "probs": p}], "ms": ms}
            for n, p, ms in [(1, [0.9, 0.1], 10), (2, [0.2, 0.8], 20.5), (3, [0.4, 0.6], 30)]]


def run(tmp_path, rows, *more):
    return eval_main(["run", "--cases", write(tmp_path / "cases.jsonl", CASES),
                      "--replies", write(tmp_path / "replies.jsonl", rows), *more])


def test_good_replies_give_a_report_and_gates(tmp_path):
    out = tmp_path / "r.json"
    assert run(tmp_path, good(), "--out", str(out)) == 0
    report = json.loads(out.read_text(encoding="utf-8"))
    t = report["tasks"]["demo.yn"]
    assert t["accuracy"] == pytest.approx(2 / 3)
    assert t["yes"]["recall"] == 0.5 and t["yes"]["specificity"] == 1.0
    assert t["latency_ms"]["p50"] == 20.5
    assert t["by_lang"]["ja"]["accuracy"] == 1.0
    assert (report["endpoint"], report["replies_file"]) == (None, "replies.jsonl")
    assert run(tmp_path, good(), "--min-recall", "demo.yn@0.35=1") == 0
    assert run(tmp_path, good(), "--min-recall", "demo.yn=0.6") == 1
    # The order of the lines and empty lines do not matter.
    text = "\n\n".join(json.dumps(r) for r in reversed(good()))
    (tmp_path / "mixed.jsonl").write_text(text)
    out2 = tmp_path / "r2.json"
    assert eval_main(["run", "--cases", str(tmp_path / "cases.jsonl"), "--replies",
                      str(tmp_path / "mixed.jsonl"), "--out", str(out2)]) == 0
    assert json.loads(out2.read_text(encoding="utf-8"))["tasks"] == report["tasks"]


def test_the_report_is_the_same_as_with_the_endpoint(start, tmp_path):
    srv = start()
    replies = []
    for n, c in enumerate(CASES, 1):
        status, reply = post(srv.url, {"state": c["state"], "questions": c["questions"]})
        assert status == 200
        replies.append({"case": n, "answers": reply["answers"], "ms": 1})
    saved, live = tmp_path / "saved.json", tmp_path / "live.json"
    assert run(tmp_path, replies, "--out", str(saved)) == 0
    assert eval_main(["run", "--cases", str(tmp_path / "cases.jsonl"), "--endpoint", srv.url,
                      "--out", str(live)]) == 0

    def without_times(path):
        def strip(x):
            return {k: strip(v) for k, v in x.items() if k != "latency_ms"} if isinstance(x, dict) else x
        return strip(json.loads(path.read_text(encoding="utf-8"))["tasks"])

    assert without_times(saved) == without_times(live)


def changed(n, **fields):
    rows = good()
    rows[n - 1] = {**rows[n - 1], **fields}
    return rows


def answers(*probs, qid="q"):
    return [{"id": qid, "probs": list(probs)}]


@pytest.mark.parametrize("rows, message", [
    (good()[:1] + good()[2:], "case 2 is missing"),
    (good()[:1], "case 2 (and 1 more) is missing"),
    ([], "case 1 (and 2 more) is missing"),
    (good() + [{**good()[0], "case": 4}], "case 4 does not exist"),
    (changed(1, case=0), "case 0 does not exist"),
    (good() + good()[1:2], "case 2 is there twice"),
    ([good()[0], {"case": 2, "error": "external: no answer"}, good()[2]], "case 2 has no answer: external: no answer"),
    (changed(3, answers=answers(1)), "case 3: bad probabilities"),
    (changed(3, answers=answers(1.5, 0)), "case 3: bad probabilities"),
    (changed(3, answers=answers(0, 0)), "case 3: bad probabilities"),
    (changed(3, answers=answers(1, 0, qid="x")), "case 3: reply answers an unknown question"),
    (changed(3, answers=[]), "case 3: reply has no answer"),
    (changed(3, answers=answers(1, 0) * 2), "case 3: reply answers question 'q' twice"),
    (changed(2, ms=None), "case 2: 'ms'"),
    (changed(2, ms=-1), "case 2: 'ms'"),
    (changed(2, ms=float("nan")), "case 2: 'ms'"),
    (changed(2, case="2"), "replies.jsonl:2: 'case'"),
    (changed(2, case=True), "replies.jsonl:2: 'case'"),
    (["text"], "replies.jsonl:1: 'case'"),
])
def test_bad_replies_name_the_case(tmp_path, capsys, rows, message):
    assert run(tmp_path, rows) == 2
    assert message in capsys.readouterr().err


def test_a_reply_file_that_was_cut_off(tmp_path, capsys):
    write(tmp_path / "cases.jsonl", CASES)
    (tmp_path / "r.jsonl").write_text(json.dumps(good()[0]) + '\n{"case": 2, "ans')
    base = ["run", "--cases", str(tmp_path / "cases.jsonl"), "--replies"]
    assert eval_main(base + [str(tmp_path / "r.jsonl")]) == 2
    assert "r.jsonl:2: bad JSON" in capsys.readouterr().err


def test_a_file_that_is_not_there(tmp_path, capsys):
    f = write(tmp_path / "cases.jsonl", CASES)
    gone = str(tmp_path / "gone.jsonl")
    # Exit code 1 would look like a failed gate.
    assert eval_main(["run", "--cases", f, "--replies", gone]) == 2
    assert eval_main(["run", "--cases", gone, "--replies", f]) == 2
    assert capsys.readouterr().err.count("gone.jsonl") == 2


def test_the_source_is_an_endpoint_or_a_file(tmp_path, capsys):
    f = write(tmp_path / "cases.jsonl", CASES)
    for source in [[], ["--endpoint", "http://127.0.0.1:1/x", "--replies", f]]:
        with pytest.raises(SystemExit) as e:
            eval_main(["run", "--cases", f, *source])
        assert e.value.code == 2
    assert eval_main(["run", "--cases", f, "--replies", f, "--api-key-env", "X"]) == 2
    assert "--api-key-env" in capsys.readouterr().err
