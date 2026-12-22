import json
import os

import pytest

from conftest import CASES_DIR
from eval.__main__ import main as eval_main
from eval.runner import EvalError, build_report, check_gates, load_cases, parse_gate
from decide_server.__main__ import main as server_main, parse_listen


def cases_file(tmp_path, rows):
    p = tmp_path / "c.jsonl"
    p.write_text("\n".join(json.dumps(r, ensure_ascii=False) for r in rows), encoding="utf-8")
    return str(p)


YN = ["yes", "no"]


def easy_cases():
    rows = []
    for i in range(4):  # the overlap scorer picks the option that is named in the state
        rows.append({"task": "demo.yn", "lang": "ja", "state": "yes yes yes", "questions": [
            {"id": "q", "prompt": "p", "options": YN}], "expected": {"q": "yes"}})
    rows.append({"task": "demo.pick", "lang": "ar", "state": "القاهرة", "questions": [
        {"id": "q", "prompt": "p", "options": ["الرياض", "القاهرة"]}],
        "expected": {"q": "القاهرة"}})
    return rows


def test_end_to_end(start, tmp_path):
    srv = start()
    out = tmp_path / "report.json"
    code = eval_main(["run", "--endpoint", srv.url, "--cases", cases_file(tmp_path, easy_cases()),
                      "--out", str(out)])
    assert code == 0
    report = json.loads(out.read_text(encoding="utf-8"))
    yn = report["tasks"]["demo.yn"]
    assert yn["kind"] == "yesno" and yn["accuracy"] == 1.0 and yn["yes"]["recall"] == 1.0
    assert yn["by_lang"]["ja"]["labelled"] == 4
    assert report["tasks"]["demo.pick"]["top1"] == 1.0
    assert report["passed"] is True and report["gates"] == []
    assert yn["latency_ms"]["p50"] > 0


def test_starter_cases_run_against_overlap(start, tmp_path):
    srv = start()
    for name in os.listdir(CASES_DIR):
        if name.endswith(".jsonl"):
            out = tmp_path / (name + ".json")
            assert eval_main(["run", "--endpoint", srv.url, "--cases",
                              os.path.join(CASES_DIR, name), "--out", str(out)]) == 0
            report = json.loads(out.read_text(encoding="utf-8"))
            assert all(t["labelled"] > 0 for t in report["tasks"].values())
            langs = {l for t in report["tasks"].values() for l in t["by_lang"]}
            assert len(langs) >= 4


def test_starter_cases_are_valid_and_multilingual():
    scripts = set()
    for name in os.listdir(CASES_DIR):
        if name.endswith(".jsonl"):
            for c in load_cases(os.path.join(CASES_DIR, name)):
                scripts.update(ch for ch in c["state"] if ord(ch) > 0x600)
    assert len(scripts) > 50  # non-Latin text is really there


def test_gates(start, tmp_path, capsys):
    srv = start()
    f = cases_file(tmp_path, easy_cases())
    base = ["run", "--endpoint", srv.url, "--cases", f]
    assert eval_main(base + ["--min-recall", "demo.yn=0.9", "--min-accuracy", "demo.pick=1"]) == 0
    assert eval_main(base + ["--min-recall", "demo.yn=1.01"]) == 1
    assert eval_main(base + ["--max-p95-ms", "demo.yn=0.0000001"]) == 1
    assert eval_main(base + ["--min-accuracy", "nope=0.5"]) == 1  # unknown task fails the gate
    assert "no such task" in capsys.readouterr().out
    assert eval_main(base + ["--min-recall", "demo.pick=0.5"]) == 1  # not a yes/no task
    assert eval_main(base + ["--min-recall", "broken"]) == 2


def test_gates_at_one_threshold():
    from eval.metrics import Item

    def item(i, p, expected):
        return Item("t", None, i, "q", tuple(YN), (p, 1 - p), expected, 1.0)

    # At 0.35 all three "yes" are found and one of two "no" is wrong. At 0.5 one "yes" is lost.
    items = [item(0, 0.9, "yes"), item(1, 0.6, "yes"), item(2, 0.36, "yes"), item(3, 0.38, "no"), item(4, 0.1, "no")]
    gates = [
        parse_gate("min-recall", "t@0.35=1"),
        parse_gate("min-recall", "t=1"),
        parse_gate("min-specificity", "t@0.35=0.6"),
        parse_gate("min-precision", "t@0.35=0.75"),
        parse_gate("min-specificity", "t@0.371=0.5"),  # a threshold between the points of the fixed grid
        parse_gate("min-f1", "t@0.99=0"),
    ]
    report = build_report(items, 0.98, [t for _, _, t, _ in gates if t is not None])
    rows = check_gates(report, gates)
    assert [r["passed"] for r in rows] == [True, False, False, True, True, True]
    assert rows[0] == {"gate": "min-recall", "task": "t", "threshold": 0.35, "limit": 1.0, "value": 1.0, "passed": True}
    assert "threshold" not in rows[1] and rows[2]["value"] == 0.5
    for name, text in [("min-recall", "t@x=1"), ("min-recall", "t@1.5=1"), ("min-recall", "@0.5=1"),
                       ("min-recall", "t@0.5"), ("min-recall", "t=nan"), ("min-accuracy", "t@0.5=1")]:
        with pytest.raises(EvalError):
            parse_gate(name, text)


def test_gate_at_a_threshold_from_the_command_line(start, tmp_path, capsys):
    srv = start()
    f = cases_file(tmp_path, easy_cases())
    base = ["run", "--endpoint", srv.url, "--cases", f]
    assert eval_main(base + ["--min-recall", "demo.yn@0.05=1"]) == 0
    assert "gate PASS: min-recall demo.yn@0.05" in capsys.readouterr().out
    # These cases have no real "no", so there is no specificity. Such a gate must not pass.
    assert eval_main(base + ["--min-specificity", "demo.yn@0.95=0"]) == 1
    assert "metric not available" in capsys.readouterr().out
    assert eval_main(base + ["--min-recall", "demo.pick@0.5=0.1"]) == 1  # not a yes/no task
    assert eval_main(base + ["--max-ece", "demo.yn@0.5=1"]) == 2


def test_the_confidential_cases_give_one_result_for_each_item(start, tmp_path):
    out = tmp_path / "r.json"
    assert eval_main(["run", "--endpoint", start().url, "--cases",
                      os.path.join(CASES_DIR, "confidential.jsonl"), "--out", str(out)]) == 0
    tasks = json.loads(out.read_text(encoding="utf-8"))["tasks"]
    items, questions = tasks["filter.confidential:any"], tasks["filter.confidential"]
    assert questions["labelled"] == 3 * items["labelled"] and items["yes"]["support"] == questions["yes"]["support"]


def test_gate_report_content(start, tmp_path):
    srv = start()
    out = tmp_path / "r.json"
    eval_main(["run", "--endpoint", srv.url, "--cases", cases_file(tmp_path, easy_cases()),
               "--out", str(out), "--min-recall", "demo.yn=1.01"])
    r = json.loads(out.read_text())
    assert r["passed"] is False
    assert r["gates"][0] == {"gate": "min-recall", "task": "demo.yn", "limit": 1.01,
                             "value": 1.0, "passed": False}


def test_api_key_flow(start, tmp_path, monkeypatch):
    srv = start(api_key="k-123")
    f = cases_file(tmp_path, easy_cases())
    monkeypatch.setenv("TEST_EVAL_KEY", "k-123")
    assert eval_main(["run", "--endpoint", srv.url, "--cases", f, "--api-key-env", "TEST_EVAL_KEY"]) == 0
    monkeypatch.setenv("TEST_EVAL_KEY", "wrong")
    assert eval_main(["run", "--endpoint", srv.url, "--cases", f, "--api-key-env", "TEST_EVAL_KEY"]) == 2
    assert eval_main(["run", "--endpoint", srv.url, "--cases", f]) == 2
    monkeypatch.delenv("TEST_EVAL_KEY")
    assert eval_main(["run", "--endpoint", srv.url, "--cases", f, "--api-key-env", "TEST_EVAL_KEY"]) == 2


def test_unreachable_endpoint_and_bad_cases(tmp_path):
    f = cases_file(tmp_path, easy_cases())
    assert eval_main(["run", "--endpoint", "http://127.0.0.1:1/x", "--cases", f, "--timeout", "2"]) == 2
    bad = tmp_path / "bad.jsonl"
    bad.write_text("{oops\n")
    assert eval_main(["run", "--endpoint", "http://127.0.0.1:1/x", "--cases", str(bad)]) == 2
    bad.write_text(json.dumps({"task": "t", "state": "s", "questions": [
        {"id": "q", "prompt": "p", "options": YN}], "expected": {"q": "maybe"}}))
    with pytest.raises(EvalError):
        load_cases(str(bad))


def test_server_refuses_to_start_without_key_value(monkeypatch, capsys):
    monkeypatch.delenv("NO_SUCH_KEY_VAR", raising=False)
    assert server_main(["--backend", "overlap", "--api-key-env", "NO_SUCH_KEY_VAR"]) == 2


def test_parse_listen():
    assert parse_listen("127.0.0.1:8900") == ("127.0.0.1", 8900)
    assert parse_listen(":0") == ("127.0.0.1", 0)
    with pytest.raises(SystemExit):
        parse_listen("nonsense")
