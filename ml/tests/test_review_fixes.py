"""Tests for problems found in review. Each one failed before its fix."""

import json
import math
import socket
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

from conftest import GOOD, post
from decide_server.backends import BackendError
from decide_server.backends.openai_logprobs import OpenAILogprobsScorer
from decide_server.backends.overlap import OverlapScorer
from decide_server.contract import Question
from eval.__main__ import main as eval_main
from eval.runner import EvalError, call_endpoint, check_answers, load_cases


# --- eval: the client side must accept what the contract allows -------------

CASE = {
    "task": "t",
    "state": "s",
    "questions": [
        {"id": "a", "prompt": "p", "options": ["yes", "no"]},
        {"id": "b", "prompt": "p", "options": ["x", "y", "z"]},
    ],
}


def test_eval_accepts_answers_in_any_order():
    reply = {"answers": [{"id": "b", "probs": [0.2, 0.3, 0.5]}, {"id": "a", "probs": [0.9, 0.1]}]}
    out = check_answers(CASE, reply)
    assert out == {"a": [0.9, 0.1], "b": [0.2, 0.3, 0.5]}


def test_eval_scales_scores_that_do_not_sum_to_one():
    # The contract (HttpDecider docs) allows scores in [0, 1] that the client scales.
    reply = {"answers": [{"id": "a", "probs": [0.2, 0.2]}, {"id": "b", "probs": [0.1, 0.1, 0.2]}]}
    out = check_answers(CASE, reply)
    assert out["a"] == [0.5, 0.5]
    assert [round(p, 9) for p in out["b"]] == [0.25, 0.25, 0.5]


@pytest.mark.parametrize("answers", [
    [{"id": "a", "probs": [0.9, 0.1]}],  # one missing
    [{"id": "a", "probs": [0.9, 0.1]}, {"id": "a", "probs": [0.9, 0.1]}],  # twice
    [{"id": "a", "probs": [0.9, 0.1]}, {"id": "b", "probs": [1, 0, 0]}, {"id": "c", "probs": [1]}],
    [{"id": "a", "probs": [1.5, 0]}, {"id": "b", "probs": [1, 0, 0]}],  # above 1
    [{"id": "a", "probs": [-0.1, 0]}, {"id": "b", "probs": [1, 0, 0]}],  # negative
    [{"id": "a", "probs": [0, 0]}, {"id": "b", "probs": [1, 0, 0]}],  # all zero
    [{"id": "a", "probs": ["1", 0]}, {"id": "b", "probs": [1, 0, 0]}],  # a string
    [{"id": "a", "probs": [True, 0]}, {"id": "b", "probs": [1, 0, 0]}],  # a bool
    [{"id": "a", "probs": [float("nan"), 0.5]}, {"id": "b", "probs": [1, 0, 0]}],
    [{"id": "a", "probs": [0.9]}, {"id": "b", "probs": [1, 0, 0]}],  # wrong count
    [{"id": ["a"], "probs": [0.9, 0.1]}, {"id": "b", "probs": [1, 0, 0]}],  # an id that is a list
    [{"id": "a", "probs": [10**400, 0]}, {"id": "b", "probs": [1, 0, 0]}],  # a huge integer
    ["a", "b"],  # not objects
])
def test_eval_refuses_broken_answers(answers):
    with pytest.raises(EvalError):
        check_answers(CASE, {"answers": answers})


def test_bad_expected_field_is_a_clean_error(tmp_path):
    p = tmp_path / "c.jsonl"
    row = dict(CASE, expected=["yes"])
    p.write_text(json.dumps(row), encoding="utf-8")
    with pytest.raises(EvalError):
        load_cases(str(p))
    assert eval_main(["run", "--endpoint", "http://127.0.0.1:1/x", "--cases", str(p)]) == 2


def test_bad_question_id_is_a_clean_error(tmp_path):
    p = tmp_path / "c.jsonl"
    row = {"task": "t", "state": "s", "questions": [{"id": 5, "prompt": "p", "options": ["a"]}]}
    p.write_text(json.dumps(row), encoding="utf-8")
    with pytest.raises(EvalError):
        load_cases(str(p))


# --- server: the option cap depends on the backend ---------------------------

def wide_question(n):
    return {"state": "node 7", "questions": [
        {"id": "branch", "prompt": "Which branch?", "options": [f"node {i}" for i in range(n)]}]}


def test_overlap_accepts_more_than_26_options(start):
    # Placement asks for one child among all children of a node. A wide tree
    # level must not fail with the backend that has no letter labels.
    srv = start(OverlapScorer())
    status, out = post(srv.url, wide_question(40))
    assert status == 200
    probs = out["answers"][0]["probs"]
    assert len(probs) == 40 and math.isclose(sum(probs), 1.0)


def test_letter_label_backend_still_caps_at_26(start):
    srv = start(OpenAILogprobsScorer("http://127.0.0.1:1/v1", "m", timeout=1))
    status, out = post(srv.url, wide_question(27))
    assert status == 400 and "26" in out["error"]


# --- server: bearer scheme is case-insensitive (RFC 7235) --------------------

def test_bearer_scheme_any_case(start):
    srv = start(api_key="k-1")
    assert post(srv.url, GOOD, {"Authorization": "bearer k-1"})[0] == 200
    assert post(srv.url, GOOD, {"Authorization": "BEARER k-1"})[0] == 200
    assert post(srv.url, GOOD, {"Authorization": "bearer k-2"})[0] == 401


# --- server: a client that never finishes must not hold a thread forever -----

def test_slow_client_is_cut_off(start):
    srv = start(request_timeout=0.5)
    host, port = srv.server.server_address
    with socket.create_connection((host, port), timeout=5) as s:
        s.sendall(b"POST /decide HTTP/1.1\r\nHost: x\r\nContent-Length: 100\r\n\r\n{")
        t0 = time.monotonic()
        try:
            data = s.recv(1024)
        except socket.timeout:
            pytest.fail("server kept the connection open")
        assert data == b"" or data.startswith(b"HTTP/1.")
        assert time.monotonic() - t0 < 4


# --- openai-logprobs: slow and odd upstream replies --------------------------

class Upstream:
    def __init__(self, reply=None, delay=0.0):
        outer = self
        self.reply, self.delay = reply, delay

        class H(BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def do_POST(self):
                self.rfile.read(int(self.headers["Content-Length"]))
                time.sleep(outer.delay)
                raw = json.dumps(outer.reply).encode()
                try:
                    self.send_response(200)
                    self.send_header("Content-Length", str(len(raw)))
                    self.end_headers()
                    self.wfile.write(raw)
                except OSError:
                    pass

        self.httpd = HTTPServer(("127.0.0.1", 0), H)
        self.thread = threading.Thread(target=self.httpd.serve_forever, args=(0.02,), daemon=True)
        self.thread.start()
        self.base = f"http://127.0.0.1:{self.httpd.server_address[1]}/v1"

    def close(self):
        self.httpd.shutdown()
        self.httpd.server_close()
        self.thread.join(5)


def reply_with(top, usage=None):
    r = {"choices": [{"logprobs": {"content": [{"token": "A", "logprob": 0, "top_logprobs": top}]}}]}
    if usage is not None:
        r["usage"] = usage
    return r


def test_slow_upstream_gives_502(start):
    up = Upstream(reply_with([{"token": "A", "logprob": 0}]), delay=1.5)
    try:
        srv = start(OpenAILogprobsScorer(up.base, "m", timeout=0.5))
        body = {"state": "s", "questions": [{"id": "q", "prompt": "p", "options": ["yes", "no"]}]}
        status, out = post(srv.url, body)
        assert status == 502 and out["error"]
    finally:
        up.close()


@pytest.mark.parametrize("reply", [
    reply_with([{"token": "A", "logprob": "not a number"}]),
    reply_with([{"token": "A", "logprob": None}]),
    reply_with([{"token": "A", "logprob": 1e6}]),  # exp overflows
    {"choices": "odd"},
    ["odd"],
])
def test_odd_upstream_reply_gives_502_not_500(start, reply):
    up = Upstream(reply)
    try:
        srv = start(OpenAILogprobsScorer(up.base, "m", timeout=5))
        body = {"state": "s", "questions": [{"id": "q", "prompt": "p", "options": ["yes", "no"]}]}
        assert post(srv.url, body)[0] == 502
    finally:
        up.close()


@pytest.mark.parametrize("usage", [["odd"], {"prompt_tokens": "x", "completion_tokens": -3}])
def test_odd_usage_counts_as_zero(start, usage):
    up = Upstream(reply_with([{"token": "A", "logprob": -0.1}], usage=usage))
    try:
        srv = start(OpenAILogprobsScorer(up.base, "m", timeout=5))
        body = {"state": "s", "questions": [{"id": "q", "prompt": "p", "options": ["yes", "no"]}]}
        status, out = post(srv.url, body)
        assert status == 200 and out["usage"] == {"input_tokens": 0, "output_tokens": 0}
    finally:
        up.close()


# --- transformers backend and LoRA template: train and serve must agree ------

class FakeTok:
    """Sentencepiece-like: ' A' is one token, 'A' alone is one token too."""

    chat_template = "something"
    bos = 1

    def encode(self, text, add_special_tokens=False):
        table = {"A": [30], "B": [31], "C": [32], " A": [40], " B": [41], " C": [42]}
        return table.get(text, [7, 8])

    def apply_chat_template(self, messages, tokenize=False, add_generation_prompt=True):
        return "<s>[chat]" + messages[-1]["content"]


def test_lora_answer_token_is_the_token_the_server_reads():
    import train
    from decide_server.backends.transformers_backend import label_token_ids

    tok = FakeTok()
    for idx in range(3):
        assert train.answer_token_id(tok, idx, 3) == label_token_ids(tok, 3)[idx]


def test_adapter_is_served_with_the_training_prompt():
    from decide_server import prompt as P
    from decide_server.backends.transformers_backend import TransformersScorer

    sc = object.__new__(TransformersScorer)
    sc.tokenizer = FakeTok()
    q = Question("q", "p", ("x", "y"))
    sc.prompt_format = "plain"  # what --adapter-path selects by default
    text, special = sc._text("s", q)
    assert text == P.plain_prompt("s", "p", ("x", "y")) and special is True
    sc.prompt_format = "chat"
    text, special = sc._text("s", q)
    # the chat template already holds the special tokens: do not add them twice
    assert text.startswith("<s>[chat]") and special is False
    assert TransformersScorer.pick_format("auto", FakeTok(), adapter=True) == "plain"
    assert TransformersScorer.pick_format("auto", FakeTok(), adapter=False) == "chat"
    assert TransformersScorer.pick_format("chat", FakeTok(), adapter=True) == "chat"


# --- hostile or broken input must not crash either side ---------------------

DEEP = "[" * 200_000


def test_server_answers_400_to_a_deeply_nested_body(start):
    status, body = post(start().url, DEEP.encode())
    assert status == 400
    assert "error" in body


class _CutOff(BaseHTTPRequestHandler):
    """Promises more bytes than it sends, or sends deeply nested JSON."""

    deep = False

    def log_message(self, fmt, *args):
        pass

    def do_POST(self):
        self.rfile.read(int(self.headers["Content-Length"]))
        body = DEEP.encode() if self.deep else b"{"
        self.send_response(200)
        self.send_header("Content-Length", str(len(body) + (0 if self.deep else 50)))
        self.end_headers()
        self.wfile.write(body)
        self.close_connection = True


class _Deep(_CutOff):
    deep = True


@pytest.mark.parametrize("handler", [_CutOff, _Deep])
def test_a_broken_reply_is_a_clear_error_on_both_clients(handler):
    srv = HTTPServer(("127.0.0.1", 0), handler)
    threading.Thread(target=srv.serve_forever, args=(0.02,), daemon=True).start()
    url = f"http://127.0.0.1:{srv.server_address[1]}"
    try:
        with pytest.raises(EvalError):
            call_endpoint(url, CASE, None, 5.0)
        scorer = OpenAILogprobsScorer(url + "/v1", "m")
        with pytest.raises(BackendError):
            scorer.score("s", Question("a", "p", ("yes", "no")))
    finally:
        srv.shutdown()
        srv.server_close()


def test_case_files_with_broken_text_are_clear_errors(tmp_path):
    bad = tmp_path / "bad.jsonl"
    bad.write_bytes(b'{"task": "\xff"}\n')
    with pytest.raises(EvalError, match="UTF-8"):
        load_cases(str(bad))
    bad.write_text(DEEP, encoding="utf-8")
    with pytest.raises(EvalError, match="bad JSON"):
        load_cases(str(bad))


def test_a_half_character_in_a_case_does_not_crash_the_client(start):
    case = dict(CASE, state="broken \ud800 text")
    reply, _ms = call_endpoint(start().url, case, None, 5.0)
    assert len(reply["answers"]) == 2
