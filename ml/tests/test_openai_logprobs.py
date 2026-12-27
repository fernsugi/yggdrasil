import json
import math
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

from conftest import GOOD, post
from decide_server.backends import BackendError
from decide_server.backends.openai_logprobs import OpenAILogprobsScorer


class Mock:
    """A tiny OpenAI-compatible server. `top` is what it returns as top logprobs."""

    def __init__(self, top, status=200, key=None):
        self.top, self.status, self.key = top, status, key
        self.requests = []
        outer = self

        class H(BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                outer.requests.append((self.path, self.headers.get("Authorization"), body))
                if outer.status != 200:
                    self.send_response(outer.status)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                reply = {
                    "choices": [{"logprobs": {"content": [{"token": "A", "logprob": -0.1,
                                                            "top_logprobs": outer.top}]}}],
                    "usage": {"prompt_tokens": 42, "completion_tokens": 1},
                }
                raw = json.dumps(reply).encode()
                self.send_response(200)
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

        self.httpd = HTTPServer(("127.0.0.1", 0), H)
        threading.Thread(target=self.httpd.serve_forever, args=(0.02,), daemon=True).start()
        self.base = f"http://127.0.0.1:{self.httpd.server_address[1]}/v1"

    def close(self):
        self.httpd.shutdown()
        self.httpd.server_close()


@pytest.fixture
def mock():
    made = []

    def _m(*a, **k):
        m = Mock(*a, **k)
        made.append(m)
        return m

    yield _m
    for m in made:
        m.close()


def tops(**kw):
    return [{"token": t, "logprob": math.log(p)} for t, p in kw.items()]


def test_probabilities_from_logprobs(mock):
    m = mock(tops(A=0.6, B=0.3, C=0.1))
    sc = OpenAILogprobsScorer(m.base, "demo-model", api_key="k1")
    from decide_server.contract import Question

    out = sc.score("state text", Question("q", "Pick one", ("x", "y", "z")))
    assert [round(p, 6) for p in out.probs] == [0.6, 0.3, 0.1]
    assert (out.input_tokens, out.output_tokens) == (42, 1)
    path, auth, body = m.requests[0]
    assert path == "/v1/chat/completions" and auth == "Bearer k1"
    assert body["max_tokens"] == 1 and body["logprobs"] is True and body["model"] == "demo-model"
    text = body["messages"][-1]["content"]
    assert 'A. "x"' in text and 'B. "y"' in text and 'C. "z"' in text and '"state text"' in text


def test_whitespace_tokens_merge_and_other_tokens_are_ignored(mock):
    top = [{"token": " A", "logprob": math.log(0.3)}, {"token": "A", "logprob": math.log(0.3)},
           {"token": "B", "logprob": math.log(0.2)}, {"token": "The", "logprob": math.log(0.2)}]
    sc = OpenAILogprobsScorer(mock(top).base, "m")
    from decide_server.contract import Question

    out = sc.score("s", Question("q", "p", ("x", "y")))
    total = sum(out.probs)
    assert math.isclose(out.probs[0] / total, 0.75, abs_tol=1e-6)


def test_missing_label_gets_a_tiny_share(mock):
    sc = OpenAILogprobsScorer(mock(tops(A=0.9)).base, "m")
    from decide_server.contract import Question

    out = sc.score("s", Question("q", "p", ("x", "y")))
    assert out.probs[1] > 0 and out.probs[1] < 1e-6


def test_no_label_at_all_is_an_error(mock):
    sc = OpenAILogprobsScorer(mock(tops(Hello=0.9)).base, "m")
    from decide_server.contract import Question

    with pytest.raises(BackendError):
        sc.score("s", Question("q", "p", ("x", "y")))


def test_a_thinking_model_needs_more_fields(mock):
    from decide_server.contract import Question

    question = Question("q", "p", ("x", "y"))
    thinks = tops(**{"<think>": 0.99})
    with pytest.raises(BackendError, match="--openai-extra-body"):
        OpenAILogprobsScorer(mock(thinks).base, "m").score("s", question)
    extra = {"chat_template_kwargs": {"enable_thinking": False}}
    m = mock(tops(A=0.9, B=0.1))
    OpenAILogprobsScorer(m.base, "m", extra_body=extra).score("s", question)
    body = m.requests[0][2]
    assert body["chat_template_kwargs"] == {"enable_thinking": False}
    assert body["max_tokens"] == 1 and body["model"] == "m"
    for name in ["model", "messages", "max_tokens", "logprobs", "stream"]:
        with pytest.raises(ValueError, match=name):
            OpenAILogprobsScorer(m.base, "m", extra_body={name: 1})


@pytest.mark.parametrize("bad", ["[1]", "no json", '{"model": "other"}'])
def test_the_command_checks_the_extra_body(bad, capsys):
    from decide_server.__main__ import main

    args = ["--backend", "openai-logprobs", "--openai-base-url", "http://127.0.0.1:1/v1"]
    with pytest.raises(SystemExit) as stopped:
        main([*args, "--openai-model", "m", "--openai-extra-body", bad])
    said = f"{stopped.value.code} {capsys.readouterr().err}"
    assert "--openai-extra-body" in said


def test_the_command_sets_the_time_for_one_question(monkeypatch, capsys):
    from decide_server import __main__ as command

    seen = []

    def stop(scorer, *_):
        seen.append(scorer.timeout)
        raise SystemExit(0)

    monkeypatch.setattr(command, "make_server", stop)
    args = ["--backend", "openai-logprobs", "--openai-base-url", "http://127.0.0.1:1/v1"]
    args += ["--openai-model", "m"]
    for more in ([], ["--openai-timeout", "900"]):
        with pytest.raises(SystemExit):
            command.main(args + more)
    for bad in ("0", "-1", "soon", "nan", "1e9"):
        with pytest.raises(SystemExit):
            command.main([*args, "--openai-timeout", bad])
        assert "--openai-timeout" in capsys.readouterr().err
    assert seen == [60.0, 900.0]


def test_through_the_decide_server(mock, start):
    m = mock(tops(A=0.7, B=0.3))
    srv = start(OpenAILogprobsScorer(m.base, "m"))
    body = {"state": "s", "questions": [{"id": "q", "prompt": "p", "options": ["yes", "no"]}]}
    status, out = post(srv.url, body)
    assert status == 200
    assert [round(p, 6) for p in out["answers"][0]["probs"]] == [0.7, 0.3]
    assert out["usage"] == {"input_tokens": 42, "output_tokens": 1}


def test_model_server_failure_gives_502(mock, start):
    srv = start(OpenAILogprobsScorer(mock([], status=500).base, "m"))
    assert post(srv.url, GOOD)[0] == 502
    dead = OpenAILogprobsScorer("http://127.0.0.1:1/v1", "m", timeout=2)
    srv2 = start(dead)
    assert post(srv2.url, GOOD)[0] == 502
