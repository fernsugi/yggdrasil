import copy
import json
import math

from conftest import GOOD, post
from decide_server.contract import Limits, normalize


def test_good_request(start):
    srv = start()
    status, body = post(srv.url, GOOD)
    assert status == 200
    assert [a["id"] for a in body["answers"]] == ["a", "b"]
    assert [len(a["probs"]) for a in body["answers"]] == [3, 2]
    for a in body["answers"]:
        assert math.isclose(sum(a["probs"]), 1.0, abs_tol=1e-9)
        assert all(0 <= p <= 1 for p in a["probs"])
    assert set(body["usage"]) == {"input_tokens", "output_tokens"}


def test_option_order_is_kept(start):
    srv = start()
    _, body = post(srv.url, GOOD)
    probs = body["answers"][0]["probs"]
    assert probs[0] == max(probs)  # "Tokyo" is in the state


def test_bad_requests_give_400_with_json_error(start):
    srv = start()
    bad = [
        b"not json",
        b"\xff\xfe",
        b"[]",
        {"questions": GOOD["questions"]},
        {"state": 5, "questions": GOOD["questions"]},
        {"state": "x", "questions": []},
        {"state": "x", "questions": "no"},
        {"state": "x", "questions": [5]},
        {"state": "x", "questions": [{"id": "", "prompt": "p", "options": ["a"]}]},
        {"state": "x", "questions": [{"id": "a", "prompt": "p", "options": []}]},
        {"state": "x", "questions": [{"id": "a", "prompt": "p", "options": [1, 2]}]},
        {"state": "x", "questions": [{"id": "a", "prompt": 3, "options": ["a"]}]},
        {"state": "x", "questions": [{"id": "a", "prompt": "p", "options": ["a"]}] * 2},
    ]
    for body in bad:
        status, out = post(srv.url, body)
        assert status == 400, body
        assert isinstance(out["error"], str) and out["error"]


def test_caps(start):
    srv = start(limits=Limits(max_body_bytes=400, max_questions=2, max_options=3))
    status, out = post(srv.url, GOOD | {"questions": GOOD["questions"] * 1})
    assert status == 200
    q = copy.deepcopy(GOOD["questions"][0])
    many = [dict(q, id=f"q{i}") for i in range(3)]
    assert post(srv.url, {"state": "s", "questions": many})[0] == 400
    wide = dict(q, options=["a", "b", "c", "d"])
    assert post(srv.url, {"state": "s", "questions": [wide]})[0] == 400
    assert post(srv.url, {"state": "x" * 5000, "questions": [q]})[0] == 413


def test_api_key(start):
    srv = start(api_key="s3cret")
    assert post(srv.url, GOOD)[0] == 401
    assert post(srv.url, GOOD, {"Authorization": "Bearer wrong"})[0] == 401
    assert post(srv.url, GOOD, {"Authorization": "s3cret"})[0] == 401
    assert post(srv.url, GOOD, {"Authorization": "Bearer s3cret"})[0] == 200


def test_health(start):
    import urllib.request

    srv = start()
    with urllib.request.urlopen(srv.url.rsplit("/", 1)[0] + "/health") as r:
        assert json.loads(r.read())["status"] == "ok"


def test_normalize():
    assert normalize([1, 1, 2]) == [0.25, 0.25, 0.5]
    assert normalize([0, 0]) == [0.5, 0.5]
    assert normalize([float("nan"), -1, 3]) == [0.0, 0.0, 1.0]
    for xs in ([0.1] * 7, [1e-12, 3.3, 7.1], [1 / 3] * 3):
        # fsum: the plain sum() rounds differently before Python 3.12.
        assert math.fsum(normalize(xs)) == 1.0


def test_backend_that_breaks_the_contract_gives_500(start):
    from decide_server.backends import Scored, Scorer

    class Bad(Scorer):
        name = "bad"

        def score(self, state, question):
            return Scored([1.0])  # wrong length

    srv = start(Bad())
    status, out = post(srv.url, GOOD)
    assert status == 500 and out["error"] == "internal error"
