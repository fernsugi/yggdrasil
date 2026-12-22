import json
import os
import sys
import threading
import urllib.error
import urllib.request

import pytest

ML_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
sys.path.insert(0, ML_DIR)
sys.path.insert(1, os.path.join(ML_DIR, "lora"))  # for "import train"

from decide_server.backends.overlap import OverlapScorer  # noqa: E402
from decide_server.contract import Limits  # noqa: E402
from decide_server.server import make_server, serve_in_thread  # noqa: E402

CASES_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "eval", "cases")


def post(url, body, headers=None, raw=False):
    """Return (status, parsed json) for a POST."""
    data = body if isinstance(body, bytes) else json.dumps(body).encode("utf-8")
    h = {"Content-Type": "application/json", **(headers or {})}
    req = urllib.request.Request(url, data, h, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            return r.status, json.loads(r.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read())


class Running:
    def __init__(self, scorer, **kw):
        self.server = make_server(scorer, "127.0.0.1", 0, **kw)
        self.thread = serve_in_thread(self.server)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}/decide"

    def stop(self):
        self.server.shutdown()
        self.server.server_close()


@pytest.fixture
def start():
    started = []

    def _start(scorer=None, **kw):
        r = Running(scorer or OverlapScorer(), **kw)
        started.append(r)
        return r

    yield _start
    for r in started:
        r.stop()


GOOD = {
    "state": "We use Tokyo for the meeting.",
    "questions": [
        {"id": "a", "prompt": "Where?", "options": ["Tokyo", "Paris", "Lima"]},
        {"id": "b", "prompt": "Confidential?", "options": ["yes", "no"]},
    ],
}
