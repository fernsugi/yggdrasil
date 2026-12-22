"""HTTP layer: standard library only (http.server and threading)."""

from __future__ import annotations

import hmac
import json
import sys
import threading
from dataclasses import replace
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from . import contract
from .backends import BackendError, Scorer
from .contract import ContractError, Limits


DRAIN_MAX = 1 << 20  # bodies up to this size are read and dropped on early errors
REQUEST_TIMEOUT = 30.0  # seconds a connection may sit idle or send slowly


def bearer_ok(header: str, api_key: str) -> bool:
    """Check 'Bearer <key>'. The scheme name is case-insensitive (RFC 7235)."""
    scheme, _, token = header.strip().partition(" ")
    if scheme.casefold() != "bearer":
        return False
    return hmac.compare_digest(token.strip().encode("utf-8"), api_key.encode("utf-8"))


def make_server(
    scorer: Scorer,
    host: str = "127.0.0.1",
    port: int = 0,
    api_key: str | None = None,
    limits: Limits = Limits(),
    request_timeout: float | None = REQUEST_TIMEOUT,
) -> ThreadingHTTPServer:
    if scorer.max_options is not None and scorer.max_options < limits.max_options:
        limits = replace(limits, max_options=scorer.max_options)

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        server_version = "ygg-decide"
        # A socket timeout: a client that stalls cannot hold a thread forever.
        timeout = request_timeout

        def log_message(self, fmt, *args):  # quiet by default
            pass

        def _send(self, status: int, body: dict, extra: dict | None = None) -> None:
            raw = json.dumps(body, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            for k, v in (extra or {}).items():
                self.send_header(k, v)
            self.end_headers()
            self.wfile.write(raw)

        def _err(self, status: int, text: str, extra: dict | None = None) -> None:
            self._send(status, {"error": text}, extra)

        def _drain(self) -> None:
            """Read and drop a small unread body so the client sees our answer, not a reset."""
            try:
                length = int(self.headers.get("Content-Length", "0"))
            except ValueError:
                length = -1
            if 0 <= length <= DRAIN_MAX:
                self.rfile.read(length)
            else:
                self.close_connection = True

        def do_GET(self):
            if self.path.split("?")[0] == "/health":
                self._send(200, {"status": "ok", "backend": scorer.name})
            else:
                self._err(404, "not found")

        def do_POST(self):
            if api_key is not None:
                if not bearer_ok(self.headers.get("Authorization", ""), api_key):
                    self._drain()
                    return self._err(401, "unauthorized", {"WWW-Authenticate": "Bearer"})
            try:
                length = int(self.headers.get("Content-Length", ""))
                if length < 0:
                    raise ValueError
            except ValueError:
                self.close_connection = True
                return self._err(400, "Content-Length is required")
            if length > limits.max_body_bytes:
                self._drain()  # a huge body is not read: the connection closes
                return self._err(413, "body too large")
            body = self.rfile.read(length)
            try:
                request = contract.parse_request(body, limits)
            except ContractError as e:
                return self._err(400, str(e))
            try:
                results = []
                for q in request.questions:
                    s = scorer.score(request.state, q)
                    results.append((s.probs, s.input_tokens, s.output_tokens))
                response = contract.build_response(request, results)
            except BackendError as e:
                return self._err(502, str(e))
            except Exception as e:  # never leak details to the caller
                print(f"decide_server: internal error: {e!r}", file=sys.stderr)
                return self._err(500, "internal error")
            self._send(200, response)

    server = ThreadingHTTPServer((host, port), Handler)
    server.daemon_threads = True
    return server


def serve_in_thread(server: ThreadingHTTPServer) -> threading.Thread:
    # A short poll interval: shutdown() waits for one interval.
    t = threading.Thread(target=server.serve_forever, args=(0.02,), daemon=True)
    t.start()
    return t
