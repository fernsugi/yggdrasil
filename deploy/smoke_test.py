#!/usr/bin/env python3
"""Smoke test for a running Yggdrasil, with the official Python MCP client.

It logs one decision, waits until the workers turn it into a merged card,
finds and reads the card, and measures how fast it can be read and how long an
answer is.

    pip install "mcp>=2.4,<3"
    python deploy/smoke_test.py --url http://127.0.0.1:7878/mcp --token-env YGG_ADMIN_TOKEN --timeout 180
    python deploy/smoke_test.py --stdio "yggd stdio --data-dir /tmp/ygg --as dev"

The stack of bootstrap.sh looks for new events once a minute, so it needs the longer
time. Exit code 0 means every step worked. The test writes one real card: run it
against a test installation, not against your organization's memory.
"""

from __future__ import annotations

import argparse
import asyncio
import math
import os
import re
import shlex
import sys
import time
import uuid

from mcp import Client, StdioServerParameters
from mcp.client.streamable_http import create_mcp_http_client, streamable_http_client

CORE_TOOLS = {"find", "search", "get_card", "browse", "log_decision", "propose_update", "whoami", "health"}
CARD_ID = re.compile(r"dc-\d{4}-\d{2}-\d{2}-[0-9a-z]+")
RATE_LIMITED = re.compile(r"rate_limited: retry after (\d+)s")


class Failed(Exception):
    """A step did not give the expected result."""


def check(ok: bool, what: str) -> None:
    if not ok:
        raise Failed(what)
    print(f"ok    {what}", flush=True)


def text_of(result) -> str:
    return "\n".join(c.text for c in result.content if getattr(c, "type", "") == "text")


async def timed_call(client: Client, tool: str, args: dict | None = None) -> tuple[str, float]:
    """Call a tool. Gives its answer, and how long it took in milliseconds.

    A person can read 120 times a minute, and two runs of this test read more. Then the
    server says how long to wait. This time does not count.
    """
    while True:
        started = time.perf_counter()
        result = await client.call_tool(tool, args or {})
        took = (time.perf_counter() - started) * 1000
        text = text_of(result)
        if not result.is_error:
            return text, took
        wait = RATE_LIMITED.search(text)
        # The limits for a day ask for many hours.
        if wait is None or int(wait[1]) > 60:
            raise Failed(f"{tool} failed: {text[:300]}")
        print(f"      no more calls in this minute, so {tool} waits for {wait[1]} s", flush=True)
        await asyncio.sleep(int(wait[1]) + 1)


async def call(client: Client, tool: str, args: dict | None = None) -> str:
    return (await timed_call(client, tool, args))[0]


async def measure(client: Client, tool: str, args: dict, rounds: int) -> tuple[float, int]:
    """Call a tool some times. Gives how long it takes (p95), and the length of its longest answer."""
    times = []
    size = 0
    for _ in range(rounds):
        answer, took = await timed_call(client, tool, args)
        times.append(took)
        size = max(size, len(answer))
    times.sort()
    p50, p95 = (times[math.ceil(len(times) * share) - 1] for share in (0.5, 0.95))
    print(f"      {tool}: p50 {p50:.0f} ms, p95 {p95:.0f} ms", flush=True)
    return p95, size


async def steps(client: Client, opts: argparse.Namespace) -> None:
    names = {t.name for t in (await client.list_tools()).tools}
    check(CORE_TOOLS <= names, f"the server offers its tools ({len(names)})")
    who = await call(client, "whoami")
    print(f"      {who.strip()[:160]}")

    # Words that no other card has, so that a second run finds its own card.
    mark = f"zeta{uuid.uuid4().hex[:10]}"
    await call(client, "log_decision", {
        "id": f"smoke-{mark}",
        "team": "platform",
        "title": f"Gateway timeout for {mark}",
        "what": f"We set the gateway timeout for {mark} to 10 seconds.",
        "why": f"Slow calls to {mark} blocked the queue.",
        "links": [{"incident": f"INC-{mark}"}],
    })
    check(True, "a decision was logged")

    started = time.monotonic()
    card = None
    while card is None and time.monotonic() - started < opts.timeout:
        answer = await call(client, "find", {"query": f"gateway timeout {mark}"})
        if mark in answer:
            card = CARD_ID.search(answer)
        if card is None:
            await asyncio.sleep(2.0)
    check(card is not None, f"the decision became a card that find returns ({time.monotonic() - started:.1f} s)")
    body = await call(client, "get_card", {"id": card.group(0)})
    check(f"Slow calls to {mark} blocked the queue." in body, f"get_card returns the reason ({card.group(0)})")

    # The targets of the design. All three are measured before the first one can fail.
    question = {"query": f"gateway timeout {mark}"}
    tools = {
        "get_card": ({"id": card.group(0)}, 100),
        "search": (question, opts.search_ms),
        "find": (question, 1000),
    }
    measured = {tool: await measure(client, tool, args, opts.rounds) for tool, (args, _) in tools.items()}
    for tool, (_, most) in tools.items():
        check(measured[tool][0] < most, f"{tool} answers in less than {most} ms (p95)")
    size = measured["find"][1]
    check(size // 4 < 2000, f"the longest answer of find has {size} characters (about {size // 4} tokens, 2000 are allowed)")


async def refused(url: str) -> bool:
    """True when the server refuses a wrong token with 401."""
    async with create_mcp_http_client(headers={"Authorization": "Bearer wrong-token"}) as http:
        reply = await http.post(url, json={"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}},
                                headers={"Accept": "application/json, text/event-stream"})
        return reply.status_code == 401


async def run(opts: argparse.Namespace) -> None:
    if opts.stdio:
        cmd, *args = shlex.split(opts.stdio)
        async with Client(StdioServerParameters(command=cmd, args=args)) as client:
            await steps(client, opts)
        return
    headers = {}
    if opts.token_env:
        token = os.environ.get(opts.token_env, "")
        if not token:
            raise Failed(f"the environment variable {opts.token_env} is empty")
        headers["Authorization"] = f"Bearer {token}"
        check(await refused(opts.url), "a wrong token is refused")
    async with create_mcp_http_client(headers=headers) as http:
        async with Client(streamable_http_client(opts.url, http_client=http)) as client:
            await steps(client, opts)


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    where = p.add_mutually_exclusive_group(required=True)
    where.add_argument("--url", help="the MCP address, for example http://127.0.0.1:7878/mcp")
    where.add_argument("--stdio", help="a command that speaks MCP over standard input and output")
    p.add_argument("--token-env", help="name of the environment variable that holds the bearer token")
    p.add_argument("--timeout", type=float, default=60, help="seconds to wait for the merged card")
    p.add_argument("--rounds", type=int, default=20, help="how often to measure each tool that reads")
    p.add_argument("--search-ms", type=int, default=1000,
                   help="how long search may take (p95). The target for the database alone is 200, and an embedding model adds its time")
    opts = p.parse_args()
    try:
        asyncio.run(run(opts))
    except Failed as e:
        print(f"FAIL  {e}", file=sys.stderr)
        return 1
    print("all steps passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
