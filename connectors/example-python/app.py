"""Example connector: reads the items of a small JSON API.

The API that it reads (made up, but common):

    GET {base_url}/items?limit=50&after=<cursor>
    Authorization: Bearer <token>

    {"items": [{"id": 7, "type": "ticket", "created_at": "2026-12-05T10:00:00Z",
                "author": "u-7", "title": "...", "text": "...", "url": "..."}],
     "next": "<cursor>", "more": false}

The same service can also push one item with a webhook. It signs the body:
X-Example-Signature is the hex HMAC-SHA256 of the body.

Config in the allowlist entry:

    config:
      base_url: https://api.example.com
      team: payments        # optional
"""

import hashlib
import hmac
import json
from urllib.parse import urlencode

import wit
from componentize_py_types import Err
from wit.imports.yggdrasil.connector_v0_1 import host, types

PAGE = 50

KINDS = {"ticket": types.EventKind.TICKET, "doc": types.EventKind.DOC}


def config():
    """The config that the organization gave this connector."""
    value = json.loads(host.get_config()) or {}
    if not value.get("base_url"):
        raise Err("the config has no base_url")
    return value


def to_event(item, team):
    """One item of the API in the shape that Yggdrasil reads."""
    return types.Event(
        kind=KINDS.get(item.get("type"), types.EventKind.DOC),
        id=str(item["id"]),
        time=item["created_at"],
        # The id in the source system. Yggdrasil maps it to a person.
        people=[item["author"]] if item.get("author") else [],
        lang=item.get("lang"),
        team=team,
        title=item.get("title"),
        content=item["text"],
        links=[types.Link(kind="url", target=item["url"])] if item.get("url") else [],
    )


def fetch_page(cfg, cursor):
    """One page of items after the cursor."""
    query = {"limit": PAGE}
    if cursor:
        query["after"] = cursor
    response = host.http_fetch(
        types.HttpRequest(
            method="GET",
            url=f"{cfg['base_url'].rstrip('/')}/items?{urlencode(query)}",
            headers=[
                ("Authorization", f"Bearer {host.get_secret('EXAMPLE_API_TOKEN')}"),
                ("Accept", "application/json"),
            ],
            body=None,
        )
    )
    if response.status != 200:
        # Yggdrasil shows this text to the operators and tries again later.
        raise Err(f"the API answered with status {response.status}")
    return json.loads(response.body)


def reply(status, text, events=()):
    """The answer to a webhook call."""
    return types.WebhookReply(
        status=status,
        content_type="text/plain; charset=utf-8",
        body=text.encode(),
        events=list(events),
    )


@wit.guest
class Connector(wit.WorldExports):
    """The two entry points. Each call is a fresh start: nothing in memory
    is kept, only the cursor."""

    def poll_events(self, cursor):
        cfg = config()
        page = fetch_page(cfg, cursor)
        events = [to_event(item, cfg.get("team")) for item in page["items"]]
        host.log(types.LogLevel.INFO, f"{len(events)} new items")
        return types.Batch(
            events=events,
            cursor=page.get("next") or cursor,
            more=bool(page.get("more")),
        )

    def webhook(self, request):
        headers = {name.lower(): value for name, value in request.headers}
        secret = host.get_secret("EXAMPLE_WEBHOOK_SECRET").encode()
        want = hmac.new(secret, request.body, hashlib.sha256).hexdigest()
        given = headers.get("x-example-signature", "")
        if not hmac.compare_digest(want.encode(), given.encode()):
            return reply(401, "bad signature")
        call = json.loads(request.body)
        if "challenge" in call:
            # Many services check a new address: they want this text back.
            return reply(200, str(call["challenge"]))
        return reply(200, "ok", [to_event(call["item"], config().get("team"))])
