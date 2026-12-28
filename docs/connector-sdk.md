# Connect a source system

A connector brings events into Yggdrasil: meetings, chats, tickets, merged
changes, documents. This page is for people who connect a system. The design
is in [connectors.md](connectors.md).

## Which way fits?

| Your system | Use | You write |
|---|---|---|
| can send a signed HTTP request | [the webhook](#send-events-over-http) | a few lines in your system |
| can only write files, or sends e-mail files | [a drop folder](#drop-files) | nothing |
| has an MCP server already | [that server](#use-an-mcp-server-that-exists) | nothing. The operator says where the fields are |
| has its own API or its own webhooks | [a WASM connector](#write-a-wasm-connector) | a small program in any language that compiles to a WebAssembly component |
| is an AI tool with MCP | the MCP tool `log_decision` | nothing |

All of them give events in one shape. All events take the same way through
the pipeline. Small talk is dropped. An event with a credential or with something
confidential is held as a whole, until its owner decides. An event that says the
same as a card becomes one more source of this card. See
[architecture.md](architecture.md).

## The event

```json
{
  "id": "T-17",
  "type": "ticket",
  "time": "2026-12-05T10:00:00Z",
  "people": ["u-17"],
  "team": "payments",
  "lang": "en",
  "title": "Timeouts of the card service",
  "content": "We agreed to raise the timeout to 30 seconds, because ...",
  "links": [{"kind": "url", "target": "https://tickets.example.com/T-17"}]
}
```

| Field | Meaning |
|---|---|
| `id` | The id of the item in your system, 1 to 256 bytes. A plain letter or digit is one byte, a Chinese or Japanese character is three. The same item must keep the same id: repeats are dropped by `source` and `id`. A changed item that must be read again needs a new id. |
| `type` | `meeting`, `chat`, `code`, `doc`, `ticket`, `voice`, `email` or `note`. |
| `time` | When it happened, in RFC 3339. A time without a zone is UTC. A time in the future becomes the time when the event came in: nothing is said later than it arrives. |
| `people` | Who took part, as account names of your system. An admin maps them to person ids (tool `map_identity`). An unknown name becomes an opaque id, and the name is not stored on cards. At most 500: an event with more is refused. |
| `team` | The team that owns the item: a slug of `a-z`, `0-9`, `-`, `_`, `.`. Leave it out when you do not know it. Then the `team` of the source in the config counts. When the source has none, the item belongs to the team `default`, see [Filters](policy.md#filters). The entry of a WASM connector has no `team`, so such a connector sends it itself. |
| `lang` | The language code of the text, for example `en` or `zh-Hant-TW`. Leave it out when you do not know it. |
| `title` | A title. |
| `content` | The text, up to 1,000,000 bytes together with all the other fields. Send the words as they were said or written, not a summary, when you have them. |
| `links` | Where it comes from and what belongs to it. The kinds `source` and `confirmed-by` belong to Yggdrasil. A link with a kind over 64 characters or a target over 2,000 characters is left out. At most 200: an event with more is refused. |

When an event is bad, the error names the field and what belongs there. It does
not repeat the value: errors also go to the log and to the admins.

You do not set the `source`. The server sets it: it is the name in the config
or in the allowlist.

Send only what can hold a decision. A chat bot that sends every message costs
model calls and finds nothing.

## Send events over HTTP

The operator adds the source to the config of the server and gives you a
secret:

```yaml
connect:
  webhooks:
    - source: acme-tickets
      secret_env: [YGG_INGEST_ACME_TICKETS]
      team: payments
```

Send `POST /ingest/acme-tickets` with one event or a list of events as JSON.
Sign each request: `X-Ygg-Signature` is `v1=` and the hex HMAC-SHA256 of the
timestamp, a dot and the body.

```sh
body='{"id":"T-17","type":"ticket","time":"2026-12-05T10:00:00Z","people":["u-17"],"content":"We agreed to raise the timeout to 30 seconds."}'
time=$(date +%s)
sign=$(printf '%s.%s' "$time" "$body" | openssl dgst -sha256 -hmac "$SECRET" | sed 's/^.* //')
curl -X POST https://ygg.example.com/ingest/acme-tickets \
  -H "X-Ygg-Timestamp: $time" -H "X-Ygg-Signature: v1=$sign" \
  --data-binary "$body"
```

| Answer | Meaning | What to do |
|---|---|---|
| 202 | All events are in the queue. | Nothing. |
| 400, 408 | The body was cut off or came too slowly. | Send it again. |
| 401 | The signature is wrong, or your clock is more than 5 minutes off. | Look at the secret and the clock. |
| 404 | There is no such source. | Look at the address. |
| 413 | The body is too large (4 MiB) or has too many events (1000). | Send less at once. |
| 422 | The body is not JSON, or one event is bad. The answer says which one and why. | Correct it. Nothing was taken, unless `accepted` names events. |
| 503 | The server cannot take events now. | Send it again later. |

Sending something twice does no harm.

## Drop files

The operator names a folder. Then each file that lands in it becomes events:

| File | Becomes |
|---|---|
| `.json`, `.yaml`, `.yml` | One event or a list of events, in the shape above. |
| `.jsonl` | One event for each line. |
| `.eml` | One event of the type `email`. The people are the addresses in lower case. Attachments are not read, and an e-mail inside of another one is an attachment. |
| `.txt`, `.md` | One event. The title is the file name, the time is the time of the file. |
| `.mp3`, `.m4a`, `.wav`, `.flac`, `.ogg`, `.oga`, `.opus`, `.webm`, `.mp4`, `.mpeg`, `.mpga` | One event of the type `voice` with the words of the recording. |

A good file goes to `done/`. A bad file goes to `failed/`, with a text file
next to it that says why. Files in both folders are deleted after 30 days
(`keep_days`; 0 keeps them). Write a file under a name that starts with a dot
or ends with `.tmp`, and rename it when it is complete. Files that change are
left alone until they rest for 5 seconds. You can use the same name again at any
time: a new file is never moved away unread.

Recordings need a speech-to-text model on your own machines: the slot
[`transcriber`](models.md#openai-compatible). Without one, a recording goes to
`failed/`. When the model does not answer, the file stays, `health` shows the
error, and the file is tried again after 1 minute, then 2, up to an hour. When the
model fails with one recording for a day but reads others, this one goes to
`failed/` with the last error. While the model reads nothing, all recordings
wait. A file can have 25 MiB, a YAML file 4 MiB. For long meetings, set a larger
`max_file_bytes`: the whole file is in the memory of `yggd` while the model works
on it.

## Use an MCP server that exists

Many services have an MCP server. Then nobody has to write a connector. Every
few minutes Yggdrasil calls one tool of that server, and each item in the
result becomes an event. The operator names the tool and says where the
fields of an event are:

```yaml
connect:
  mcp:
    - source: acme-wiki
      url: https://mcp.example.com/mcp
      token_env: YGG_MCP_ACME_WIKI
      tool: list_pages
      arguments: { space: payments, updated_since: "{since}", cursor: "{cursor}" }
      items: /pages
      next: /next_cursor
      fields:
        id: [/id, /version]
        time: /updated_at
        content: [/summary, /text]
        title: /title
        people: [/author, /editors]
```

This fits a tool with a result like this:

```json
{
  "pages": [
    {
      "id": 17,
      "version": 3,
      "updated_at": "2026-12-05T10:00:00Z",
      "title": "Timeouts of the card service",
      "text": "We agreed to raise the timeout to 30 seconds, because ...",
      "author": "u-17",
      "editors": ["u-4", "u-9"]
    }
  ],
  "next_cursor": "page-2"
}
```

- `items`, `next` and the fields are JSON pointers. Only `id`, `time` and
  `content` are required. One pointer or a list: the parts of an id are joined
  with `@`, the texts with an empty line.
- The same id is read only once. Join the id with a version or with the time,
  so that a changed item is read again.
- `"{since}"` becomes the newest time that was read so far, and `"{cursor}"`
  the text for the next page. Each must be the whole value of an argument. The
  argument is left out while there is no value for it.
- With `"{since}"`, an item that shows up late with an older time is not read.
  For such a service leave it out: then every run reads the whole list again.
  Repeats are dropped, but the service has the work.
- An item with a missing or bad field is skipped, and the others go on.
- When a call fails, it is made again after 30 seconds, then after 1 minute, up
  to an hour. The run goes on at the page that failed. Only after 6 failures with
  the same page does it go back to the first page: a server can forget a page.
  When a page never works, the items after it do not arrive, and the admins hear
  of it after an hour.
- A list ends when there is no text for the next page. Some tools always give one.
  So a list also ends after many empty pages in a row (5 times `max_pages`), and
  `health` shows a warning.
- When you change the address, the tool, its arguments, a pointer or `since`,
  the source starts again from the beginning.

What the MCP server must be able to do:

- It speaks Streamable HTTP. A server that only runs as a local program
  (standard input and output) does not fit.
- It needs a bearer token or no sign-in at all. A sign-in in the browser does
  not fit. Use a token that can only read.
- The tool gives JSON: as structured content or as text.

Nothing in an answer changes what is called. The other server cannot ask for a
model call or for input, and only its text for the next page goes back to it.
All fields are in
[`connect.example.yaml`](../crates/ygg-connect/connect.example.yaml).

## Write a WASM connector

A connector is a WebAssembly component. It runs in a sandbox on the server.
The contract is the WIT package in `crates/ygg-connect/wit/`. Start from one
of the two examples:

- `connectors/example-python`: Python, about 100 lines, poll and webhook.
- `connectors/github-prs`: Rust, reads merged pull requests.

### What you export

`poll-events(cursor)` gives a batch of new items. The server calls it every
`poll_seconds`.

- `cursor` is what you returned last time, or nothing on the first call.
  Put in it where the next call starts, for example the id or the time of the
  last item. It can have 64 KiB.
- Return `more: true` and a new cursor when more items wait. Then the server
  calls again at once. With the same cursor the poll ends with an error.
- The server saves the cursor after it has the whole batch. After a crash you
  get the old cursor again and give the same items again. That is fine,
  because repeats are dropped by their id.
- An item that is too large, or has a wrong field, is left out and counted. The
  other items of the batch go on.
- Return an error when something fails. The server keeps the cursor and tries
  again at the next poll. After each further failure it waits longer, at most
  one hour (`runner.max_backoff`).

`webhook(request)` handles a call of your service to
`POST /connectors/<name>/webhook`. **You must check its signature**: the route
has no sign-in. Return the status and body that the service expects, and the
events that the call carried. A status of 400 or more means that you refused the
call. When no call works for an hour, the admins get a notice: maybe the secret
changed.

The service gets 503 when the server cannot take the call now, for example during
the emergency stop or while the package file is not there yet. It should send the
call again later. A body over 1 MiB gets 413. More than 120 calls in a minute, or
more than 4 at the same time, get 429. When the connector returns an error, the
service gets 502. The operator can change the limits (`connect.runner`).

Every connector exports both. Return an error from the one that you do not
serve, and set `poll` or `webhook` to `false` in the manifest.

Each call is a fresh start. Nothing in memory stays from one call to the next.

### What you can use

| Function | What it does |
|---|---|
| `http-fetch` | Sends an HTTP request to a granted host. Only https. Redirects are not followed: you get the 3xx answer. |
| `get-secret` | Reads a granted secret, for example an API token. |
| `get-config` | Gives the `config` of your allowlist entry, as JSON. |
| `log` | Writes a line to the log of the server. |

There is nothing else: no files, no environment, no sockets. WASI is there for
the clock and random numbers only.

The server cuts the values of your secrets out of log lines and error texts.
Do not put them there anyway.

### Limits

For one call, by default: 120 seconds, 256 MiB of memory, 20 billion
instructions, 1000 events, 200 HTTP requests of 30 seconds each, 16 MiB for
one answer. The operator can change them (`connect.limits`).

A bad event (no text, a wrong time, an id that is too long) is skipped and
counted, and the others go on. An event of a type that the manifest does not
name fails the whole batch.

### The manifest

`manifest.json` says what the connector is and what it asks for:

```json
{
  "name": "acme-wiki",
  "version": "0.1.0",
  "abi": "yggdrasil:connector@0.1.0",
  "description": "Pages of the Acme wiki",
  "publisher": "Acme",
  "license": "Apache-2.0",
  "data_types": ["doc"],
  "languages": ["*"],
  "hosts": ["wiki.example.com"],
  "secrets": ["WIKI_TOKEN"],
  "poll": true,
  "webhook": false
}
```

`hosts`, `secrets` and `data_types` are a request, not a right. The organization
decides what it grants.

- A host without a port means port 443 only.
- An event of a kind that is not in `data_types` fails the whole batch. An event of
  a kind that the organization does not grant is left out, and counted.
- `languages` are the languages that the connector can read. `*` is all of them.
- `description`, `publisher` and `license` are only for people. The publisher that
  counts is the one who signed the package.

### Pack, sign, allow

```sh
yggd connector keygen --out publisher.key          # once; keep it out of Git
yggd connector pack wiki.wasm --manifest manifest.json --out acme-wiki-0.1.0.wasm
yggd connector sign acme-wiki-0.1.0.wasm --key publisher.key > entry.yaml
```

The package is one file: the component with the manifest inside. The
organization puts it into the packages folder of the server and adds
`entry.yaml` to `config/connectors.yaml` of the tree repository, with a pull
request. That pull request is the review of the connector. It pins the exact
file by its sha256, so a new version is a new review.

```sh
yggd connector verify --allowlist connectors.yaml --packages ./packages
```

does the same checks as the server, before the pull request. `yggd connector inspect
<package>` shows what a package asks for, and its sha256.

The entry has the tier `community`. An organization that knows you puts your public
key into its list of `publishers`. Then you can use the tier `verified`
(`sign --tier verified`), and nobody else can take a name that looks like yours. See
[Policy](policy.md#connectors).

The secrets are on the server, by default as environment variables with the
prefix `YGG_SECRET_`: the secret `WIKI_TOKEN` is `YGG_SECRET_WIKI_TOKEN`.

### Is it running?

The tool `health` shows each source with its state, the last error and the
number of events. For an MCP server it also counts the skipped items, and
`last_error` says what was wrong with the first one:

| State | Meaning |
|---|---|
| `ok` | The last run worked. |
| `error` | The last run failed. It is tried again. |
| `refused` | The package did not pass the checks. `last_error` says why. |
| `waiting` | The connector is allowed, but no process has looked at it yet. When it stays so, no process with workers runs. |

The webhook of a connector has its own fields. `last_webhook` is the last call that
worked. `last_webhook_error` is the last error since then, and
`last_webhook_error_in` says where it comes from:

| Value | Meaning |
|---|---|
| `webhook` | The connector failed. |
| `webhook-answer` | It answered 400 or more. |
| `webhook-submit` | The database or the queue did not take the events. |
| `webhook-load` | The package cannot be loaded now. |
| `events` | The call worked, but some of its events have bad fields. |

Anyone can send a bad call. So the first two do not replace an error of the server.

Nobody has to look all day. The admins get a notice when a source has failed for
an hour, when a connector is refused, and when it works again.

### Before you publish

- The same item has the same id in every call, also after an edit that does
  not matter.
- A page of the API that is empty, or an item with a missing field, is not an
  error.
- `more` becomes `false` at the end. The server stops after 20 batches and
  goes on in the next run.
- Account names go into `people`, not only into the text.
- The webhook refuses a wrong signature and an old timestamp.
- Your test runs the packed component in the real sandbox.
  `crates/ygg-connect/tests/guests.rs` shows how.
