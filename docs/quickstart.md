# Quickstart

## 1. Try it on your computer (no setup)

You need [Rust](https://rustup.rs) 1.98 or newer and a C compiler. Nothing else: no
database, no Docker, no model.

```bash
git clone https://github.com/fernsugi/yggdrasil
cd yggdrasil
cargo run --release -p yggd -- dev
```

Yggdrasil now listens on `http://127.0.0.1:7878/mcp`. Its files are in `.ygg/`.

Connect your AI tool. For Claude Code:

```bash
claude mcp add --transport http yggdrasil http://127.0.0.1:7878/mcp
```

Other tools have a config file for MCP servers. The entry usually looks like this:

```json
{ "mcpServers": { "yggdrasil": { "type": "http", "url": "http://127.0.0.1:7878/mcp" } } }
```

Then talk to your AI tool:

> Log a decision for the payments team: we set the payment API timeout to 10
> seconds, because slow calls blocked the queue.

A few seconds later:

> Why is the payment API timeout 10 seconds?

What happened in between: the decision went through the filters, became a pull
request in a local Git repository, was reviewed and merged. You can look at it:

```bash
git --git-dir .ygg/forge/tree.git log --oneline main
```

**This mode is a trial.** Everyone who reaches the address has all permissions, so it
listens on your computer only. The built-in models compare words. They do not
understand text: two cards about the same thing in other words stay two cards.

## 2. The full stack on one machine

You need Docker with Compose. This starts PostgreSQL, NATS, Gitea and Yggdrasil:

```bash
cd deploy
./bootstrap.sh --organization "Acme"
```

The script makes all secrets, the Git repository and the first commit. At the
end it prints the addresses. You can run it again at any time.

Connect with the admin token from `deploy/.env`:

```bash
. ./.env
claude mcp add --transport http yggdrasil http://127.0.0.1:7878/mcp --header "Authorization: Bearer $YGG_ADMIN_TOKEN"
```

Test the whole way from a logged decision to a found card. This writes one card:

```bash
pip install "mcp>=2.4,<3"
export YGG_ADMIN_TOKEN
python smoke_test.py --url http://127.0.0.1:7878/mcp --token-env YGG_ADMIN_TOKEN --timeout 180
```

## 3. Before real use

1. **Models.** Replace the built-in stand-ins: [Models](models.md).
2. **Sign-in and TLS.** Single sign-on for people, TLS in front: [Operations](operations.md).
3. **Policy.** Your levels, filters and limits: [Policy](policy.md).
4. **Sources.** Connect chat, meetings and code: [Connectors](connector-sdk.md).
5. **Read [Security](security.md)**, above all "Your part" and "What is not solved".
