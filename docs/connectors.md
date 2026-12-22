# Yggdrasil — Connectors and Community

Status: DRAFT (design phase). Part of the [design log](design-log.md).
How to write one: [connector-sdk.md](connector-sdk.md).

## 1. Goal — AGREED
Organizations and industries use different services. Yggdrasil works with all of them through **plug-in connectors**. Every connector is a swappable slot.

## 2. One event format — AGREED
Every connector converts its data to the same shape. The pipeline after the connector never needs to know the source.
```yaml
source: google-meet     # slack, github, jira, zoom, teams, ...
type: meeting           # meeting / chat / code / doc / ticket / voice / email
id: <id in source>
time: 2026-12-05T10:00
people: [emp-123, emp-456]   # mapped employee IDs
lang: ja
content: <text or pointer>
links: [...]
```
Flow: `service → connector → MCP → pub-sub → local`

## 3. Three ways to connect — AGREED
- **Native connector (SDK):** pull (poll an API) or push (webhook).
- **Reuse existing MCP servers** of services as connectors (big coverage from day 1).
- **Generic:** webhook, email or file drop, for in-house or legacy systems.

## 4. Identity mapping — AGREED
One person has different IDs in each service. Map them to **one employee ID** through SSO / SCIM. Needed for "who" on cards and for permissions.

## 5. Example: Google Meet / Gemini notes — AGREED
- The Google Meet REST API can fetch smart notes. Admins can set meetings to start notes and transcripts automatically.
- Needs a paid Gemini add-on (check current Google Workspace plans).
- Supports only some spoken languages and one language per meeting → fallback: self-hosted Whisper.
- Notes are summaries → also fetch the transcript, so the words are preserved.
- The Meet Android app can take notes for in-person meetings → helps with hallway talk.

## 6. Safety — AGREED
- Connectors are third-party code: they run as **WASM components in Wasmtime** (sandbox), with the smallest permissions. Authors can write them in any language that compiles to WASM.
- Keys and tokens in a vault, never in Git.
- The confidential filter (self-hosted) runs right after the connector. Data never reaches an external API before it.

## 7. Community and registry — AGREED
Lesson from recent open AI-agent skill registries: open registries attract malicious packages (look-alike names, malicious updates, packages that bypass automated scanners). Yggdrasil connectors touch a whole organization's memory, so the risk is bigger.

Rules:
- **3 tiers:** official (core team) / verified (known publisher, reviewed) / community (use at own risk).
- **Signed packages** + verified publishers + an official namespace (stops look-alike names).
- **Sandbox always.** A connector can reach only its own service and the Yggdrasil MCP.
- **Organization allowlist:** each organization runs its own mirror of the registry and installs only approved connectors.
- **Pinned versions:** an update is a new review, not an automatic install.
- **Scanners + an independent AI reviewer** (optionally a human). Automated scanners alone are not enough.
- The connector manifest declares its data types, permissions and languages. Install checks them against the organization's policy and logs them.

## 8. Open source project — PROPOSED
- The community can contribute connectors, filters, decision-model adapters, language support and docs.
- Core maintainers own the core (pipeline, MCP, security). Changes to the core need a core review.
