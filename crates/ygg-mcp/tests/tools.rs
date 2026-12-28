//! Every tool, called by the MCP SDK's own client over real HTTP: who can
//! call it, what it takes, what it gives and what it does.

mod common;

use common::{Client, call, connect, gateway, gateway_with, text, token};
use serde_json::{Value, json};
use std::collections::BTreeSet;
use ygg_core::policy::{LevelsFile, default_file};
use ygg_core::text::estimate_tokens;
use ygg_engine::Scope;
use ygg_mcp::{AuthConfig, TokenConfig, YggServer, token_hash};

const MEMBER: [Scope; 2] = [Scope::Read, Scope::Write];

const TIMEOUT: &str = "We decided to set the payment API timeout to 10s because slow calls blocked the queue in the outage.";
const NEWER: &str = "The payment API timeout is now 15s.";
const CANARY: &str =
    "We decided to deploy the API gateway service with canary releases because of the outage.";

/// Everybody of these tests. The token of each one is the id.
fn everybody() -> AuthConfig {
    let member = |id: &str, group: &str| TokenConfig {
        groups: vec![group.to_string()],
        ..token(id, id, &MEMBER)
    };
    AuthConfig {
        tokens: vec![
            member("emp-7", "payments"),
            member("emp-8", "design"),
            member("emp-5", "leads"),
            token("ops", "ops", &[Scope::Read, Scope::Write, Scope::Admin]),
            token("on-call", "on-call", &[Scope::Emergency]),
            token("meetings", "meetings", &[Scope::Ingest]),
        ],
        ..Default::default()
    }
}

/// Call a tool that must work. Gives its answer.
async fn ok(client: &Client, tool: &str, args: Value) -> Value {
    let result = call(client, tool, args).await;
    assert_eq!(result.is_error, Some(false), "{tool}: {}", text(&result));
    result.structured_content.expect("every tool gives JSON")
}

/// Call a tool that must refuse. Gives the error.
async fn refused(client: &Client, tool: &str, args: Value) -> String {
    let result = call(client, tool, args).await;
    assert_eq!(result.is_error, Some(true), "{tool}: {}", text(&result));
    text(&result)
}

/// One pass of a worker.
async fn job(ops: &Client, job: &str) -> Value {
    ok(ops, "run_job", json!({ "job": job })).await
}

/// Let the workers run until nothing waits.
async fn settle(ops: &Client) {
    for _ in 0..3 {
        job(ops, "pipeline").await;
        job(ops, "review").await;
    }
}

/// An event of a meeting, as a connector sends it.
fn meeting(id: &str, content: &str, people: &[&str]) -> Value {
    json!({ "event": {
        "source": "meet", "type": "meeting", "id": id, "time": "2026-12-01T09:00:00Z",
        "team": "payments", "people": people, "content": content,
    } })
}

/// The ids of the cards that answer a question.
async fn found(client: &Client, query: &str) -> Vec<String> {
    let answer = ok(client, "find", json!({ "query": query })).await;
    let results = answer["results"].as_array().unwrap();
    let ids = results
        .iter()
        .map(|c| c["id"].as_str().unwrap().to_string());
    ids.collect()
}

/// The caller says how long an answer can be. What it gets is not longer, with
/// all that stands around the cards.
#[tokio::test]
async fn an_answer_is_not_longer_than_the_caller_wants() {
    let g = gateway(everybody(), None).await;
    let (member, ops) = (connect(&g.url, "emp-7").await, connect(&g.url, "ops").await);
    let decisions = [
        "Invoices of the API carry a running number.",
        "Refunds need two people, also when the API starts them.",
        "The API logs keep ninety days of calls.",
        "New partners get a test key for the API first.",
        "Nobody changes the API on a Friday.",
        "Search in the API stops after one thousand rows.",
    ];
    for what in decisions {
        // Each `<` is six characters in the answer.
        let why = format!("{what} {}", "<".repeat(900));
        let args = json!({ "what": what, "why": why, "team": "payments" });
        ok(&member, "log_decision", args).await;
    }
    settle(&ops).await;
    for (most, cards) in [(300, 1), (600, 1), (1_000, 3), (20_000, 6)] {
        let args = json!({ "query": "API", "limit": 6, "max_tokens": most });
        let answer = call(&member, "find", args).await;
        let (tokens, fields) = (
            estimate_tokens(&text(&answer)),
            answer.structured_content.unwrap(),
        );
        let results = fields["results"].as_array().unwrap().len();
        assert!(tokens <= most, "{tokens} of {most} tokens");
        assert!(results >= cards, "{results} cards in {most} tokens");
        assert_eq!(fields["truncated"], json!(results < 6 || most < 20_000));
    }
}

/// Log a decision and let it merge. Gives the card.
async fn logged(client: &Client, ops: &Client, what: &str) -> String {
    ok(
        client,
        "log_decision",
        json!({ "what": what, "team": "payments" }),
    )
    .await;
    settle(ops).await;
    let ids = found(client, what).await;
    ids.first()
        .cloned()
        .unwrap_or_else(|| panic!("no card for {what:?}"))
}

/// Every tool with the permissions that are enough, and valid arguments.
fn table() -> Vec<(&'static str, Vec<Scope>, Value)> {
    use Scope::*;
    let card = json!({ "card": "dc-2026-01-01-0000000000" });
    let about = json!({ "card": "dc-2026-01-01-0000000000", "reason": "a test" });
    vec![
        (
            "find",
            vec![Read],
            json!({ "query": "payments", "limit": 3, "max_tokens": 500 }),
        ),
        (
            "search",
            vec![Read],
            json!({ "query": "payments", "include_superseded": true }),
        ),
        (
            "get_card",
            vec![Read],
            json!({ "id": "dc-2026-01-01-0000000000" }),
        ),
        ("browse", vec![Read], json!({ "node": "engineering" })),
        ("get_source", vec![Read], json!({ "key": "meet:m-1" })),
        ("get_change", vec![Read], json!({ "change": "77" })),
        ("review_queue", vec![Read], json!({})),
        ("whoami", vec![Read], json!({})),
        (
            "log_decision",
            vec![Write],
            json!({ "what": TIMEOUT, "id": "log-1" }),
        ),
        (
            "propose_update",
            vec![Write],
            json!({ "card": "dc-2026-01-01-0000000000", "what": NEWER }),
        ),
        ("confirm", vec![Write], card.clone()),
        ("flag", vec![Write], about.clone()),
        (
            "comment",
            vec![Write],
            json!({ "change": "77", "text": "a test" }),
        ),
        (
            "off_the_record",
            vec![Write],
            json!({ "source": "meet", "id": "m-1" }),
        ),
        ("request_deletion", vec![Write], about.clone()),
        (
            "resolve_hold",
            vec![Write],
            json!({ "hold": "h-1", "action": "discard", "reason": "a test" }),
        ),
        (
            "approve_change",
            vec![Write],
            json!({ "change": "77", "approve": true, "reason": "a test" }),
        ),
        ("release_quarantine", vec![Write], about.clone()),
        (
            "submit_event",
            vec![Ingest],
            meeting("m-1", CANARY, &["emp-8"]),
        ),
        ("clear_flag", vec![Write], card),
        ("get_policy", vec![Admin], json!({ "name": "settings" })),
        (
            "propose_policy",
            vec![Admin],
            json!({ "name": "settings", "yaml": "limits: { cards_per_day: 400 }\n", "reason": "a test" }),
        ),
        (
            "propose_nodes",
            vec![Admin],
            json!({ "put": [{ "id": "platform", "parent": "engineering", "title": "Platform" }], "reason": "a test" }),
        ),
        ("quarantine", vec![Admin, Emergency], about),
        (
            "emergency_stop",
            vec![Emergency],
            json!({ "scope": "all", "on": false, "reason": "a test" }),
        ),
        (
            "audit_log",
            vec![Admin],
            json!({ "actor": "ops", "action": "admin.", "target": "77", "since": "2026-01-01T00:00:00Z", "limit": 5 }),
        ),
        ("health", vec![Admin], json!({})),
        ("cost", vec![Admin], json!({ "days": 7 })),
        (
            "map_identity",
            vec![Admin],
            json!({ "source": "meet", "external": "u-17", "person": "emp-8" }),
        ),
        ("run_job", vec![Admin], json!({ "job": "sync" })),
    ]
}

#[tokio::test]
async fn every_tool_asks_for_its_permission() {
    let table = table();
    let names: Vec<&str> = table.iter().map(|(name, ..)| *name).collect();
    assert_eq!(
        names,
        YggServer::tool_names(),
        "a new tool needs a row here"
    );

    let scopes = [
        Scope::Read,
        Scope::Write,
        Scope::Ingest,
        Scope::Admin,
        Scope::Emergency,
    ];
    let one = |s: &Scope| token(&format!("{s:?}"), &format!("only-{s:?}"), &[*s]);
    let auth = AuthConfig {
        tokens: scopes.iter().map(one).collect(),
        ..Default::default()
    };
    let g = gateway(auth, None).await;
    for scope in scopes {
        let client = connect(&g.url, &format!("{scope:?}")).await;
        let listed = client.list_all_tools().await.unwrap();
        let listed: BTreeSet<String> = listed.into_iter().map(|t| t.name.to_string()).collect();
        for (tool, enough, args) in &table {
            let answer = text(&call(&client, tool, args.clone()).await);
            let may = enough.contains(&scope);
            assert_eq!(
                !answer.starts_with("denied:"),
                may,
                "{tool} with only {scope:?}: {answer}"
            );
            assert!(
                !answer.starts_with("invalid: arguments"),
                "{tool}: {answer}"
            );
            assert_eq!(listed.contains(*tool), may, "{tool} for {scope:?}");
        }
        client.cancel().await.unwrap();
    }
}

#[tokio::test]
async fn a_card_through_the_tools_of_a_member() {
    let g = gateway(everybody(), None).await;
    let (member, ops) = (connect(&g.url, "emp-7").await, connect(&g.url, "ops").await);

    // An address never gets into a card. The one who logs can say who it is.
    let args = json!({ "what": TIMEOUT, "people": ["sam@example.com"] });
    let error = refused(&member, "log_decision", args).await;
    assert!(
        error.starts_with("invalid: people must be person ids"),
        "{error}"
    );
    assert!(!error.contains("sam"), "{error}");

    // A card has no room for this. Nobody would see that the end is missing.
    let args = json!({ "what": TIMEOUT, "why": "slow ".repeat(601) });
    let error = refused(&member, "log_decision", args).await;
    assert!(
        error.starts_with("invalid: `why` is too long for a card") && error.contains("3000"),
        "{error}"
    );

    let args = json!({
        "what": "The payment API timeout is now 10s.",
        "why": "Slow calls blocked the queue in the outage.",
        "title": "Payment API timeout", "team": "payments", "people": ["emp-8"],
        "links": [{ "github": "payments/pull/4821" }], "decided": "2026-12-01", "id": "log-1",
    });
    let answer = ok(&member, "log_decision", args).await;
    assert_eq!(
        (&answer["key"], &answer["state"]),
        (&json!("harness:log-fff017607b7a-log-1"), &json!("queued"))
    );

    // The pull request: its record, and a comment on it.
    let pass = job(&ops, "pipeline").await;
    let change = pass["prs"][0].as_str().unwrap().to_string();
    let record = ok(&member, "get_change", json!({ "change": change })).await;
    assert_eq!(
        (&record["state"], &record["level"]),
        (&json!("open"), &json!("L0")),
        "{record}"
    );
    assert_eq!(record["sources"], json!(["harness:log-fff017607b7a-log-1"]));
    assert_eq!(record["cards"][0]["title"], "Payment API timeout");
    let args = json!({ "change": change, "text": "The bank agreed too." });
    assert_eq!(ok(&member, "comment", args).await["state"], "added");
    let comments = g.forge.comments(&change);
    let comment = "`emp-7` wrote:\n\n> The bank agreed too.";
    assert!(comments.iter().any(|c| c == comment), "{comments:?}");
    let pass = job(&ops, "review").await;
    assert_eq!(pass["merged"], json!([change]));
    let record = ok(&member, "get_change", json!({ "change": change })).await;
    assert_eq!(record["state"], "merged");
    assert_eq!(record["cards"], json!([]), "it is no draft now");
    assert_eq!(record["reviews"][0]["approve"], true, "{record}");
    assert!(record["merged_commit"].is_string());

    // `find` and `search` give the card, `get_source` what it was made from.
    let card = found(&member, "why is the payment timeout 10s?")
        .await
        .remove(0);
    let args = json!({ "query": "payment API timeout" });
    let answer = ok(&member, "search", args).await;
    assert_eq!(answer["results"][0]["id"], json!(card));
    let full = ok(&member, "get_card", json!({ "id": card })).await;
    assert_eq!(full["why"], "Slow calls blocked the queue in the outage.");
    assert_eq!(full["people"], json!(["emp-7", "emp-8"]));
    assert_eq!(full["decided"], "2026-12-01");
    let source = ok(
        &member,
        "get_source",
        json!({ "key": "harness:log-fff017607b7a-log-1" }),
    )
    .await;
    assert!(
        source["content"]
            .as_str()
            .unwrap()
            .contains("blocked the queue"),
        "{source}"
    );
    assert_eq!(source.get("next_offset"), None, "{source}");
    let args = json!({ "key": "harness:log-fff017607b7a-log-1", "offset": 4, "limit": 11 });
    let part = ok(&member, "get_source", args).await;
    assert_eq!(part["content"], "payment API", "{part}");
    assert_eq!(part["next_offset"], 15);
    assert_eq!(part["chars"], source["chars"]);
    let leaf = full["path"].as_array().unwrap().len();
    assert_eq!(leaf, 1, "{full}");
    let listed = ok(&member, "browse", json!({ "node": "engineering" })).await;
    assert_eq!(listed["cards"][0]["id"], json!(card), "{listed}");

    // Another person confirms it.
    let lead = connect(&g.url, "emp-5").await;
    assert_eq!(
        ok(&lead, "confirm", json!({ "card": card })).await["state"],
        "queued"
    );
    settle(&ops).await;
    let full = ok(&member, "get_card", json!({ "id": card })).await;
    assert_eq!(full["people"], json!(["emp-5", "emp-7", "emp-8"]), "{full}");

    // A newer decision takes its place, and the old card stays in the history.
    let args = json!({ "card": card, "what": NEWER, "why": "10s broke large refunds." });
    ok(&member, "propose_update", args).await;
    settle(&ops).await;
    let old = ok(&member, "get_card", json!({ "id": card })).await;
    assert_eq!(old["status"], "superseded", "{old}");
    let now = found(&member, "payment API timeout").await;
    assert_eq!(now.len(), 1);
    let new = ok(&member, "get_card", json!({ "id": now[0] })).await;
    assert_eq!(
        (&new["what"], &new["status"]),
        (&json!(NEWER), &json!("active"))
    );
    let args = json!({ "query": "payment API timeout", "include_superseded": true });
    let both = ok(&member, "find", args).await;
    assert_eq!(both["results"].as_array().unwrap().len(), 2, "{both}");
    let args = json!({ "card": "dc-2026-01-01-0000000000", "what": NEWER });
    let error = refused(&member, "propose_update", args).await;
    assert!(error.starts_with("not_found:"), "{error}");
    let args = json!({ "card": now[0], "what": "slow ".repeat(1201) });
    let error = refused(&member, "propose_update", args).await;
    assert!(error.starts_with("invalid: `what` is too long"), "{error}");

    // A problem report waits until the owner or an admin clears it.
    let args = json!({ "card": now[0], "reason": "The test system still says 10s." });
    assert_eq!(ok(&lead, "flag", args).await["state"], "flagged");
    for who in [&member, &ops] {
        let queue = ok(who, "review_queue", json!({})).await;
        assert_eq!(queue["flagged"][0][0], json!(now[0]), "{queue}");
        assert_eq!(queue["flagged"][0][1]["by"], "emp-5");
    }
    let queue = ok(&lead, "review_queue", json!({})).await;
    assert_eq!(queue["flagged"], json!([]), "not their card");
    let args = json!({ "card": now[0] });
    let error = refused(&lead, "clear_flag", args.clone()).await;
    assert!(error.starts_with("denied:"), "{error}");
    ok(&member, "clear_flag", args).await;
    let queue = ok(&ops, "review_queue", json!({})).await;
    assert_eq!(queue["flagged"], json!([]));
}

/// Two people count their entries from 1. The entry of one person must not
/// take the place of the other one, or of a confirmation.
#[tokio::test]
async fn the_id_of_an_entry_belongs_to_its_person() {
    let g = gateway(everybody(), None).await;
    let (first, second, ops) = (
        connect(&g.url, "emp-7").await,
        connect(&g.url, "emp-8").await,
        connect(&g.url, "ops").await,
    );
    let log = |what: &str, id: &str| json!({ "what": what, "team": "payments", "id": id });
    let one = ok(&first, "log_decision", log(TIMEOUT, "1")).await["key"].clone();
    let two = ok(&second, "log_decision", log(CANARY, "1")).await["key"].clone();
    assert!(one != two && !two.as_str().unwrap().contains("emp-8"));
    settle(&ops).await;
    let cards = found(&first, "payment timeout").await;
    assert_eq!(cards.len(), 1);
    assert_eq!(found(&first, "canary releases").await.len(), 1);

    // The same person sends the same entry once more.
    let again = ok(&first, "log_decision", log(TIMEOUT, "1")).await;
    assert_eq!(again["key"], one);
    settle(&ops).await;
    assert_eq!(found(&first, "payment timeout").await, cards);

    // Everybody can work out the id of a confirmation.
    let id = format!("confirm-{}-{}", cards[0], &token_hash("emp-8")[..12]);
    ok(
        &first,
        "log_decision",
        log("We decided to rename the wiki.", &id),
    )
    .await;
    settle(&ops).await;
    ok(&second, "confirm", json!({ "card": cards[0] })).await;
    settle(&ops).await;
    let full = ok(&first, "get_card", json!({ "id": cards[0] })).await;
    assert_eq!(full["people"], json!(["emp-7", "emp-8"]), "{full}");

    // No id, and one that is very long.
    let long = "x".repeat(5000);
    let mut keys = BTreeSet::new();
    for (what, id) in [(NEWER, ""), (CANARY, ""), (NEWER, &long), (CANARY, "x")] {
        let key = ok(&first, "log_decision", log(what, id)).await["key"].clone();
        let key = key.as_str().unwrap().to_string();
        assert!(key.len() < 300, "{key}");
        keys.insert(key);
    }
    assert_eq!(keys.len(), 4);
}

#[tokio::test]
async fn a_person_reads_a_draft_and_stops_it() {
    let g = gateway(everybody(), None).await;
    let (author, other) = (
        connect(&g.url, "emp-7").await,
        connect(&g.url, "emp-8").await,
    );
    let (lead, ops) = (connect(&g.url, "emp-5").await, connect(&g.url, "ops").await);
    let args = json!({ "what": TIMEOUT, "team": "payments", "people": ["emp-8"], "id": "log-1" });
    ok(&author, "log_decision", args).await;
    let pass = job(&ops, "pipeline").await;
    let change = json!({ "change": pass["prs"][0] });

    let queue = ok(&other, "review_queue", json!({})).await;
    assert_eq!(queue["drafts"][0]["change"], pass["prs"][0], "{queue}");
    let card = queue["drafts"][0]["cards"][0]["id"].clone();
    let record = ok(&other, "get_change", change.clone()).await;
    assert_eq!(record["cards"][0]["id"], card, "{record}");
    assert!(record["cards"][0]["what"].as_str().unwrap().contains("10s"));
    let record = ok(&lead, "get_change", change).await;
    assert_eq!(record["cards"], json!([]), "the card does not name them");
    let args = json!({ "card": card, "reason": "It was 12s." });
    let error = refused(&lead, "flag", args.clone()).await;
    assert!(error.starts_with("not_found:"), "{error}");

    let answer = ok(&other, "flag", args).await;
    let state = answer["state"].as_str().unwrap();
    assert!(state.contains("leaves its pull request"), "{state}");
    settle(&ops).await;
    assert_eq!(found(&lead, "payment API timeout").await, [""; 0]);

    // The owner reads all of it and decides.
    let queue = ok(&author, "review_queue", json!({})).await;
    assert_eq!(queue["holds"][0]["reason"], "disputed", "{queue}");
    let hold = json!({ "hold": queue["holds"][0]["id"] });
    let held = ok(&author, "review_queue", hold.clone()).await;
    assert_eq!(held["cards"][0]["id"], card, "{held}");
    assert!(held["detail"].as_str().unwrap().contains("It was 12s."));
    let error = refused(&lead, "review_queue", hold).await;
    assert!(error.starts_with("denied:"), "{error}");
    let args = json!({ "hold": held["id"], "action": "discard", "reason": "It was 12s." });
    ok(&author, "resolve_hold", args).await;
    let queue = ok(&ops, "review_queue", json!({})).await;
    assert_eq!(queue["holds"], json!([]));
}

#[tokio::test]
async fn a_held_event_waits_for_its_team() {
    let g = gateway(everybody(), None).await;
    let (owner, other) = (
        connect(&g.url, "emp-7").await,
        connect(&g.url, "emp-8").await,
    );
    let (ops, service) = (
        connect(&g.url, "ops").await,
        connect(&g.url, "meetings").await,
    );

    // `u-17` is an account that an admin mapped.
    let args = json!({ "source": "meet", "external": "u-17", "person": "emp-8" });
    assert_eq!(ok(&ops, "map_identity", args).await["state"], "mapped");
    for bad in [
        json!({ "source": "Meet App", "external": "u-18", "person": "emp-8" }),
        json!({ "source": "meet", "external": "u-18", "person": "sam@example.com" }),
    ] {
        let error = refused(&ops, "map_identity", bad).await;
        assert!(error.starts_with("invalid:"), "{error}");
    }
    let people = ["emp-7", "u-17", "sam@example.com"];
    let merger = "We agreed the merger with Northwind closes in March.";
    let answer = ok(&service, "submit_event", meeting("m-1", merger, &people)).await;
    assert_eq!(answer["key"], "meet:m-1");
    let bid = "We decided the takeover bid goes out on Friday.";
    ok(&service, "submit_event", meeting("m-2", bid, &people)).await;
    let mut empty = meeting("m-3", " ", &people);
    let error = refused(&service, "submit_event", empty.clone()).await;
    assert_eq!(error, "invalid: content is empty");
    empty["event"]["time"] = json!("yesterday");
    let error = refused(&service, "submit_event", empty).await;
    assert!(error.starts_with("invalid: arguments"), "{error}");
    assert_eq!(job(&ops, "pipeline").await["held"], 2);

    // Only the team of the event and the admins see it and decide.
    let queue = ok(&other, "review_queue", json!({})).await;
    assert_eq!(queue["holds"], json!([]));
    let queue = ok(&owner, "review_queue", json!({})).await;
    let holds = queue["holds"].as_array().unwrap();
    assert_eq!(holds.len(), 2, "{queue}");
    assert_eq!(holds[0]["reason"], "confidential");
    let hold = |event: &str| {
        let of = |h: &&Value| h["event"]["id"] == event;
        holds.iter().find(of).unwrap()["id"].clone()
    };
    let args = |id: &Value, action: &str| json!({ "hold": id, "action": action, "reason": "It was announced on Monday." });
    let (first, second) = (hold("m-1"), hold("m-2"));
    let error = refused(&other, "resolve_hold", args(&first, "release")).await;
    assert!(error.starts_with("denied:"), "{error}");
    let error = refused(&owner, "resolve_hold", args(&first, "keep")).await;
    assert!(
        error.starts_with("invalid: action must be release or discard"),
        "{error}"
    );
    ok(&owner, "resolve_hold", args(&first, "release")).await;
    ok(&owner, "resolve_hold", args(&second, "discard")).await;
    let error = refused(&owner, "resolve_hold", args(&second, "release")).await;
    assert!(error.starts_with("not_found:"), "{error}");
    settle(&ops).await;
    let cards = found(&other, "merger Northwind").await;
    assert_eq!(cards.len(), 1);
    assert_eq!(ok(&ops, "health", json!({})).await["cards"], 1);

    // The card names the person of the account. The address is not on it.
    let card = ok(&other, "get_card", json!({ "id": cards[0] })).await;
    let people = card["people"].as_array().unwrap();
    assert_eq!(people[..2], [json!("emp-7"), json!("emp-8")], "{card}");
    assert!(people[2].as_str().unwrap().starts_with("ext-"), "{card}");
    assert!(!card.to_string().contains("sam@"), "{card}");
}

#[tokio::test]
async fn text_goes_when_a_person_asks() {
    let g = gateway(everybody(), None).await;
    let (member, other) = (
        connect(&g.url, "emp-7").await,
        connect(&g.url, "emp-8").await,
    );
    let (ops, service) = (
        connect(&g.url, "ops").await,
        connect(&g.url, "meetings").await,
    );

    // Off the record: only who took part can say it.
    ok(&service, "submit_event", meeting("m-1", CANARY, &["emp-8"])).await;
    settle(&ops).await;
    assert_eq!(found(&member, "canary releases").await.len(), 1);
    let args = json!({ "source": "meet", "id": "m-1" });
    let error = refused(&member, "off_the_record", args.clone()).await;
    assert!(error.starts_with("denied:"), "{error}");
    let answer = ok(&other, "off_the_record", args).await;
    assert!(answer["result"].is_string(), "{answer}");
    settle(&ops).await;
    assert_eq!(
        found(&member, "canary releases").await,
        Vec::<String>::new()
    );
    let error = refused(&ops, "get_source", json!({ "key": "meet:m-1" })).await;
    assert!(error.starts_with("not_found:"), "{error}");

    // The deletion of one card.
    let card = logged(&member, &ops, TIMEOUT).await;
    let args = json!({ "card": card, "reason": "a privacy request" });
    let error = refused(&other, "request_deletion", args.clone()).await;
    assert!(error.starts_with("denied:"), "{error}");
    let answer = ok(&member, "request_deletion", args).await;
    let change = answer["change"].as_str().unwrap().to_string();
    settle(&ops).await;
    let record = ok(&member, "get_change", json!({ "change": change })).await;
    assert_eq!(record["state"], "merged", "{record}");
    let error = refused(&ops, "get_card", json!({ "id": card })).await;
    assert!(error.starts_with("not_found:"), "{error}");
    let args = json!({ "action": "admin.request_deletion", "target": card });
    let log = ok(&ops, "audit_log", args).await;
    assert_eq!(log["entries"][0]["actor"], "emp-7", "{log}");
}

#[tokio::test]
async fn policy_and_tree_change_through_pull_requests() {
    let g = gateway(everybody(), None).await;
    let (member, ops) = (connect(&g.url, "emp-7").await, connect(&g.url, "ops").await);

    // Text that is no policy does not even get a pull request.
    for yaml in [
        "limits: [",
        "limits: { reads_per_minute: many }",
        "no_such_part: 1",
    ] {
        let args = json!({ "name": "settings", "yaml": yaml, "reason": "a test" });
        let error = refused(&ops, "propose_policy", args).await;
        assert!(error.starts_with("invalid:"), "{yaml}: {error}");
    }
    // The new text starts from the old one.
    let file = json!({ "name": "settings" });
    let old = ok(&ops, "get_policy", file.clone()).await;
    let old = old["yaml"].as_str().unwrap();
    let yaml = old.replace("reads_per_minute: 120", "reads_per_minute: 3");
    assert_ne!(yaml, old);
    let args = json!({ "name": "settings", "yaml": yaml, "reason": "Fewer reads." });
    let change = ok(&ops, "propose_policy", args).await["change"].clone();
    let args = json!({
        "put": [{ "id": "platform", "parent": "engineering", "title": "Platform", "summary": "Servers and networks." }],
        "reason": "The platform team starts.",
    });
    ok(&ops, "propose_nodes", args).await;
    let error = refused(&ops, "propose_nodes", json!({ "reason": "a test" })).await;
    assert_eq!(error, "invalid: nothing to change");
    settle(&ops).await;
    let record = ok(&ops, "get_change", json!({ "change": change })).await;
    let facts = ["kind", "level", "state"].map(|f| record[f].as_str().unwrap());
    assert_eq!(facts, ["admin", "L3", "merged"], "{record}");
    let new = ok(&ops, "get_policy", file).await;
    assert_eq!(new["yaml"], json!(yaml));
    assert_eq!(new["built_in"], false);
    let below = ok(&member, "browse", json!({ "node": "engineering" })).await;
    assert_eq!(below["path"], json!(["Engineering"]));
    assert_eq!(below["nodes"][0]["id"], "platform", "{below}");

    // What `browse` gives is what `propose_nodes` takes.
    let mut node = ok(&member, "browse", json!({ "node": "platform" })).await["node"].clone();
    assert_eq!(node["summary"], "Servers and networks.");
    node["title"] = json!("Platform and tools");
    let args = json!({ "put": [node], "reason": "The team has a new name." });
    ok(&ops, "propose_nodes", args).await;
    settle(&ops).await;
    let now = ok(&ops, "browse", json!({ "node": "platform" })).await;
    assert_eq!(now["node"], node);

    // The new policy counts: three reads in one minute, and this is the fourth.
    for _ in 0..1 {
        ok(&member, "browse", json!({})).await;
    }
    let error = refused(&member, "browse", json!({})).await;
    assert!(error.starts_with("rate_limited:"), "{error}");
}

#[tokio::test]
async fn a_person_approves_where_the_level_says_so() {
    let mut levels: LevelsFile = ygg_core::yaml::from_str(default_file("levels").unwrap()).unwrap();
    let both = ["ai:main", "human:leads"].map(|who| who.parse().unwrap());
    levels.levels.get_mut("L0").unwrap().approve = both.into();
    let levels = serde_json::to_string(&levels).unwrap();
    let g = gateway_with(everybody(), None, &[("levels", levels)]).await;
    let (member, lead) = (
        connect(&g.url, "emp-7").await,
        connect(&g.url, "emp-5").await,
    );
    let ops = connect(&g.url, "ops").await;

    let mut changes = Vec::new();
    for what in [TIMEOUT, CANARY] {
        ok(
            &member,
            "log_decision",
            json!({ "what": what, "team": "payments" }),
        )
        .await;
        let pass = job(&ops, "pipeline").await;
        changes.push(pass["prs"][0].as_str().unwrap().to_string());
        job(&ops, "review").await;
    }
    assert_ne!(changes[0], changes[1]);
    assert_eq!(
        ok(&ops, "health", json!({})).await["cards"],
        0,
        "nobody approved yet"
    );
    let queue = ok(&lead, "review_queue", json!({})).await;
    let waiting = queue["waiting"].as_array().unwrap();
    let ids: Vec<&str> = waiting.iter().map(|w| w["id"].as_str().unwrap()).collect();
    assert_eq!(ids, changes, "{queue}");
    assert_eq!(waiting[0]["missing"], json!(["human:leads"]));
    let queue = ok(&member, "review_queue", json!({})).await;
    assert_eq!(queue["waiting"], json!([]), "not their decision");

    let vote = |change: &str, approve: bool| json!({ "change": change, "approve": approve, "reason": "I was there." });
    let error = refused(&member, "approve_change", vote(&changes[0], true)).await;
    assert!(error.starts_with("denied:"), "{error}");
    // The vote names the commit that the person read.
    let record = ok(&lead, "get_change", json!({ "change": changes[0] })).await;
    let head = &record["head"];
    assert_eq!(&waiting[0]["head"], head);
    let mut args = vote(&changes[0], true);
    args["head"] = json!("0000000");
    let error = refused(&lead, "approve_change", args.clone()).await;
    assert!(error.starts_with("conflict:"), "{error}");
    args["head"] = head.clone();
    let answer = ok(&lead, "approve_change", args).await;
    assert_eq!(answer["state"], "recorded");
    assert_eq!(&answer["head"], head);
    let answer = ok(&lead, "approve_change", vote(&changes[1], false)).await;
    assert_eq!(answer["head"], waiting[1]["head"]);
    job(&ops, "review").await;
    let state = async |change: &str| {
        let record = ok(&member, "get_change", json!({ "change": change })).await;
        record["state"].as_str().unwrap().to_string()
    };
    assert_eq!(state(&changes[0]).await, "merged");
    // No model overrules a person, however often they look at it.
    settle(&ops).await;
    assert_ne!(state(&changes[1]).await, "merged");
    assert_eq!(ok(&ops, "health", json!({})).await["cards"], 1);
    assert_eq!(found(&member, "payment API timeout").await.len(), 1);
    assert_eq!(
        found(&member, "canary releases").await,
        Vec::<String>::new()
    );
    let error = refused(&lead, "approve_change", vote(&changes[0], false)).await;
    assert!(error.starts_with("conflict:"), "{error}");
}

#[tokio::test]
async fn a_card_in_quarantine_is_hidden_until_its_owner_releases_it() {
    let g = gateway(everybody(), None).await;
    let (owner, other) = (
        connect(&g.url, "emp-7").await,
        connect(&g.url, "emp-8").await,
    );
    let (ops, on_call) = (
        connect(&g.url, "ops").await,
        connect(&g.url, "on-call").await,
    );
    let card = logged(&owner, &ops, TIMEOUT).await;

    // Who can only stop things can also hide a card. It acts at once.
    let args = json!({ "card": card, "reason": "It looks wrong." });
    let answer = ok(&on_call, "quarantine", args).await;
    assert_eq!(answer["state"], "hidden now");
    assert!(answer["change"].is_string(), "{answer}");
    assert_eq!(
        found(&other, "payment API timeout").await,
        Vec::<String>::new()
    );
    let error = refused(&other, "get_card", json!({ "id": card })).await;
    assert!(error.starts_with("not_found:"), "{error}");
    settle(&ops).await;
    let queue = ok(&ops, "review_queue", json!({})).await;
    assert_eq!(queue["quarantined"], json!([card]), "{queue}");

    let args = json!({ "card": card, "reason": "Checked with the meeting notes." });
    let error = refused(&other, "release_quarantine", args.clone()).await;
    assert!(error.starts_with("denied:"), "{error}");
    let answer = ok(&owner, "release_quarantine", args).await;
    assert!(answer["change"].is_string(), "{answer}");
    settle(&ops).await;
    let full = ok(&other, "get_card", json!({ "id": card })).await;
    assert_eq!(full["status"], "active");
    let queue = ok(&ops, "review_queue", json!({})).await;
    assert_eq!(queue["quarantined"], json!([]));
}
