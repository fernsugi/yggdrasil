//! Somebody changes the text of a card in the database, past all pull
//! requests. Git has the hash of each text, so the engine sees it when it reads
//! the text. Nobody gets such a text, the admins are told one time, and all
//! other work goes on.

mod common;

use common::*;
use serde_json::{Value, json};
use sqlx::{AssertSqlSafe, Connection, PgConnection};
use std::sync::Arc;
use ygg_core::Error;
use ygg_core::card::{CardRecord, CardStatus, Pointer};
use ygg_core::ids::{ContentHash, NodeId};
use ygg_core::ports::{AuditQuery, Embedder, SourceOutcome, Store};
use ygg_core::repo::Op;
use ygg_engine::FindOptions;
use ygg_models::HashEmbedder;
use ygg_store::{PgConfig, PgStore, testkit};

/// A database that somebody can write to without the engine.
enum Database {
    /// The file of the memory store.
    File,
    Postgres(Arc<PgStore>, PgConnection),
}

impl Database {
    /// Put this text in the place of the right one. Without a text, delete it.
    async fn write(&mut self, w: &mut World, hash: &ContentHash, text: Option<Value>) {
        match self {
            Self::File => {
                w.edit_store(|all| {
                    let versions = all["versions"].as_object_mut().unwrap();
                    match text {
                        Some(text) => versions[hash.as_str()]["content"] = text,
                        None => assert!(versions.remove(hash.as_str()).is_some()),
                    }
                })
                .await;
            }
            Self::Postgres(_, sql) => {
                let query = match text {
                    Some(text) => {
                        sqlx::query("update ygg_card_versions set content = $2 where hash = $1")
                            .bind(hash.as_str())
                            .bind(sqlx::types::Json(text))
                    }
                    None => sqlx::query("delete from ygg_card_versions where hash = $1")
                        .bind(hash.as_str()),
                };
                assert_eq!(query.execute(sql).await.unwrap().rows_affected(), 1);
            }
        }
    }

    /// Put another number into the text of a card.
    async fn change(&mut self, w: &mut World, card: &Pointer) {
        let version = w.engine.store.get_version(&card.hash).await.unwrap();
        let mut content = version.unwrap().content;
        content.what = content.what.replace("10s", "99s");
        self.write(w, &card.hash, Some(json!(content))).await;
    }

    fn store(&self, w: &World) -> Arc<dyn Store> {
        match self {
            Self::File => w.store.clone(),
            Self::Postgres(store, _) => store.clone(),
        }
    }
}

/// Send one text and merge its card.
async fn merged(w: &World, id: &str, text: &str) -> CardRecord {
    let key = w.say("slack", id, "payments", text).await;
    w.settle().await;
    let store = &w.engine.store;
    let outcome = store.get_source(&key).await.unwrap().unwrap().outcome;
    let SourceOutcome::Carded { cards, .. } = outcome else {
        panic!("{key}: {outcome:?}");
    };
    store.get_card(&cards[0]).await.unwrap().unwrap()
}

/// What a reader gets for a question, for a search and for a look at the node.
async fn answers(w: &World, node: &NodeId) -> String {
    let question = "payment API timeout, canary releases of the gateway";
    let (who, options) = (reader(), FindOptions::default());
    let found = w.engine.find(&who, question, &options).await.unwrap();
    let hits = w.engine.search(&who, question, &options).await.unwrap();
    let list = w.engine.browse(&who, Some(node)).await.unwrap();
    json!([found, hits, list]).to_string()
}

/// The cards that `health` warns about.
async fn unreadable(w: &World) -> String {
    let health = w.engine.health(&World::admin()).await.unwrap();
    let about = |w: &String| w.contains("does not fit its hash");
    health.warnings.into_iter().filter(about).collect()
}

/// How often the audit log and the admins were told.
async fn told(w: &World) -> [usize; 2] {
    let query = AuditQuery {
        action: Some("error.changed_content".into()),
        ..Default::default()
    };
    let entries = w.engine.store.audit_query(&query).await.unwrap();
    [entries.len(), w.notices.count("changed_content")]
}

async fn nobody_gets_a_changed_text(mut w: World, mut db: Database) {
    let card = merged(&w, "t-1", TIMEOUT).await;
    let other = merged(&w, "t-2", CANARY).await;
    let (id, hash) = (&card.pointer.id, &card.pointer.hash);
    assert_eq!(card.node, other.node);
    assert!(answers(&w, &card.node).await.contains("10s"));
    assert_eq!(told(&w).await, [0, 0]);

    // Many reads, passes and processes find it. All are told one time.
    db.change(&mut w, &card.pointer).await;
    for _ in 0..3 {
        let answers = answers(&w, &card.node).await;
        assert!(answers.contains(other.pointer.id.as_str()));
        assert!(!answers.contains(id.as_str()) && !answers.contains("99s"));
        let refused = w.engine.get_card(&reader(), id).await.unwrap_err();
        assert!(refused.to_string().contains("changed in the database"));
        w.engine.run_review().await.unwrap();
        assert_eq!(told(&w).await, [1, 1]);
        let unreadable = unreadable(&w).await;
        assert!(unreadable.contains(id.as_str()));
        assert!(!unreadable.contains(other.pointer.id.as_str()));
        w.restart(db.store(&w)).await;
    }

    // The right text from a backup ends it.
    db.write(&mut w, hash, Some(json!(card.content))).await;
    assert_eq!(unreadable(&w).await, "");
    assert!(answers(&w, &card.node).await.contains("10s"));
    w.engine.run_review().await.unwrap();

    // The next time is news.
    db.write(&mut w, hash, None).await;
    assert!(!answers(&w, &card.node).await.contains(id.as_str()));
    w.engine.run_review().await.unwrap();
    assert_eq!(told(&w).await, [2, 2]);
    assert!(unreadable(&w).await.contains(id.as_str()));
}

#[tokio::test]
async fn nobody_gets_a_text_that_was_changed_in_the_memory_store() {
    nobody_gets_a_changed_text(World::new().await, Database::File).await;
}

/// It runs when `YGG_TEST_POSTGRES_URL` is set.
#[tokio::test]
async fn nobody_gets_a_text_that_was_changed_in_postgres() {
    let var = "YGG_TEST_POSTGRES_URL";
    let Ok(url) = std::env::var(var) else {
        let needed = std::env::var("YGG_REQUIRE_INTEGRATION").as_deref() == Ok("1");
        assert!(!needed, "{var} is not set, but YGG_REQUIRE_INTEGRATION=1");
        eprintln!("skipped: {var} is not set");
        return;
    };
    let schema = format!("ygg test {}", testkit::tag());
    let tables = format!("\"{schema}\"");
    let drop = format!("drop schema if exists {tables} cascade");
    let mut config = PgConfig::new(var);
    config.schema = Some(schema);
    let mut admin = PgConnection::connect(&url).await.unwrap();
    let test = tokio::spawn(async move {
        let mut w = World::new().await;
        let store = PgStore::connect(&url, &config, w.clock.clone(), HashEmbedder.dim()).await;
        let store = Arc::new(store.unwrap());
        w.restart(store.clone()).await;
        let mut sql = PgConnection::connect(&url).await.unwrap();
        sqlx::query("select set_config('search_path', $1, false)")
            .bind(tables)
            .execute(&mut sql)
            .await
            .unwrap();
        nobody_gets_a_changed_text(w, Database::Postgres(store, sql)).await;
    });
    let result = test.await;
    // Also when the test failed.
    let dropped = sqlx::raw_sql(AssertSqlSafe(drop)).execute(&mut admin).await;
    dropped.unwrap();
    if let Err(e) = result {
        std::panic::resume_unwind(e.into_panic());
    }
}

/// The pull request that waits for a person, and the card that it brings.
async fn waiting(w: &World) -> (String, Pointer) {
    w.settle().await;
    let open = w.store.list_prs(true).await.unwrap();
    assert_eq!(open.len(), 1);
    let card = |op: &Op| match op {
        Op::PutCard { pointer, .. } => Some(pointer.clone()),
        _ => None,
    };
    let card = open[0].ops.iter().find_map(card).unwrap();
    (open[0].id.clone(), card)
}

/// An approval counts for the text that people saw. So the decision is read
/// again, and people see its new pull request.
#[tokio::test]
async fn a_decision_whose_waiting_text_was_changed_is_read_again() {
    for gone in [false, true] {
        let mut w = World::with(with_leads()).await;
        let key = w.say("slack", "t-1", "payments", TIMEOUT).await;
        let (pr, card) = waiting(&w).await;
        match gone {
            true => Database::File.write(&mut w, &card.hash, None).await,
            false => Database::File.change(&mut w, &card).await,
        }

        let (again, _) = waiting(&w).await;
        assert_ne!(again, pr);
        assert_eq!(w.store.list_prs(false).await.unwrap().len(), 2);
        vote(&w, &again).await;
        w.settle().await;
        assert!(card_of(&w, &key).await.content.what.contains("10s"));
        assert!(!w.everything().await.contains("99s"));
    }
}

/// The reviewers check only the new sources of a card when its words are the
/// same. Without the text before, nobody knows that they are.
#[tokio::test]
async fn a_card_is_checked_as_a_new_one_when_its_old_text_was_changed() {
    let main = SlowWriter::new(0);
    let setup = Setup {
        reviewers: Some(reviewers(main.clone())),
        ..Default::default()
    };
    let mut w = World::with(setup).await;
    let old = merged(&w, "t-1", TIMEOUT).await.pointer;
    w.say("jira", "t-2", "payments", AGAIN).await;
    w.engine.run_pipeline().await.unwrap();
    Database::File.change(&mut w, &old).await;

    main.set("timeout", Trouble::Unsupported);
    w.settle().await;
    let now = card(&w, &old.id).await.unwrap().pointer;
    assert_eq!(now, old, "the reviewer said no, so nothing is merged");
}

/// The text names the people who can delete a card. A changed one does not.
#[tokio::test]
async fn only_an_admin_can_delete_a_changed_card() {
    let mut w = World::new().await;
    let old = merged(&w, "t-1", TIMEOUT).await;
    let (id, who) = (&old.pointer.id, reader());
    let mut text = json!(old.content);
    text["people"] = json!([who.id]);
    text["owner"] = json!(who.id);
    let hash = &old.pointer.hash;
    Database::File.write(&mut w, hash, Some(text)).await;

    let refused = w.engine.request_deletion(&who, id, "it is mine").await;
    assert!(matches!(refused, Err(Error::NotFound(_))), "{refused:?}");
    let admin = World::admin();
    let deleted = w.engine.request_deletion(&admin, id, "it is wrong").await;
    deleted.unwrap();
    w.settle().await;
    assert!(card(&w, id).await.is_none());
    assert!(!w.everything().await.contains("slow calls blocked"));
    assert_eq!(unreadable(&w).await, "");
}

/// Nobody can take one event out of a text that is not right. So the card goes,
/// and its other events are read again.
#[tokio::test]
async fn off_the_record_deletes_a_changed_card() {
    let mut w = World::new().await;
    let old = merged(&w, "t-1", TIMEOUT).await.pointer;
    let other = w.say("jira", "t-2", "payments", AGAIN).await;
    w.settle().await;
    let both = card_of(&w, &other).await;
    assert_eq!(both.pointer.id, old.id);
    assert_eq!(sources(&both), ["jira:t-2", "slack:t-1"]);
    let mut text = json!(both.content);
    text["links"] = json!([]);
    let hash = &both.pointer.hash;
    Database::File.write(&mut w, hash, Some(text)).await;

    ask(&w, "emp-1", "slack:t-1").await.unwrap();
    w.settle().await;
    assert!(card(&w, &old.id).await.is_none());
    assert_eq!(sources(&card_of(&w, &other).await), ["jira:t-2"]);
    assert!(!w.everything().await.contains("slow calls blocked"));
}

/// This and the next two need only the pointer of the card.
#[tokio::test]
async fn a_changed_card_can_be_hidden() {
    let mut w = World::new().await;
    let old = merged(&w, "t-1", TIMEOUT).await.pointer;
    Database::File.change(&mut w, &old).await;
    let hidden = w.engine.quarantine(&World::admin(), &old.id, "wrong").await;
    hidden.unwrap();
    w.settle().await;
    let now = card(&w, &old.id).await.unwrap().pointer;
    assert_eq!(now.status, CardStatus::Quarantined);
}

#[tokio::test]
async fn a_changed_card_can_be_replaced() {
    let mut w = World::new().await;
    let old = merged(&w, "t-1", TIMEOUT).await.pointer;
    let newer = w.say("slack", "t-2", "payments", NEWER).await;
    w.engine.run_pipeline().await.unwrap();
    Database::File.change(&mut w, &old).await;
    w.settle().await;
    let now = card(&w, &old.id).await.unwrap().pointer;
    let newer = card_of(&w, &newer).await.pointer.id;
    assert_eq!(now.superseded_by, Some(newer));
}

#[tokio::test]
async fn a_changed_card_moves_with_its_node() {
    let nodes = [("eng-apis", "Payment APIs"), ("eng-web", "Web pages")].map(|(id, title)| {
        let mut n = node(id, Some("engineering"), title, title);
        n.fixed = false;
        n
    });
    let mut w = World::with(Setup {
        nodes: Some(seed().into_iter().chain(nodes).collect()),
        ..Default::default()
    })
    .await;
    let old = merged(&w, "t-1", TIMEOUT).await;
    assert_eq!(old.node.as_str(), "eng-apis");
    Database::File.change(&mut w, &old.pointer).await;
    // The node has too few cards, so its neighbour takes them.
    w.engine.run_upkeep().await.unwrap();
    w.settle().await;
    let now = card(&w, &old.pointer.id).await.unwrap();
    assert_eq!(now.node.as_str(), "eng-web");
    assert!(w.engine.loaded().tree.get(&old.node).is_none());
}
