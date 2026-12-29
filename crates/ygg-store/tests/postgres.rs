//! Tests against a real PostgreSQL server with pgvector.
//!
//! They run when `YGG_TEST_POSTGRES_URL` is set. The user in it must be able
//! to make schemas, roles and extensions. Each test uses its own schema with a
//! random name and drops it at the end.

use chrono::{DateTime, TimeZone, Utc};
use serde_json::json;
use sqlx::postgres::PgConnectOptions;
use sqlx::{AssertSqlSafe, Connection, PgConnection};
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;
use ygg_core::Error;
use ygg_core::card::{CardContent, CardStatus, CardVersion, Pointer, VersionState};
use ygg_core::ids::{CardId, ContentHash, NodeId};
use ygg_core::ports::{
    Applied, AuditEntry, AuditQuery, Clock, Hold, HoldReason, ManualClock, SearchScope, SourceDoc,
    SourceOutcome, Store, SystemClock,
};
use ygg_core::repo::Op;
use ygg_store::{MemoryStore, PgConfig, PgStore, WordSearch, testkit};

const DIM: usize = 32;

/// A schema of its own for one test.
#[derive(Clone)]
struct Db {
    url: String,
    config: PgConfig,
}

impl Db {
    fn schema(&self) -> &str {
        self.config.schema.as_deref().unwrap()
    }

    async fn open(&self) -> PgStore {
        self.open_with(Arc::new(SystemClock)).await
    }

    async fn open_with(&self, clock: Arc<dyn Clock>) -> PgStore {
        PgStore::connect(&self.url, &self.config, clock, DIM)
            .await
            .unwrap()
    }

    /// The same schema through a URL with server settings.
    fn with_options(&self, options: &str) -> Self {
        let sep = if self.url.contains('?') { '&' } else { '?' };
        let mut out = self.clone();
        out.url = format!("{}{sep}options={options}", self.url);
        out
    }

    /// A plain connection that sees the tables of this test.
    async fn sql(&self) -> PgConnection {
        let mut c = PgConnection::connect(&self.url).await.unwrap();
        run(
            &mut c,
            &format!("set search_path = \"{}\", public", self.schema()),
        )
        .await
        .unwrap();
        c
    }
}

async fn run(c: &mut PgConnection, sql: &str) -> Result<(), sqlx::Error> {
    sqlx::raw_sql(AssertSqlSafe(sql.to_string()))
        .execute(c)
        .await
        .map(|_| ())
}

async fn count(c: &mut PgConnection, sql: &str) -> i64 {
    sqlx::query_scalar(AssertSqlSafe(sql.to_string()))
        .fetch_one(c)
        .await
        .unwrap()
}

/// Run a test with a fresh schema. The schema is dropped also when the test fails.
async fn with_db<F, T>(test: F)
where
    F: FnOnce(Db) -> T,
    T: Future<Output = ()> + Send + 'static,
{
    let Ok(url) = std::env::var("YGG_TEST_POSTGRES_URL") else {
        assert!(
            std::env::var("YGG_REQUIRE_INTEGRATION").as_deref() != Ok("1"),
            "YGG_TEST_POSTGRES_URL is not set, but YGG_REQUIRE_INTEGRATION=1 asks for it"
        );
        eprintln!("skipped: YGG_TEST_POSTGRES_URL is not set");
        return;
    };
    let mut config = PgConfig::new("YGG_TEST_POSTGRES_URL");
    config.schema = Some(format!("ygg test {}", testkit::tag()));
    config.max_connections = 4;
    let db = Db { url, config };
    let result = tokio::spawn(test(db.clone())).await;
    let mut c = PgConnection::connect(&db.url).await.unwrap();
    run(
        &mut c,
        &format!("drop schema if exists \"{}\" cascade", db.schema()),
    )
    .await
    .unwrap();
    if let Err(e) = result {
        std::panic::resume_unwind(e.into_panic());
    }
}

fn node() -> NodeId {
    NodeId::parse("eng").unwrap()
}

/// Stage and merge a card.
async fn merge(s: &dyn Store, c: &CardContent, embedding: Vec<f32>) -> Pointer {
    let v = CardVersion::staged(c.clone(), embedding, Utc::now());
    let p = Pointer::new(c.id.clone(), v.hash.clone(), CardStatus::Active);
    s.put_version(v).await.unwrap();
    assert_eq!(s.apply_pointer(&node(), &p).await.unwrap(), Applied::Done);
    p
}

/// Wait until the server counted a read from an index. It counts with a delay.
/// PGroonga does not count its scans, only the rows it reads.
async fn wait_for_index_use(db: &Db, index: &str) {
    let used = is_used_within(db, index, Duration::from_secs(20)).await;
    assert!(used, "{index} was never used");
}

async fn is_used_within(db: &Db, index: &str, time: Duration) -> bool {
    let mut c = db.sql().await;
    let end = std::time::Instant::now() + time;
    loop {
        let read: i64 = sqlx::query_scalar(
            "select idx_tup_read from pg_stat_user_indexes \
             where schemaname = $1 and indexrelname = $2",
        )
        .bind(db.schema())
        .bind(index)
        .fetch_one(&mut c)
        .await
        .unwrap();
        if read > 0 || std::time::Instant::now() >= end {
            return read > 0;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The vector test of the store suite goes through the indexes. It makes them
/// again, and the server leaves such an index alone as long as it has an older
/// transaction, also one of another test. So give it some tries.
async fn vectors_use_their_indexes(db: &Db, dim: usize) {
    let indexes = ["meaning", "no_vector", "zero_vector"];
    let mut unused = vec![];
    for _ in 0..15 {
        let clock = Arc::new(SystemClock);
        let s = PgStore::connect(&db.url, &db.config, clock, dim)
            .await
            .unwrap();
        testkit::vectors(&s, dim).await;
        s.close().await;
        unused.clear();
        for index in indexes.map(|name| format!("ygg_card_versions_{name}")) {
            if !is_used_within(db, &index, Duration::from_secs(1)).await {
                unused.push(index);
            }
        }
        if unused.is_empty() {
            return;
        }
    }
    panic!("never used: {unused:?}");
}

async fn has_extension(db: &Db, name: &str) -> bool {
    let mut c = PgConnection::connect(&db.url).await.unwrap();
    sqlx::query_scalar("select exists (select 1 from pg_available_extensions where name = $1)")
        .bind(name)
        .fetch_one(&mut c)
        .await
        .unwrap()
}

/// The word searches of this server with the names of their indexes.
async fn word_searches(db: &Db) -> Vec<(WordSearch, &'static str)> {
    let mut out = vec![(WordSearch::Trgm, "ygg_card_versions_trgm")];
    if has_extension(db, "pgroonga").await {
        out.push((WordSearch::Pgroonga, "ygg_card_versions_pgroonga"));
    }
    out
}

#[tokio::test]
async fn passes_the_store_suite() {
    with_db(|db| async move {
        testkit::run_all(Arc::new(db.open().await), DIM).await;
    })
    .await;
}

#[tokio::test]
async fn passes_the_store_suite_with_pg_trgm() {
    with_db(|mut db| async move {
        db.config.word_search = WordSearch::Trgm;
        let s = db.open().await;
        assert_eq!(s.word_search(), WordSearch::Trgm);
        testkit::run_all(Arc::new(s), DIM).await;
    })
    .await;
}

/// Small tables are read without an index. This makes the server use the indexes.
#[tokio::test]
async fn passes_the_store_suite_through_the_indexes() {
    with_db(|mut db| async move {
        db.config.word_search = WordSearch::Trgm;
        let db = db.with_options("-c%20enable_seqscan%3Doff%20-c%20enable_sort%3Doff");
        let s = Arc::new(db.open().await);
        testkit::run_all(s.clone(), DIM).await;
        s.close().await;
        vectors_use_their_indexes(&db, DIM).await;
    })
    .await;
}

#[tokio::test]
async fn changed_texts_keep_their_pointers() {
    with_db(|db| async move {
        let s = db.open().await;
        let mut cards = Vec::new();
        for title in ["words", "id", "gone", "broken"] {
            let c = testkit::content("t", title, "Payment timeout is 10s");
            let p = merge(&s, &c, testkit::axis(DIM, 1)).await;
            cards.push((c, p));
        }
        let mut sql = db.sql().await;
        let words = "replace(content::text, '10s', '99s')".to_string();
        let id = format!(
            "replace(content::text, '{}', '{}')",
            cards[1].1.id, cards[0].1.id
        );
        for (i, text) in [(0, words), (1, id), (3, "'{}'".into())] {
            let hash = &cards[i].1.hash;
            let change = format!(
                "update ygg_card_versions set content = ({text})::json where hash = '{hash}'"
            );
            run(&mut sql, &change).await.unwrap();
        }
        let hash = &cards[2].1.hash;
        let delete = format!("delete from ygg_card_versions where hash = '{hash}'");
        run(&mut sql, &delete).await.unwrap();

        testkit::gives_the_pointers_of_changed_cards(&s, &node(), &cards).await;
    })
    .await;
}

/// A deletion asks for them, and it must not read all cards.
#[tokio::test]
async fn replaced_cards_are_found_through_an_index() {
    with_db(|db| async move {
        let s = db.with_options("-c%20enable_seqscan%3Doff").open().await;
        let new = testkit::content("t", "New", "New text").id;
        let old = testkit::content("t", "Old", "Old text");
        let mut p = merge(&s, &old, testkit::axis(DIM, 1)).await;
        p.superseded_by = Some(new.clone());
        s.apply_pointer(&node(), &p).await.unwrap();
        let replaced = s.replaced_by(&new).await.unwrap();
        assert_eq!(replaced[0].pointer, p);
        s.close().await;
        wait_for_index_use(&db, "ygg_cards_superseded_by").await;
    })
    .await;
}

#[tokio::test]
async fn pgroonga_or_a_clear_answer_without_it() {
    with_db(|mut db| async move {
        let there = has_extension(&db, "pgroonga").await;
        db.config.word_search = WordSearch::Pgroonga;
        if there {
            let s = db.open().await;
            assert_eq!(s.word_search(), WordSearch::Pgroonga);
            testkit::run_all(Arc::new(s), DIM).await;
            // The same through the index: a small table is read without it.
            let s = Arc::new(db.with_options("-c%20enable_seqscan%3Doff").open().await);
            testkit::run_all(s.clone(), DIM).await;
            s.close().await;
            wait_for_index_use(&db, "ygg_card_versions_pgroonga").await;
        } else {
            assert_ne!(
                std::env::var("YGG_REQUIRE_PGROONGA").as_deref(),
                Ok("1"),
                "this server has no PGroonga, but YGG_REQUIRE_PGROONGA=1 asks for it"
            );
            eprintln!("skipped: this server has no PGroonga");
            let err = PgStore::connect(&db.url, &db.config, Arc::new(SystemClock), DIM)
                .await
                .err()
                .unwrap();
            assert!(err.to_string().contains("PGroonga"), "{err}");
            assert!(!err.is_retryable(), "it does not come by waiting: {err:?}");
            db.config.word_search = WordSearch::Auto;
            assert_eq!(db.open().await.word_search(), WordSearch::Trgm);
        }
    })
    .await;
}

/// `yggd serve` waits for a server that is away. A missing right does not come
/// by waiting.
#[tokio::test]
async fn a_user_without_rights_gets_the_answer_at_once() {
    with_db(|mut db| async move {
        let mut c = PgConnection::connect(&db.url).await.unwrap();
        let role = format!("ygg_test_{}", testkit::tag());
        run(&mut c, &format!("create role {role} nologin"))
            .await
            .unwrap();
        // It sees the schema, and may make nothing in it.
        let schema = db.schema().to_string();
        let see =
            format!("create schema \"{schema}\"; grant usage on schema \"{schema}\" to {role}");
        run(&mut c, &see).await.unwrap();
        let mut errors = Vec::new();
        for schema in [schema.clone(), schema + " other"] {
            db.config.schema = Some(schema);
            let as_role = db.with_options(&format!("-c%20role%3D{role}"));
            let tried =
                PgStore::connect(&as_role.url, &as_role.config, Arc::new(SystemClock), DIM).await;
            errors.push(tried.err().unwrap());
        }
        run(&mut c, &format!("drop owned by {role}; drop role {role}"))
            .await
            .unwrap();
        for err in errors {
            assert!(matches!(err, Error::Denied(_)), "{err:?}");
        }
    })
    .await;
}

#[tokio::test]
async fn many_processes_can_start_at_the_same_time() {
    with_db(|db| async move {
        let mut starts = tokio::task::JoinSet::new();
        for _ in 0..6 {
            let db = db.clone();
            starts.spawn(async move { db.open().await });
        }
        let stores = starts.join_all().await;
        assert_eq!(stores.len(), 6);
        // Another start changes nothing.
        let mut c = db.sql().await;
        let before = count(&mut c, "select count(*) from ygg_migrations").await;
        assert!(before >= 4);
        db.open().await;
        assert_eq!(
            count(&mut c, "select count(*) from ygg_migrations").await,
            before
        );
        // A schema from a newer program is refused.
        run(
            &mut c,
            "insert into ygg_migrations (version, name) values (9999, 'later')",
        )
        .await
        .unwrap();
        let err = PgStore::connect(&db.url, &db.config, Arc::new(SystemClock), DIM)
            .await
            .err()
            .unwrap();
        assert!(err.to_string().contains("newer"), "{err}");
    })
    .await;
}

#[tokio::test]
async fn another_vector_length_is_refused() {
    with_db(|db| async move {
        let s = db.open().await;
        let c = testkit::content("t", "There", "It is there");
        merge(&s, &c, testkit::axis(DIM, 1)).await;
        let err = PgStore::connect(&db.url, &db.config, Arc::new(SystemClock), DIM * 2)
            .await
            .err()
            .unwrap();
        assert!(matches!(err, Error::Invalid(_)), "{err}");
        let text = err.to_string();
        assert!(text.contains("32") && text.contains("64"), "{text}");
        for dim in [0, 16_001] {
            assert!(
                PgStore::connect(&db.url, &db.config, Arc::new(SystemClock), dim)
                    .await
                    .is_err()
            );
        }
        let c = testkit::content("t", "Short", "Short vector");
        for bad in [vec![1.0; DIM - 1], vec![f32::NAN; DIM]] {
            assert!(matches!(
                s.search_vector(&bad, 5, SearchScope::default()).await,
                Err(Error::Invalid(_))
            ));
            assert!(matches!(
                s.put_version(CardVersion::staged(c.clone(), bad, Utc::now()))
                    .await,
                Err(Error::Invalid(_))
            ));
        }
    })
    .await;
}

/// The search by meaning uses its index, when the vectors are short enough.
async fn finds_by_meaning(db: &Db, s: &PgStore, card: &CardContent, vector: Vec<f32>) {
    let hits = s
        .search_vector(&vector, 5, SearchScope::default())
        .await
        .unwrap();
    assert_eq!(hits[0].id, card.id);
    let mut c = db.sql().await;
    let sql = format!(
        "select count(*) from pg_indexes where schemaname = '{}' \
         and indexname in ('ygg_card_versions_meaning', 'ygg_card_versions_no_vector')",
        db.schema()
    );
    let indexes = if vector.len() > 2_000 { 1 } else { 2 };
    assert_eq!(count(&mut c, &sql).await, indexes);
}

/// From a short model to a long one and back. The rest of the store stays.
#[tokio::test]
async fn vectors_can_get_another_length() {
    with_db(|mut db| async move {
        let s = db.open().await;
        let c = testkit::content("t", "Timeout", "Payment timeout is 10s");
        let p = merge(&s, &c, testkit::axis(DIM, 1)).await;
        s.close().await;

        db.config.any_length = true;
        let mut old = DIM;
        for dim in [3072, 8] {
            let clock = Arc::new(SystemClock);
            let open = PgStore::connect(&db.url, &db.config, clock, dim);
            let s = open.await.unwrap();
            // Nothing changes before somebody says so.
            let v = s.get_version(&p.hash).await.unwrap().unwrap();
            assert_eq!(v.embedding.len(), old);
            let vector = testkit::axis(dim, 2);
            let near = s.search_vector(&vector, 5, SearchScope::default()).await;
            assert!(matches!(near, Err(Error::Invalid(_))), "{near:?}");
            let set = s.set_vector(&p.hash, vector.clone()).await;
            assert!(matches!(set, Err(Error::Invalid(_))), "{set:?}");

            s.forget_vectors().await.unwrap();
            assert_eq!(s.count_without_vector().await.unwrap(), 1);
            let card = s.get_card(&c.id).await.unwrap().unwrap();
            assert_eq!((&card.content, &card.pointer), (&c, &p));
            let words = s
                .search_text("timeout", 5, &[], SearchScope::default())
                .await;
            assert_eq!(words.unwrap()[0].id, c.id);
            s.set_vector(&p.hash, vector.clone()).await.unwrap();
            finds_by_meaning(&db, &s, &c, vector).await;
            s.close().await;
            old = dim;
        }
        // Everything still works, and the index is in use.
        db.config.any_length = false;
        let db = db.with_options("-c%20enable_seqscan%3Doff%20-c%20enable_sort%3Doff");
        vectors_use_their_indexes(&db, old).await;
    })
    .await;
}

/// The length is free as long as there is no text.
#[tokio::test]
async fn a_store_without_texts_takes_another_length() {
    with_db(|db| async move {
        for dim in [DIM, 2 * DIM, DIM] {
            let clock = Arc::new(SystemClock);
            let open = PgStore::connect(&db.url, &db.config, clock, dim);
            let s = open.await.unwrap();
            assert!(!s.has_versions().await.unwrap());
            let c = testkit::content("t", "Short", "It is there for a moment");
            let v = CardVersion::staged(c, testkit::axis(dim, 1), Utc::now());
            s.put_version(v.clone()).await.unwrap();
            s.discard_version(&v.hash).await.unwrap();
            s.close().await;
        }
        testkit::run_all(Arc::new(db.open().await), DIM).await;
    })
    .await;
}

/// Right after a change of the model no text has a vector. A process that still
/// has the old model must not change the length back.
#[tokio::test]
async fn texts_that_wait_for_their_vectors_keep_the_length() {
    with_db(|mut db| async move {
        let s = db.open().await;
        let c = testkit::content("t", "Waits", "It waits for its vector");
        let v = CardVersion::staged(c, Vec::new(), Utc::now());
        s.put_version(v.clone()).await.unwrap();
        for any_length in [false, true] {
            db.config.any_length = any_length;
            let clock = Arc::new(SystemClock);
            let other = PgStore::connect(&db.url, &db.config, clock, 2 * DIM).await;
            assert_eq!(other.is_ok(), any_length);
        }
        s.set_vector(&v.hash, testkit::axis(DIM, 1)).await.unwrap();
    })
    .await;
}

/// The schema of version 8: every text has a vector.
#[tokio::test]
async fn an_older_schema_with_cards_learns_to_wait_for_vectors() {
    with_db(|db| async move {
        let s = db.open().await;
        let c = testkit::content("t", "Timeout", "Payment timeout is 10s");
        let p = merge(&s, &c, testkit::axis(DIM, 1)).await;
        s.close().await;
        let mut sql = db.sql().await;
        run(
            &mut sql,
            "drop index ygg_cards_hidden; \
             drop index ygg_card_versions_no_vector; \
             drop index ygg_card_versions_zero_vector; \
             alter table ygg_card_versions alter column embedding set not null; \
             delete from ygg_migrations where version > 8",
        )
        .await
        .unwrap();
        let s = db.open().await;
        finds_by_meaning(&db, &s, &c, testkit::axis(DIM, 1)).await;
        s.forget_vectors().await.unwrap();
        assert_eq!(s.without_vector(5).await.unwrap(), [(p.hash, c)]);
    })
    .await;
}

/// Vectors that are too long for an HNSW index still work.
#[tokio::test]
async fn long_vectors_work_without_an_index() {
    with_db(|db| async move {
        let dim = 3072;
        let s = PgStore::connect(&db.url, &db.config, Arc::new(SystemClock), dim)
            .await
            .unwrap();
        let c = testkit::content("t", "Long", "Long vector");
        merge(&s, &c, testkit::axis(dim, 3000)).await;
        let hits = s
            .search_vector(&testkit::axis(dim, 3000), 5, SearchScope::default())
            .await
            .unwrap();
        assert_eq!(hits[0].id, c.id);
    })
    .await;
}

#[tokio::test]
async fn data_is_there_after_a_reconnect() {
    with_db(|db| async move {
        let mut c = testkit::content("t", "Timeout", "Payment timeout is 10s");
        // The hash covers every byte, so the text must come back unchanged.
        c.why = "NUL \0, quote ' \" \\, 決済, emoji \u{1F680}, e\u{301}".into();
        let v = CardVersion::staged(
            c.clone(),
            (0..DIM).map(|i| 0.1 + i as f32 * 1e-7).collect(),
            Utc::now(),
        );
        let value = json!({"n": 1.0, "big": u64::MAX, "small": 1e-300, "nul": "\0", "z": -0.0});
        {
            let s = db.open().await;
            s.put_version(v.clone()).await.unwrap();
            let p = Pointer::new(c.id.clone(), v.hash.clone(), CardStatus::Active);
            s.apply_pointer(&node(), &p).await.unwrap();
            s.kv_put("flags", "x", value.clone()).await.unwrap();
            s.set_hidden(&c.id, true).await.unwrap();
            s.close().await;
        }
        let s = db.open().await;
        let got = s.get_version(&v.hash).await.unwrap().unwrap();
        assert_eq!(got.embedding, v.embedding);
        assert_eq!(got.content.hash(), v.hash);
        let card = s.get_card(&c.id).await.unwrap().unwrap();
        assert_eq!((card.content, card.hidden), (c, true));
        assert_eq!(s.kv_get("flags", "x").await.unwrap(), Some(value));
    })
    .await;
}

fn start() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 12, 10, 0, 0, 0).unwrap()
}

#[tokio::test]
async fn time_comes_from_the_clock() {
    with_db(|db| async move {
        let clock = Arc::new(ManualClock::new(start()));
        let s = db.open_with(clock.clone()).await;
        let minute = Duration::from_secs(60);
        assert_eq!(s.incr("k", 1, minute).await.unwrap(), 1);
        clock.advance(chrono::Duration::seconds(59));
        assert_eq!(s.incr("k", 1, minute).await.unwrap(), 2);
        assert!(s.try_lease("job", "a", minute).await.unwrap());
        assert!(!s.try_lease("job", "b", minute).await.unwrap());
        clock.advance(chrono::Duration::seconds(1));
        assert_eq!(s.incr("k", 1, minute).await.unwrap(), 1, "a new window");
        assert!(!s.try_lease("job", "b", minute).await.unwrap());
        clock.advance(chrono::Duration::seconds(59));
        assert!(s.try_lease("job", "b", minute).await.unwrap(), "it is over");
        assert!(!s.try_lease("job", "a", minute).await.unwrap());

        // Old counters go away. A ttl without an end is possible.
        clock.advance(chrono::Duration::days(1));
        assert_eq!(s.incr("other", 7, Duration::MAX).await.unwrap(), 7);
        let mut c = db.sql().await;
        assert_eq!(count(&mut c, "select count(*) from ygg_counters").await, 1);
        clock.advance(chrono::Duration::days(100_000));
        assert_eq!(s.incr("other", 1, minute).await.unwrap(), 8);

        // A total that does not fit is an error, not a wrong number.
        assert!(s.incr("other", u64::MAX, minute).await.is_err());
        assert!(s.incr("other", i64::MAX as u64, minute).await.is_err());
        assert_eq!(s.incr("other", 0, minute).await.unwrap(), 8);
    })
    .await;
}

#[tokio::test]
async fn two_stores_race_on_counters_and_leases() {
    with_db(|db| async move {
        let clock = Arc::new(ManualClock::new(start()));
        let stores = [
            Arc::new(db.open_with(clock.clone()).await),
            Arc::new(db.open_with(clock.clone()).await),
        ];
        let hour = Duration::from_secs(3600);
        for round in 0..5 {
            let mut work = tokio::task::JoinSet::new();
            for i in 0..40usize {
                let s = stores[i % 2].clone();
                work.spawn(async move {
                    let total = s.incr("reads", 1, hour).await.unwrap();
                    let won = s.try_lease("job", &format!("w{i}"), hour).await.unwrap();
                    (total, won)
                });
            }
            let results = work.join_all().await;
            let mut totals: Vec<u64> = results.iter().map(|r| r.0).collect();
            totals.sort();
            assert_eq!(totals, (1..=40).collect::<Vec<u64>>(), "round {round}");
            assert_eq!(results.iter().filter(|r| r.1).count(), 1, "round {round}");
            // The next round starts on a counter and a lease that are over.
            clock.advance(chrono::Duration::hours(2));
        }
    })
    .await;
}

#[tokio::test]
async fn two_stores_race_on_one_card() {
    with_db(|db| async move {
        let stores = [Arc::new(db.open().await), Arc::new(db.open().await)];
        let mut versions = Vec::new();
        for i in 0..8 {
            let mut c = testkit::content("race", "Card", "text");
            c.what = format!("Text number {i}");
            versions.push(CardVersion::staged(c, testkit::axis(DIM, i), Utc::now()));
        }
        let id = versions[0].content.id.clone();
        let mut work = tokio::task::JoinSet::new();
        for (i, v) in versions.iter().enumerate() {
            for s in &stores {
                let (s, v) = (s.clone(), v.clone());
                let p = Pointer::new(id.clone(), v.hash.clone(), CardStatus::Active);
                work.spawn(async move {
                    s.put_version(v.clone()).await.unwrap();
                    assert_eq!(s.apply_pointer(&node(), &p).await.unwrap(), Applied::Done);
                    if i % 2 == 0 {
                        // Merged text must survive a late clean-up.
                        s.discard_version(&v.hash).await.unwrap();
                    }
                });
            }
        }
        work.join_all().await;
        let card = stores[0].get_card(&id).await.unwrap().unwrap();
        let mut active = Vec::new();
        for v in &versions {
            let got = stores[1].get_version(&v.hash).await.unwrap().unwrap();
            match got.state {
                VersionState::Active => active.push(got.hash),
                state => assert_eq!(state, VersionState::Retired),
            }
        }
        assert_eq!(active, [card.pointer.hash], "exactly one version is active");
    })
    .await;
}

#[tokio::test]
async fn the_audit_log_is_append_only() {
    with_db(|db| async move {
        let s = db.open().await;
        s.audit(AuditEntry {
            id: "1".into(),
            at: start(),
            actor: "emp-1".into(),
            action: "merge".into(),
            // Long text and a NUL character must not lose the entry.
            target: format!("a\0b{}", "long ".repeat(5000)),
            detail: json!({"q": "\0"}),
        })
        .await
        .unwrap();
        let all = s.audit_query(&AuditQuery::default()).await.unwrap();
        assert_eq!((all.len(), all[0].at), (1, start()));
        assert_eq!(all[0].detail, json!({"q": "\0"}));
        let by_target = AuditQuery {
            target: Some(all[0].target.clone()),
            since: Some(start()),
            ..Default::default()
        };
        assert_eq!(s.audit_query(&by_target).await.unwrap().len(), 1);

        // Also the owner of the table cannot change it by accident.
        let mut c = db.sql().await;
        for sql in [
            "update ygg_audit set actor = 'x'",
            "delete from ygg_audit",
            "truncate ygg_audit",
        ] {
            let err = run(&mut c, sql).await.unwrap_err();
            assert!(err.to_string().contains("append-only"), "{sql}: {err}");
        }
        // Only what says who read what can go. One call takes all of it, also
        // when it is more than one step deletes.
        let reads = "insert into ygg_audit (id, at, actor, action, target, detail) \
             select 'r' || n, '2026-01-01', 'emp-1', 'read.find', '', '{}' \
             from generate_series(1, 20001) n";
        run(&mut c, reads).await.unwrap();
        assert_eq!(s.drop_reads_before(start()).await.unwrap(), 20001);
        assert_eq!(s.audit_query(&AuditQuery::default()).await.unwrap(), all);
    })
    .await;
}

/// The words in many scripts, with whatever backend the server has.
#[tokio::test]
async fn word_search_in_many_scripts() {
    with_db(|db| async move {
        search_scripts(&db.open().await).await;
        // The same through the index.
        let s = db.with_options("-c%20enable_seqscan%3Doff").open().await;
        check_scripts(&s).await;
    })
    .await;
}

#[tokio::test]
async fn word_search_in_many_scripts_with_pg_trgm() {
    with_db(|mut db| async move {
        db.config.word_search = WordSearch::Trgm;
        search_scripts(&db.open().await).await;
        // The same through the trigram index.
        let s = db
            .with_options("-c%20enable_seqscan%3Doff%20-c%20enable_indexscan%3Doff")
            .open()
            .await;
        check_scripts(&s).await;
        s.close().await;
        wait_for_index_use(&db, "ygg_card_versions_trgm").await;
    })
    .await;
}

const SCRIPTS: [(&str, &str, &str); 12] = [
    (
        "en",
        "The payment gateway timeout is ten seconds",
        "GATEWAY",
    ),
    ("de", "Die Zahlungsfrist beträgt zehn Tage", "zahlung"),
    ("fr", "Le délai de paiement est réduit", "DÉLAI"),
    ("tr", "İstanbul ofisi taşındı", "istanbul"),
    ("ru", "Сервис аутентификации переезжает", "АУТЕНТИФИКАЦИИ"),
    ("el", "Ο νέος διακομιστής είναι έτοιμος", "ΔΙΑΚΟΜΙΣΤΉΣ"),
    ("ar", "قررنا تغيير مزود الشحن", "الشحن"),
    ("hi", "भुगतान सेवा का निर्णय", "निर्णय"),
    ("ja", "決済ＡＰＩのタイムアウトを変更する", "ﾀｲﾑｱｳﾄ"),
    ("zh", "我们选择了新的物流供应商", "物流"),
    ("ko", "로그인 서비스를 이전합니다", "로그인"),
    ("th", "เราเปลี่ยนผู้ให้บริการขนส่ง", "ขนส่ง"),
];

async fn search_scripts(s: &PgStore) {
    for (i, (lang, what, _)) in SCRIPTS.iter().enumerate() {
        let mut c = testkit::content("scripts", lang, what);
        c.why = String::new();
        merge(s, &c, testkit::axis(DIM, i)).await;
    }
    check_scripts(s).await;
}

async fn check_scripts(s: &PgStore) {
    for (lang, _, query) in SCRIPTS {
        let hits = s
            .search_text(query, 5, &[], SearchScope::default())
            .await
            .unwrap();
        let want = testkit::content("scripts", lang, "").id;
        assert_eq!(hits.len(), 1, "{lang}: {query}");
        assert_eq!(hits[0].id, want, "{lang}: {query}");
        assert!(hits[0].score > 0.0);
    }
    // One character of an unspaced script is found too.
    let hits = s
        .search_text("商", 5, &[], SearchScope::default())
        .await
        .unwrap();
    assert_eq!(hits.len(), 1);
}

#[tokio::test]
async fn word_search_ranks_and_does_not_read_wildcards() {
    with_db(|db| async move {
        let s = db.open().await;
        let mut ids = Vec::new();
        for (i, (title, what)) in [
            ("Whole", "The art budget"),
            ("Part", "The party budget"),
            ("Both", "The budget for logistics"),
        ]
        .iter()
        .enumerate()
        {
            let c = testkit::content("rank", title, what);
            merge(&s, &c, testkit::axis(DIM, i)).await;
            ids.push(c.id);
        }
        let search = async |q: &str| -> Vec<_> {
            s.search_text(q, 10, &[], SearchScope::default())
                .await
                .unwrap()
                .into_iter()
                .map(|h| h.id)
                .collect()
        };
        assert_eq!(search("art").await, ids[..2], "the whole word comes first");
        let art = s.search_text("art", 10, &[], SearchScope::default()).await;
        let art: Vec<f32> = art.unwrap().iter().map(|h| h.score).collect();
        assert!((art[1] / art[0] - 0.5).abs() < 0.05, "half of it: {art:?}");
        assert_eq!(
            search("budget logistics").await[0],
            ids[2],
            "a rare word counts more"
        );
        assert_eq!(search("budget").await.len(), 3);
        for q in ["%", "_", "%%%", "\\", "", "' or true --", "→"] {
            assert!(search(q).await.is_empty(), "{q:?}");
        }
        // A long query uses its first terms. Every term is bound as a value.
        let long: String = (0..500).map(|i| format!("budget x{i}y ")).collect();
        assert_eq!(search(&long).await.len(), 3);
        // Two letters match only as a word.
        assert!(search("pa").await.is_empty());

        // Staged and hidden text follow the scope.
        let draft = testkit::content("rank", "Draft", "Quarterly roadmap");
        let v = CardVersion::staged(draft, testkit::axis(DIM, 9), Utc::now());
        s.put_version(v).await.unwrap();
        assert!(search("roadmap").await.is_empty());
        let staged = SearchScope {
            staged: true,
            hidden: false,
        };
        let hits = s.search_text("roadmap", 10, &[], staged).await.unwrap();
        assert!(hits.len() == 1 && hits[0].staged && hits[0].status.is_none());
        s.set_hidden(&ids[2], true).await.unwrap();
        assert!(search("logistics").await.is_empty());
    })
    .await;
}

#[tokio::test]
async fn a_score_is_the_share_of_the_question_that_a_text_has() {
    for search in [WordSearch::Trgm, WordSearch::Pgroonga] {
        with_db(|mut db| async move {
            db.config.word_search = search;
            if search == WordSearch::Trgm || has_extension(&db, "pgroonga").await {
                testkit::word_scores(&db.open().await, DIM).await;
            }
        })
        .await;
    }
}

/// The texts of a large store that have "zeppelin".
const ZEPPELINS: [usize; 7] = [3, 2000, 3997, 5994, 7991, 9988, 11985];

/// A store that is too large for a search to look at each text. Every text has
/// "the team of the shop has", two of 5 have "mango" and one of 3 "papaya". The
/// arguments are SQL for the text with the number `i`.
async fn large_store(db: &Db, state: &str, hidden: &str, deleted: &str) -> PgStore {
    store_of(db, 12_000, state, hidden, deleted).await
}

/// The first texts of the large store.
async fn store_of(db: &Db, texts: usize, state: &str, hidden: &str, deleted: &str) -> PgStore {
    let s = db.open().await;
    let mut c = db.sql().await;
    let (index, definition): (String, String) = sqlx::query_as(
        "select indexname::text, indexdef from pg_indexes where schemaname = $1 \
         and indexname in ('ygg_card_versions_trgm', 'ygg_card_versions_pgroonga')",
    )
    .bind(db.schema())
    .fetch_one(&mut c)
    .await
    .unwrap();
    let last = texts - 1;
    let texts = format!(
        "create temp table texts as \
           select 'dc-' || lpad(i::text, 6, '0') as id, {state} as state, {hidden} as hidden, \
             {deleted} as deleted, 'sha256:' || encode(sha256(i::text::bytea), 'hex') as hash, \
             ' the team of the shop has' || case when i % 5 < 2 then ' mango' else '' end \
               || case when i % 3 = 0 then ' papaya' else '' end \
               || case when i % 1997 = 3 then ' zeppelin' else '' end \
               || case when i = 5000 then ' 決済の障害' else '' end \
               || repeat(' filler', 180 + i % 40) || ' ' as text \
           from generate_series(0, {last}) i; \
         insert into ygg_card_versions \
             (hash, card_id, content, search_text, embedding, state, staged_at) \
           select hash, id, '{{}}', text, array_fill(0, array[{DIM}])::vector, state, now() from texts; \
         insert into ygg_cards (id, hash, node, status, pointer, deleted, hidden) \
           select id, hash, 'eng', 'active', '{{}}', deleted, hidden from texts \
           where state <> 'staged'"
    );
    // To make the index after the texts is much faster. PGroonga locks the
    // indexes of other tests for that, so each step is a transaction of its own.
    for sql in [&format!("drop index {index}"), &texts, &definition] {
        run(&mut c, sql).await.unwrap();
    }
    s
}

/// The numbers of the texts that a search finds, best first. The same question
/// must give the same answer again.
async fn found(s: &PgStore, question: &str, scope: SearchScope) -> Vec<usize> {
    let hits = s.search_text(question, 30, &[], scope).await.unwrap();
    assert_eq!(s.search_text(question, 30, &[], scope).await.unwrap(), hits);
    assert!(hits.windows(2).all(|w| w[0].score >= w[1].score));
    hits.iter()
        .map(|h| h.id.as_str()[3..].parse().unwrap())
        .collect()
}

fn sorted(mut numbers: Vec<usize>) -> Vec<usize> {
    numbers.sort_unstable();
    numbers
}

#[tokio::test]
async fn a_large_store_finds_rare_words_and_words_together() {
    with_db(|db| async move {
        let s = large_store(&db, "'active'", "false", "false").await;
        let scope = SearchScope::default();
        let both = |i: &usize| i % 5 < 2 && i.is_multiple_of(3);

        // Common words choose nothing next to a rare one.
        let hits = found(&s, "has the team of the shop a zeppelin", scope).await;
        assert_eq!(sorted(hits), ZEPPELINS);
        let hits = found(&s, "has the team of the shop a mango or a papaya", scope).await;
        assert!(hits.len() == 30 && hits.iter().all(both), "{hits:?}");
        let hits = found(&s, "has the team of the shop", scope).await;
        assert_eq!(hits.len(), 30, "there is no other word");
        assert_eq!(found(&s, "決済の障害", scope).await, [5000]);

        // The last of 64 words is as good as the first.
        let long: String = (0..61).map(|i| format!("unknown{i} ")).collect();
        let hits = found(&s, &format!("{long} mango papaya zeppelin"), scope).await;
        assert_eq!(sorted(hits[..7].to_vec()), ZEPPELINS);
        assert!(hits.len() == 30 && hits[7..].iter().all(both), "{hits:?}");

        // One word of 300,000 characters: it once took gigabytes of the server.
        assert!(found(&s, &"the".repeat(100_000), scope).await.is_empty());
        let hits = found(&s, &format!("{} zeppelin", "the".repeat(100_000)), scope).await;
        assert_eq!(sorted(hits), ZEPPELINS);
    })
    .await;
}

/// A medium store tells from a sample how many texts it has, and looks at each
/// text with a word of the question. A large one looks only at some of them.
#[tokio::test]
async fn the_scores_and_the_cards_that_a_caller_names_in_larger_stores() {
    for texts in [3_000, 12_000] {
        with_db(|db| async move {
            // The rare word is only in hidden texts of the second half.
            let hidden = "i % 1997 = 3 and i > 5000";
            let s = store_of(&db, texts, "'active'", hidden, "false").await;
            let texts = texts as f32;
            let weight = |with: f32| (1.0 + (texts - with + 0.5) / (with + 0.5)).ln();
            let (mango, papaya) = (weight(texts * 0.4), weight(texts / 3.0));
            let zeppelin = weight(if texts > 5000.0 { 3.0 } else { 2.0 });
            let ids = [1, 2, 3, 6].map(|i| CardId::parse(&format!("dc-{i:06}")).unwrap());
            let scores = async |question: &str| {
                let scope = SearchScope::default();
                let hits = s.search_text(question, 0, &ids, scope).await.unwrap();
                assert!(hits.windows(2).all(|w| w[0].score >= w[1].score));
                let score = |id| hits.iter().find(|h| h.id == id).map(|h| h.score);
                ids.clone().map(score)
            };
            let check = |scores: [Option<f32>; 4], right: [Option<f32>; 4]| {
                for (score, right) in scores.into_iter().zip(right) {
                    let near = match (score, right) {
                        (Some(score), Some(right)) => (score / right - 1.0).abs() < 0.12,
                        (score, right) => score == right,
                    };
                    assert!(near, "{texts} texts: {scores:?}, not {right:?}");
                }
            };
            let all = mango + papaya;
            let right = [Some(mango / all), None, Some(papaya / all), Some(1.0)];
            check(scores("mango papaya").await, right);
            let all = mango + zeppelin;
            let right = [Some(mango), None, Some(zeppelin), Some(mango)];
            check(
                scores("mango zeppelin").await,
                right.map(|w| Some(w? / all)),
            );

            // They come next to the best ones, which stay the same.
            let scope = SearchScope::default();
            let best = s.search_text("mango papaya", 30, &[], scope).await.unwrap();
            let more = s
                .search_text("mango papaya", 30, &ids, scope)
                .await
                .unwrap();
            assert_eq!(more[..30], best);
            assert!(best.len() == 30 && more.len() > 31, "{}", more.len());

            // A word that is only in hidden texts counts like an unknown one.
            let sql = "update ygg_cards set hidden = true where id in \
                       (select card_id from ygg_card_versions where search_text like '%mango%')";
            run(&mut db.sql().await, sql).await.unwrap();
            let hits = scores("papaya mango").await;
            assert!(matches!(hits, [None, None, Some(_), None]), "{hits:?}");
            assert_eq!(hits, scores("papaya unknown").await);
        })
        .await;
    }
}

/// One text of ten is visible: those with a 1 at the end.
#[tokio::test]
async fn hidden_deleted_and_retired_texts_take_no_places_in_a_large_store() {
    with_db(|db| async move {
        let s = large_store(
            &db,
            "case when i % 10 > 6 then 'retired' else 'active' end",
            "i % 10 in (0, 2, 3)",
            "i % 10 in (4, 5, 6)",
        )
        .await;
        for question in [
            "has the team of the shop",
            "has the shop a mango or a papaya",
        ] {
            let hits = found(&s, question, SearchScope::default()).await;
            assert!(
                hits.len() == 30 && hits.iter().all(|i| i % 10 == 1),
                "{question}: {hits:?}"
            );
        }
        for (hidden, want) in [(false, vec![7991]), (true, vec![3, 2000, 7991])] {
            let scope = SearchScope {
                staged: false,
                hidden,
            };
            let hits = found(&s, "has the team of the shop a zeppelin", scope).await;
            assert_eq!(sorted(hits), want);
        }
    })
    .await;
}

/// One text of four is staged.
#[tokio::test]
async fn staged_texts_of_a_large_store_come_only_when_asked_for() {
    with_db(|db| async move {
        let state = "case when i % 4 = 0 then 'staged' else 'active' end";
        let s = large_store(&db, state, "false", "false").await;
        let merged = SearchScope::default();
        let all = SearchScope {
            staged: true,
            hidden: false,
        };
        let rare = "has the team of the shop a zeppelin";
        assert_eq!(
            sorted(found(&s, rare, merged).await),
            [3, 3997, 5994, 7991, 11985]
        );
        assert_eq!(sorted(found(&s, rare, all).await), ZEPPELINS);
        let hits = found(&s, "has the team of the shop", merged).await;
        assert!(
            hits.len() == 30 && hits.iter().all(|i| i % 4 != 0),
            "{hits:?}"
        );
    })
    .await;
}

/// With its usual settings the server would read all texts and all cards.
#[tokio::test]
async fn a_large_store_is_searched_through_its_indexes() {
    with_db(|mut db| async move {
        db.config.word_search = WordSearch::Trgm;
        let s = large_store(&db, "'active'", "false", "false").await;
        let mut c = db.sql().await;
        run(&mut c, "analyze ygg_card_versions, ygg_cards")
            .await
            .unwrap();
        let unknown: String = (0..30)
            .map(|i| format!("averylongunknownword{i} "))
            .collect();
        let hits = found(&s, &format!("{unknown} zeppelin"), SearchScope::default()).await;
        assert_eq!(sorted(hits), ZEPPELINS);
        let hits = found(&s, "the mango and the papaya", SearchScope::default()).await;
        assert_eq!(hits.len(), 30);
        s.close().await;
        wait_for_index_use(&db, "ygg_card_versions_trgm").await;
        // The new index read all texts once. A search reads only its sample.
        let rows = "select sum(seq_tup_read)::bigint from pg_stat_user_tables \
                    where schemaname = current_schema()";
        let rows = count(&mut c, rows).await;
        assert!(rows < 2 * 12_000, "{rows}");
    })
    .await;
}

/// A list of new texts would be read again for each term of a search.
#[tokio::test]
async fn new_texts_go_into_the_trigram_index_at_once() {
    with_db(|mut db| async move {
        db.config.word_search = WordSearch::Trgm;
        let s = db.open().await;
        let c = testkit::content("index", "New", "A text for the index");
        merge(&s, &c, testkit::axis(DIM, 0)).await;
        let mut c = db.sql().await;
        let waiting = "select gin_clean_pending_list('ygg_card_versions_trgm')";
        assert_eq!(count(&mut c, waiting).await, 0);
    })
    .await;
}

/// An index that takes `hr` for a part of a word gives nearly all texts.
#[tokio::test]
async fn a_short_word_takes_only_its_own_texts_from_the_index() {
    with_db(|mut db| async move {
        for (word_search, index) in word_searches(&db).await {
            db.config.word_search = word_search;
            let s = db.open().await;
            for (id, what) in [
                ("short", "Ask the HR team"),
                ("part", "Three threads through"),
            ] {
                let c = testkit::content(id, "Rule", what);
                merge(&s, &c, testkit::axis(DIM, 0)).await;
            }
            let mut c = db.sql().await;
            run(&mut c, "set enable_seqscan = off").await.unwrap();
            let plan: Vec<String> = sqlx::query_scalar(
                "explain (analyze) select 1 from ygg_card_versions where search_text like '% hr %'",
            )
            .fetch_all(&mut c)
            .await
            .unwrap();
            let plan = plan.join("\n");
            assert!(plan.contains(index), "{plan}");
            assert!(!plan.contains("Rows Removed"), "{plan}");
        }
    })
    .await;
}

#[tokio::test]
async fn the_word_index_of_an_earlier_version_is_made_again_once() {
    with_db(|mut db| async move {
        let mut c = db.sql().await;
        for (word_search, index) in word_searches(&db).await {
            db.config.word_search = word_search;
            db.open().await;
            let old = match word_search {
                WordSearch::Trgm => "gin (search_text gin_trgm_ops)",
                _ => {
                    "pgroonga (search_text) \
                     with (tokenizer = 'TokenBigramSplitSymbolAlphaDigit')"
                }
            };
            let old = format!(
                "drop index {index}; create index {index} on ygg_card_versions using {old}"
            );
            run(&mut c, &old).await.unwrap();
            let id = format!("select '{index}'::regclass::oid::bigint");
            let old = count(&mut c, &id).await;
            db.open().await;
            let new = count(&mut c, &id).await;
            assert_ne!(new, old, "{index}");
            db.open().await;
            assert_eq!(
                count(&mut c, &id).await,
                new,
                "a normal start keeps {index}"
            );
        }
    })
    .await;
}

/// PGroonga keeps its index in files of its own. After a crash, a restore or a
/// failover they can miss texts that the table has, or be broken.
#[tokio::test]
async fn a_word_index_that_is_not_whole_is_made_again() {
    with_db(|mut db| async move {
        if !has_extension(&db, "pgroonga").await {
            eprintln!("skipped: this server has no PGroonga");
            return;
        }
        db.config.word_search = WordSearch::Pgroonga;
        let s = db.open().await;
        let mut c = db.sql().await;
        run(&mut c, "set enable_seqscan = off").await.unwrap();
        let index = "ygg_card_versions_pgroonga";
        let id = format!("select '{index}'::regclass::oid::bigint");
        // The index of the vectors is in the write-ahead log, and it is slow
        // to make.
        let vectors = "select 'ygg_card_versions_meaning'::regclass::oid::bigint";
        let whole = count(&mut c, vectors).await;
        let known = "select count(*) from ygg_card_versions where search_text like '%mango%'";
        let lost = "select count(*) from ygg_card_versions where search_text like '%papaya%'";
        let text = testkit::content("known", "Known", "A text about mango");
        merge(&s, &text, testkit::axis(DIM, 0)).await;
        let first = count(&mut c, &id).await;

        // The table gets a text that the index does not get.
        let gets_texts = |yes: bool| {
            format!("update pg_index set indisready = {yes} where indexrelid = '{index}'::regclass")
        };
        run(&mut c, &gets_texts(false)).await.unwrap();
        let text = testkit::content("lost", "Lost", "A text about papaya");
        merge(&s, &text, testkit::axis(DIM, 1)).await;
        run(&mut c, &gets_texts(true)).await.unwrap();
        assert_eq!(
            (count(&mut c, known).await, count(&mut c, lost).await),
            (1, 0)
        );
        db.open().await;
        assert_eq!(
            (count(&mut c, known).await, count(&mut c, lost).await),
            (1, 1)
        );
        let second = count(&mut c, &id).await;
        assert_ne!(second, first);

        // Its files are broken: every search is an error.
        let table = format!("pgroonga_table_name('{index}')");
        let remove = format!("select pgroonga_command('object_remove', array['name', {table}])");
        run(&mut c, &remove).await.unwrap();
        let s = db.open().await;
        assert_eq!(
            s.search_text("papaya", 5, &[], SearchScope::default())
                .await
                .unwrap()
                .len(),
            1
        );
        let third = count(&mut c, &id).await;
        assert_ne!(third, second);
        db.open().await;
        assert_eq!(
            count(&mut c, &id).await,
            third,
            "a normal start keeps the index"
        );
        assert_eq!(count(&mut c, vectors).await, whole);
    })
    .await;
}

/// Another process deletes texts while this one starts. The index does not know
/// them any more, and that is right.
#[tokio::test]
async fn a_text_that_goes_during_a_start_is_no_hole_in_the_index() {
    with_db(|mut db| async move {
        if !has_extension(&db, "pgroonga").await {
            eprintln!("skipped: this server has no PGroonga");
            return;
        }
        db.config.word_search = WordSearch::Pgroonga;
        let s = Arc::new(db.open().await);
        let mut c = db.sql().await;
        let id = "select 'ygg_card_versions_pgroonga'::regclass::oid::bigint";
        let first = count(&mut c, id).await;
        let staged = |i: usize| {
            let text = testkit::content("comes", &format!("Comes {i}"), &format!("Text {i}"));
            CardVersion::staged(text, testkit::axis(DIM, i % DIM), Utc::now())
        };
        let texts: Vec<CardVersion> = (0..60).map(staged).collect();
        for v in &texts {
            s.put_version(v.clone()).await.unwrap();
        }
        let other = tokio::spawn(async move {
            loop {
                for v in &texts {
                    s.discard_version(&v.hash).await.unwrap();
                    s.put_version(v.clone()).await.unwrap();
                }
            }
        });
        for _ in 0..5 {
            db.open().await;
            assert_eq!(count(&mut c, id).await, first);
        }
        other.abort();
        assert!(other.await.unwrap_err().is_cancelled());
    })
    .await;
}

/// The health report asks for the newest errors. Nearly all entries are reads.
#[tokio::test]
async fn a_rare_action_is_found_without_a_look_at_the_whole_audit_log() {
    with_db(|db| async move {
        let s = db.open().await;
        let mut c = db.sql().await;
        run(
            &mut c,
            "insert into ygg_audit (id, at, actor, action, target, detail) \
               select i::text, now(), 'emp-' || i % 50, \
                 case when i <= 3 then 'error.pipeline.event' else 'read.find' end, '', '{}' \
               from generate_series(1, 60000) i; \
             analyze ygg_audit",
        )
        .await
        .unwrap();
        let errors = AuditQuery {
            action: Some("error.".into()),
            limit: Some(10),
            ..Default::default()
        };
        // After some calls the server could use one plan for all actions.
        for _ in 0..10 {
            let found = s.audit_query(&errors).await.unwrap();
            let ids: Vec<&str> = found.iter().map(|e| e.id.as_str()).collect();
            assert_eq!(ids, ["3", "2", "1"]);
        }
        // Reads are in most of the entries, and the newest ones are quick to find.
        let reads = AuditQuery {
            action: Some("read.".into()),
            limit: Some(2),
            ..Default::default()
        };
        let found = s.audit_query(&reads).await.unwrap();
        assert_eq!((found[0].id.as_str(), found.len()), ("60000", 2));
        s.close().await;
        wait_for_index_use(&db, "ygg_audit_action").await;
        let entries = "select (select sum(idx_tup_read) from pg_stat_user_indexes i \
                         where i.schemaname = t.schemaname and i.relname = t.relname)::bigint \
                       + seq_tup_read from pg_stat_user_tables t \
                       where t.schemaname = current_schema() and t.relname = 'ygg_audit'";
        // `analyze` and the new index read all of them, but not one after the other.
        let entries = count(&mut c, entries).await;
        assert!(entries < 1_000, "{entries}");
    })
    .await;
}

/// Records are kept for ever, so a deletion must not read all of them.
#[tokio::test]
async fn records_are_found_by_name_through_an_index() {
    with_db(|db| async move {
        let s = db.with_options("-c%20enable_seqscan%3Doff").open().await;
        let mut c = db.sql().await;
        let mut record = testkit::record("7");
        record.sources = vec!["chat:7".into()];
        s.put_pr(&record).await.unwrap();
        record.id = "8".into();
        s.put_pr(&record).await.unwrap();
        let about = async |name: &str| {
            let found = s.prs_about(&[name.to_string()]).await.unwrap();
            found.into_iter().map(|r| r.id).collect::<Vec<_>>()
        };
        assert_eq!(about("chat:7").await, ["7", "8"]);
        assert!(about("chat:8").await.is_empty());
        // A row from before the store kept the names.
        run(&mut c, "update ygg_prs set names = null where id = '7'")
            .await
            .unwrap();
        run(&mut c, "update ygg_holds set names = null")
            .await
            .unwrap();
        assert_eq!(about("chat:7").await, ["7", "8"]);
        assert!(about("chat:8").await.is_empty());
        // An older version also took ids that are not allowed any more. Such a
        // record does not hide the others, and a deletion finds it.
        record.id = "9".into();
        record.sources = vec![];
        record.ops = vec![Op::RemoveNode {
            id: NodeId::parse("billing").unwrap(),
        }];
        s.put_pr(&record).await.unwrap();
        let older = "update ygg_prs set names = null, \
                       doc = replace(doc::text, '\"billing\"', '\"Billing\"')::json where id = '9'";
        run(&mut c, older).await.unwrap();
        let read = s.get_pr("9").await.unwrap().unwrap();
        assert!(json!(read.ops).to_string().contains("Billing"));
        assert_eq!(about("chat:7").await, ["7", "8"]);
        s.close().await;
        wait_for_index_use(&db, "ygg_prs_names").await;
        wait_for_index_use(&db, "ygg_prs_no_names").await;
    })
    .await;
}

/// Pseudo-random vectors, the same on every run.
fn noise(seed: &mut u64) -> Vec<f32> {
    (0..DIM)
        .map(|_| {
            *seed = seed
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            ((*seed >> 40) as f32 / (1u64 << 24) as f32) - 0.5
        })
        .collect()
}

#[tokio::test]
async fn search_by_meaning_agrees_with_the_memory_store() {
    with_db(|db| async move {
        let s = Arc::new(
            db.with_options("-c%20enable_seqscan%3Doff%20-c%20enable_sort%3Doff")
                .open()
                .await,
        );
        let m = Arc::new(MemoryStore::default());
        let mut seed = 7;
        let n = 400usize;
        let mut work = tokio::task::JoinSet::new();
        // When all wait for a connection at once, the last ones wait too long on
        // a busy machine.
        let turns = Arc::new(tokio::sync::Semaphore::new(8));
        for i in 0..n {
            let c = testkit::content("many", &format!("Card {i}"), "text");
            let e = noise(&mut seed);
            let (s, m, turns) = (s.clone(), m.clone(), turns.clone());
            work.spawn(async move {
                let _turn = turns.acquire().await.unwrap();
                merge(&*m, &c, e.clone()).await;
                merge(&*s, &c, e).await;
                // Every second card is hidden, so the filter drops half of the neighbours.
                if i % 2 == 0 {
                    m.set_hidden(&c.id, true).await.unwrap();
                    s.set_hidden(&c.id, true).await.unwrap();
                }
            });
        }
        work.join_all().await;
        let scope = SearchScope::default();
        let (mut same, mut total) = (0, 0);
        for _ in 0..20 {
            let q = noise(&mut seed);
            let want = m.search_vector(&q, 10, scope).await.unwrap();
            let got = s.search_vector(&q, 10, scope).await.unwrap();
            assert_eq!(got.len(), 10);
            assert!(got.windows(2).all(|w| w[0].score >= w[1].score));
            assert!((got[0].score - want[0].score).abs() < 0.05);
            total += want.len();
            same += want
                .iter()
                .filter(|w| got.iter().any(|g| g.id == w.id))
                .count();
        }
        assert!(same * 100 >= total * 95, "found {same} of {total}");
        // More than the index gives: the full read fills the rest.
        let q = noise(&mut seed);
        for k in [199, 200, 1000] {
            let want = m.search_vector(&q, k, scope).await.unwrap();
            let got = s.search_vector(&q, k, scope).await.unwrap();
            assert_eq!(got.len(), want.len(), "k = {k}");
        }
        // A vector without a direction gives the same answer as the memory store.
        let zero = vec![0.0; DIM];
        assert_eq!(
            s.search_vector(&zero, 5, scope).await.unwrap(),
            m.search_vector(&zero, 5, scope).await.unwrap()
        );
        assert!(s.search_vector(&q, 0, scope).await.unwrap().is_empty());

        s.close().await;
        wait_for_index_use(&db, "ygg_card_versions_meaning").await;
    })
    .await;
}

#[tokio::test]
async fn direct_readers_see_only_merged_and_visible_text() {
    with_db(|db| async move {
        let s = db.open().await;
        let mut ids = Vec::new();
        for (i, title) in ["Open", "Hidden", "Deleted", "Quarantined", "Replaced"]
            .iter()
            .enumerate()
        {
            let c = testkit::content("rls", title, &format!("{title} text"));
            let p = merge(&s, &c, testkit::axis(DIM, i)).await;
            ids.push((c, p));
        }
        s.set_hidden(&ids[1].0.id, true).await.unwrap();
        let mut gone = ids[2].1.clone();
        gone.deleted = true;
        s.apply_pointer(&node(), &gone).await.unwrap();
        let mut bad = ids[3].1.clone();
        bad.status = CardStatus::Quarantined;
        s.apply_pointer(&node(), &bad).await.unwrap();
        let mut newer = ids[4].0.clone();
        newer.what = "Replaced by newer text".into();
        merge(&s, &newer, testkit::axis(DIM, 5)).await;
        // A new version of a visible card is only staged.
        let mut draft = ids[0].0.clone();
        draft.what = "Draft text".into();
        s.put_version(CardVersion::staged(draft, testkit::axis(DIM, 6), start()))
            .await
            .unwrap();
        s.put_source(SourceDoc {
            key: "chat:1".into(),
            content_hash: "h".into(),
            event: None,
            outcome: SourceOutcome::Empty,
            at: start(),
        })
        .await
        .unwrap();
        s.put_hold(Hold {
            id: "h1".into(),
            reason: HoldReason::Confidential,
            detail: "d".into(),
            owner: "payments-team".into(),
            team: "payments".into(),
            event: None,
            sources: vec![],
            cards: vec![],
            level: None,
            order_read: false,
            joins: false,
            created: start(),
            expires: start(),
        })
        .await
        .unwrap();
        s.kv_put("ns", "k", json!("v")).await.unwrap();
        s.audit(AuditEntry {
            id: "1".into(),
            at: start(),
            actor: "emp-1".into(),
            action: "a".into(),
            target: "t".into(),
            detail: json!({}),
        })
        .await
        .unwrap();
        // The rights are also there after a change of the embedding model.
        s.forget_vectors().await.unwrap();

        let tag = testkit::tag();
        let (member, stranger) = (format!("ygg_m_{tag}"), format!("ygg_s_{tag}"));
        let mut admin = db.sql().await;
        run(
            &mut admin,
            &format!(
                "create role {member} login password '{tag}' in role ygg_reader; \
                 create role {stranger} login password '{tag}'; \
                 grant usage on schema \"{0}\" to {stranger}; \
                 grant select on all tables in schema \"{0}\" to {stranger}",
                db.schema()
            ),
        )
        .await
        .unwrap();
        let check = tokio::spawn({
            let (db, member, stranger, tag) =
                (db.clone(), member.clone(), stranger.clone(), tag.clone());
            async move { check_readers(&db, &member, &stranger, &tag).await }
        })
        .await;
        for role in [&member, &stranger] {
            run(
                &mut admin,
                &format!("drop owned by {role}; drop role {role}"),
            )
            .await
            .unwrap();
        }
        check.unwrap();
    })
    .await;
}

async fn connect_as(db: &Db, role: &str, password: &str) -> PgConnection {
    let options: PgConnectOptions = db.url.parse().unwrap();
    let mut c = PgConnection::connect_with(&options.username(role).password(password))
        .await
        .unwrap();
    run(
        &mut c,
        &format!("set search_path = \"{}\", public", db.schema()),
    )
    .await
    .unwrap();
    c
}

async fn check_readers(db: &Db, member: &str, stranger: &str, password: &str) {
    let private = [
        "ygg_sources",
        "ygg_nodes",
        "ygg_holds",
        "ygg_prs",
        "ygg_audit",
        "ygg_kv",
        "ygg_counters",
        "ygg_leases",
    ];
    let mut c = connect_as(db, member, password).await;
    let texts: Vec<String> = sqlx::query_scalar(
        "select content ->> 'what' from ygg_card_versions order by content ->> 'what'",
    )
    .fetch_all(&mut c)
    .await
    .unwrap();
    assert_eq!(texts, ["Open text", "Replaced by newer text"]);
    assert_eq!(count(&mut c, "select count(*) from ygg_cards").await, 2);
    for table in private {
        let err = run(&mut c, &format!("select * from {table}"))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("permission denied"), "{err}");
    }
    for sql in [
        "update ygg_cards set hidden = false",
        "delete from ygg_card_versions",
        "insert into ygg_leases values ('a', 'b', now())",
    ] {
        assert!(run(&mut c, sql).await.is_err(), "{sql}");
    }

    // PGroonga keeps a copy of the text that knows no row-level security.
    let copy = "select pgroonga_command('table_list')";
    assert!(run(&mut c, copy).await.is_err());

    // A role outside the group sees nothing, even after a wide grant.
    let mut c = connect_as(db, stranger, password).await;
    assert!(run(&mut c, copy).await.is_err());
    for table in private.iter().chain(&["ygg_cards", "ygg_card_versions"]) {
        let n = count(&mut c, &format!("select count(*) from {table}")).await;
        assert_eq!(n, 0, "{table}");
    }

    // The gateway must not start as such a role: it would see an empty store.
    let mut admin = db.sql().await;
    run(
        &mut admin,
        &format!(
            "grant all on schema \"{0}\" to {stranger}; \
             grant all on all tables in schema \"{0}\" to {stranger}",
            db.schema()
        ),
    )
    .await
    .unwrap();
    let options: PgConnectOptions = db.url.parse().unwrap();
    let url = format!(
        "postgres://{stranger}:{password}@{}:{}/{}",
        options.get_host(),
        options.get_port(),
        options.get_database().unwrap_or("postgres"),
    );
    let err = PgStore::connect(&url, &db.config, Arc::new(SystemClock), DIM)
        .await
        .err()
        .unwrap();
    assert!(err.to_string().contains("not the owner"), "{err}");
}

/// The store works for a normal database user without rights on the server.
#[tokio::test]
async fn a_user_without_admin_rights_can_own_the_store() {
    with_db(|db| async move {
        db.open().await; // makes the extensions and the reader role
        let tag = testkit::tag();
        let user = format!("ygg_o_{tag}");
        let mut admin = db.sql().await;
        run(
            &mut admin,
            &format!(
                "create role {user} login password '{tag}'; \
                 create schema {user} authorization {user}"
            ),
        )
        .await
        .unwrap();
        let options: PgConnectOptions = db.url.parse().unwrap();
        let url = format!(
            "postgres://{user}:{tag}@{}:{}/{}",
            options.get_host(),
            options.get_port(),
            options.get_database().unwrap_or("postgres"),
        );
        let result = tokio::spawn(async move {
            // Without a schema in the config, the schema of the user is taken.
            let config = PgConfig::new("X");
            let s = PgStore::connect(&url, &config, Arc::new(SystemClock), DIM)
                .await
                .unwrap();
            testkit::run_all(Arc::new(s), DIM).await;
        })
        .await;
        let tables = count(
            &mut admin,
            &format!("select count(*) from pg_tables where schemaname = '{user}'"),
        )
        .await;
        run(
            &mut admin,
            &format!("drop owned by {user}; drop role {user}"),
        )
        .await
        .unwrap();
        result.unwrap();
        assert!(tables > 0);
    })
    .await;
}

/// A TCP proxy in front of the server. After a cut the open connections stay
/// open but carry nothing, like after a network failure or the loss of a
/// server. New connections work.
struct Proxy {
    port: u16,
    cut: tokio::sync::watch::Sender<()>,
}

impl Proxy {
    async fn start(url: &str) -> Self {
        let options: PgConnectOptions = url.parse().unwrap();
        let server = (options.get_host().to_string(), options.get_port());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (cut, watch) = tokio::sync::watch::channel(());
        tokio::spawn(async move {
            while let Ok((mut client, _)) = listener.accept().await {
                let (server, mut watch) = (server.clone(), watch.clone());
                watch.mark_unchanged();
                tokio::spawn(async move {
                    let mut server = tokio::net::TcpStream::connect(server).await.unwrap();
                    tokio::select! {
                        _ = tokio::io::copy_bidirectional(&mut client, &mut server) => {}
                        Ok(()) = watch.changed() => std::future::pending().await,
                    }
                });
            }
        });
        Self { port, cut }
    }
}

/// An answer that never comes must not block a worker for ever, and the dead
/// connection must not keep its place in the pool.
#[tokio::test]
async fn a_dead_network_ends_the_call_and_frees_the_pool() {
    with_db(|mut db| async move {
        db.open().await.close().await;
        db.config.max_connections = 2;
        let proxy = Proxy::start(&db.url).await;
        let mut url = url::Url::parse(&db.url).unwrap();
        url.set_host(Some("127.0.0.1")).unwrap();
        url.set_port(Some(proxy.port)).unwrap();
        let s = PgStore::connect(url.as_str(), &db.config, Arc::new(SystemClock), DIM)
            .await
            .unwrap();
        let s = Arc::new(s);

        // Both connections wait for a lock when the network goes away.
        let mut admin = db.sql().await;
        run(&mut admin, "begin; lock table ygg_cards")
            .await
            .unwrap();
        let mut calls = tokio::task::JoinSet::new();
        for _ in 0..2 {
            let s = s.clone();
            calls.spawn(async move { s.card_count().await });
        }
        let end = std::time::Instant::now() + Duration::from_secs(20);
        let waiting = "select count(*) from pg_locks \
                       where relation = 'ygg_cards'::regclass and not granted";
        while count(&mut admin, waiting).await < 2 {
            assert!(std::time::Instant::now() < end, "the calls never started");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        proxy.cut.send(()).unwrap();
        run(&mut admin, "commit").await.unwrap();

        // The test clock jumps to the next timer while nothing else happens.
        tokio::time::pause();
        let results = tokio::time::timeout(Duration::from_secs(300), calls.join_all())
            .await
            .expect("the calls wait for ever");
        for r in results {
            assert!(matches!(&r, Err(Error::External(_))), "{r:?}");
        }
        tokio::time::sleep(Duration::from_secs(60)).await;
        tokio::time::resume();
        assert_eq!(s.card_count().await.unwrap(), 0, "the pool has room again");

        // A connection that died without work is replaced: no call fails.
        proxy.cut.send(()).unwrap();
        assert_eq!(s.card_count().await.unwrap(), 0);
    })
    .await;
}

/// Schema work can take long. A time limit that the server or the role sets for
/// normal statements must not stop it.
#[tokio::test]
async fn schema_work_has_no_time_limit() {
    with_db(|db| async move {
        // Another process holds the lock for schema work.
        let mut other = db.sql().await;
        let lock = "8748074482303857513";
        run(&mut other, &format!("select pg_advisory_lock({lock})"))
            .await
            .unwrap();
        let start = tokio::spawn({
            let db = db.with_options("-c%20statement_timeout%3D200");
            async move { PgStore::connect(&db.url, &db.config, Arc::new(SystemClock), DIM).await }
        });
        let end = std::time::Instant::now() + Duration::from_secs(20);
        let waiting = "select count(*) from pg_locks l join pg_stat_activity a using (pid) \
                       where l.locktype = 'advisory' and not l.granted and a.query_start < \
                       clock_timestamp() - interval '400 ms' and a.datname = current_database()";
        while !start.is_finished() && count(&mut other, waiting).await == 0 {
            assert!(std::time::Instant::now() < end, "nobody waits for the lock");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        run(&mut other, &format!("select pg_advisory_unlock({lock})"))
            .await
            .unwrap();
        start.await.unwrap().unwrap();
    })
    .await;
}

/// An administrator can take a policy away. The next start repairs it.
#[tokio::test]
async fn a_missing_reader_policy_is_made_again() {
    with_db(|db| async move {
        db.open().await.close().await;
        let mut c = db.sql().await;
        run(
            &mut c,
            "drop policy ygg_reader_versions on ygg_card_versions",
        )
        .await
        .unwrap();
        db.open().await.close().await;
        let sql = format!(
            "select count(*) from pg_policies where schemaname = '{}'",
            db.schema()
        );
        assert_eq!(count(&mut c, &sql).await, 2);
    })
    .await;
}

/// A text without any known word can have a zero vector. It counts as 0,
/// before the cards that point the other way.
#[tokio::test]
async fn a_zero_vector_has_the_same_place_as_in_the_memory_store() {
    with_db(|db| async move {
        let s = db.open().await;
        let m = MemoryStore::default();
        let axis = testkit::axis(DIM, 0);
        let away: Vec<f32> = axis.iter().map(|x| -x).collect();
        let staged = SearchScope {
            staged: true,
            hidden: false,
        };
        for (title, e) in [("Away", away), ("Zero", vec![0.0; DIM])] {
            let c = testkit::content("zero", title, "text");
            merge(&s, &c, e.clone()).await;
            merge(&m, &c, e.clone()).await;
            let draft = testkit::content("zero", &format!("Draft {title}"), "text");
            let v = CardVersion::staged(draft, e, Utc::now());
            s.put_version(v.clone()).await.unwrap();
            m.put_version(v).await.unwrap();
        }
        for scope in [SearchScope::default(), staged] {
            for k in 1..5 {
                assert_eq!(
                    s.search_vector(&axis, k, scope).await.unwrap(),
                    m.search_vector(&axis, k, scope).await.unwrap(),
                    "k = {k}"
                );
            }
        }
    })
    .await;
}

#[tokio::test]
async fn bad_input_is_the_fault_of_the_caller() {
    with_db(|db| async move {
        let s = db.open().await;
        assert!(matches!(
            s.kv_put("ns", "a\0b", json!(1)).await,
            Err(Error::Invalid(_))
        ));
        assert!(matches!(
            s.discard_version(&ContentHash::of(&"none").unwrap()).await,
            Ok(())
        ));
    })
    .await;
}

#[tokio::test]
async fn config_is_strict_and_never_holds_the_url() {
    let c: PgConfig = serde_json::from_value(json!({"url_env": "YGG_POSTGRES_URL"})).unwrap();
    assert_eq!(c, PgConfig::new("YGG_POSTGRES_URL"));
    assert_eq!((c.max_connections, c.word_search), (10, WordSearch::Auto));
    let full = json!({"url_env": "A", "max_connections": 3, "schema": "s", "word_search": "trgm"});
    let c: PgConfig = serde_json::from_value(full).unwrap();
    assert_eq!(c.word_search, WordSearch::Trgm);
    for bad in [
        json!({}),
        json!({"url": "x", "url_env": "A"}),
        json!({"url_env": "A", "word_search": "other"}),
        json!({"url_env": "A", "any_length": true}),
    ] {
        assert!(serde_json::from_value::<PgConfig>(bad).is_err());
    }

    // A URL in the wrong field is refused without showing it.
    let secret = testkit::tag();
    let err = PgConfig::new(format!("postgres://u:{secret}@db/x"))
        .validate()
        .unwrap_err();
    assert!(!err.to_string().contains(&secret));
    let open = async |url: &str| {
        PgStore::connect(url, &PgConfig::new("A"), Arc::new(SystemClock), 8)
            .await
            .err()
            .unwrap()
    };
    let err = open(&format!("not a url {secret}")).await;
    assert!(matches!(err, Error::Invalid(_)) && !err.to_string().contains(&secret));
    // Nothing listens on port 1.
    let err = open(&format!("postgres://u:{secret}@127.0.0.1:1/x")).await;
    assert!(matches!(err, Error::External(_)) && !err.to_string().contains(&secret));
}

#[test]
fn a_bad_url_is_found_without_a_connection() {
    let config = PgConfig::new("YGG_POSTGRES_URL");
    let secret = testkit::tag();
    for good in [
        format!("postgres://ygg:{secret}@db.example.com:5432/ygg?sslmode=verify-full"),
        "postgresql:///ygg?host=/run/postgresql&options[jit]=off\n".into(),
    ] {
        config.check_url(&good).unwrap();
    }
    for bad in [
        String::new(),
        format!("mysql://ygg:{secret}@db.example.com/ygg"),
        format!("postgres://ygg:{secret}@db.example.com:port/ygg"),
        format!("postgres://ygg:{secret}@db.example.com/ygg?sslmode=maybe"),
        format!("postgres://db.example.com/ygg?pasword={secret}"),
        format!("host=db.example.com password={secret}"),
    ] {
        let e = config.check_url(&bad).unwrap_err();
        assert!(matches!(e, Error::Invalid(_)), "{e}");
        assert!(!e.to_string().contains(&secret), "{e}");
    }
    // A password with a special character splits the URL at another place. The
    // number before it looks like a port, so the URL as such is good.
    for special in ['/', '?', '#'] {
        let url = |sign: &str| format!("postgres://ygg:12{sign}{secret}@db.example.com/ygg");
        let e = config
            .check_url(&url(&special.to_string()))
            .unwrap_err()
            .to_string();
        assert!(!e.contains(&secret) && !e.contains("12"), "{e}");
        assert!(e.contains("%"), "it says what to do: {e}");
        config.check_url(&url("%2F")).unwrap();
    }
}
