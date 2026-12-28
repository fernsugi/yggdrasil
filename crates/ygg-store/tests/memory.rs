use chrono::{TimeZone, Utc};
use std::sync::Arc;
use std::time::Duration;
use ygg_core::card::{CardStatus, CardVersion, Pointer};
use ygg_core::ids::NodeId;
use ygg_core::ports::{ManualClock, SearchScope, Store};
use ygg_core::repo::Op;
use ygg_store::{MemoryStore, testkit};

#[tokio::test]
async fn memory_store_passes_the_store_suite() {
    testkit::run_all(Arc::new(MemoryStore::default()), 32).await;
}

#[tokio::test]
async fn a_score_is_the_share_of_the_question_that_a_text_has() {
    testkit::word_scores(&MemoryStore::default(), 32).await;
}

#[tokio::test]
async fn snapshot_survives_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("store.json");
    let t = testkit::tag();
    let c = testkit::content(&t, "Timeout", "Payment timeout is 10s");
    let n = NodeId::parse("eng").unwrap();
    {
        let s = MemoryStore::open(&file, Arc::new(ygg_core::ports::SystemClock)).unwrap();
        let v = CardVersion::staged(c.clone(), testkit::axis(8, 1), Utc::now());
        s.put_version(v.clone()).await.unwrap();
        s.apply_pointer(&n, &Pointer::new(c.id.clone(), v.hash, CardStatus::Active))
            .await
            .unwrap();
        s.kv_put("flags", "stop", serde_json::json!(true))
            .await
            .unwrap();
        s.flush().unwrap();
        s.flush().unwrap(); // nothing changed: no write
    }
    let s = MemoryStore::open(&file, Arc::new(ygg_core::ports::SystemClock)).unwrap();
    assert_eq!(s.get_card(&c.id).await.unwrap().unwrap().content, c);
    assert_eq!(
        s.kv_get("flags", "stop").await.unwrap(),
        Some(serde_json::json!(true))
    );
    // The word index is rebuilt on load.
    let hits = s
        .search_text("payment timeout", 5, &[], SearchScope::default())
        .await
        .unwrap();
    assert_eq!(hits[0].id, c.id);
}

#[tokio::test]
async fn counters_and_leases_expire() {
    let clock = Arc::new(ManualClock::new(
        Utc.with_ymd_and_hms(2026, 12, 10, 0, 0, 0).unwrap(),
    ));
    let s = MemoryStore::new(clock.clone());
    assert_eq!(s.incr("k", 1, Duration::from_secs(60)).await.unwrap(), 1);
    assert_eq!(s.incr("k", 1, Duration::from_secs(60)).await.unwrap(), 2);
    assert!(
        s.try_lease("job", "a", Duration::from_secs(30))
            .await
            .unwrap()
    );
    assert!(
        !s.try_lease("job", "b", Duration::from_secs(30))
            .await
            .unwrap()
    );
    clock.advance(chrono::Duration::seconds(61));
    assert_eq!(
        s.incr("k", 1, Duration::from_secs(60)).await.unwrap(),
        1,
        "the window is over"
    );
    assert!(
        s.try_lease("job", "b", Duration::from_secs(30))
            .await
            .unwrap(),
        "the lease is over"
    );
}

#[tokio::test]
async fn a_failed_flush_is_tried_again() {
    let dir = tempfile::tempdir().unwrap();
    // A file stands where the folder of the snapshot must be, so writing fails.
    let blocked = dir.path().join("data");
    std::fs::write(&blocked, "in the way").unwrap();
    let file = blocked.join("store.json");
    let store = MemoryStore::open(&file, Arc::new(ygg_core::ports::SystemClock)).unwrap();
    store
        .kv_put("test", "k", serde_json::json!(1))
        .await
        .unwrap();
    assert!(store.flush().is_err());
    // The problem is gone. Nothing changed since, but the data is still not on disk.
    std::fs::remove_file(&blocked).unwrap();
    store.flush().unwrap();
    let again = MemoryStore::open(&file, Arc::new(ygg_core::ports::SystemClock)).unwrap();
    assert_eq!(
        again.kv_get("test", "k").await.unwrap(),
        Some(serde_json::json!(1))
    );
}

#[tokio::test]
async fn a_lease_does_not_outlive_its_process() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("store.json");
    let open = || MemoryStore::open(&file, Arc::new(ygg_core::ports::SystemClock)).unwrap();
    let hour = Duration::from_secs(3600);
    let store = open();
    assert!(store.try_lease("review", "first", hour).await.unwrap());
    assert!(!store.try_lease("review", "second", hour).await.unwrap());
    store
        .kv_put("test", "k", serde_json::json!(1))
        .await
        .unwrap();
    store.flush().unwrap();
    drop(store);
    // One process at a time has the file, so the holder is gone. A new process
    // must not wait until the lease runs out.
    assert!(open().try_lease("review", "second", hour).await.unwrap());
}

/// The same as `changed_texts_keep_their_pointers` for PostgreSQL.
#[tokio::test]
async fn changed_texts_keep_their_pointers() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("store.json");
    let open = || MemoryStore::open(&file, Arc::new(ygg_core::ports::SystemClock)).unwrap();
    let node = NodeId::parse("eng").unwrap();
    let s = open();
    let mut cards = Vec::new();
    for title in ["words", "id", "gone"] {
        let c = testkit::content("t", title, "Payment timeout is 10s");
        let v = CardVersion::staged(c.clone(), testkit::axis(32, 1), Utc::now());
        let p = Pointer::new(c.id.clone(), v.hash.clone(), CardStatus::Active);
        s.put_version(v).await.unwrap();
        s.apply_pointer(&node, &p).await.unwrap();
        cards.push((c, p));
    }
    let mut record = testkit::record("7");
    record.ops = vec![Op::RemoveNode { id: node.clone() }];
    s.put_pr(&record).await.unwrap();
    s.flush().unwrap();

    let text = std::fs::read(&file).unwrap();
    let mut snapshot: serde_json::Value = serde_json::from_slice(&text).unwrap();
    // An older version took this id. The file must open all the same.
    snapshot["prs"]["7"]["ops"][0]["id"] = "Billing".into();
    let hash = |i: usize| cards[i].1.hash.as_str();
    let versions = &mut snapshot["versions"];
    versions[hash(0)]["content"]["what"] = "Payment timeout is 99s".into();
    versions[hash(1)]["content"]["id"] = cards[0].1.id.as_str().into();
    versions.as_object_mut().unwrap().remove(hash(2));
    std::fs::write(&file, snapshot.to_string()).unwrap();

    let s = open();
    let ops = s.get_pr("7").await.unwrap().unwrap().ops;
    assert!(serde_json::json!(ops).to_string().contains("Billing"));
    testkit::gives_the_pointers_of_changed_cards(&s, &node, &cards).await;
}
