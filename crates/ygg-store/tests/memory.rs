use chrono::{TimeZone, Utc};
use std::sync::Arc;
use std::time::Duration;
use ygg_core::card::{CardStatus, CardVersion, Pointer};
use ygg_core::ids::NodeId;
use ygg_core::ports::{ManualClock, SearchScope, Store};
use ygg_store::{MemoryStore, testkit};

#[tokio::test]
async fn memory_store_passes_the_store_suite() {
    testkit::run_all(Arc::new(MemoryStore::default()), 32).await;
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
        .search_text("payment timeout", 5, SearchScope::default())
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
