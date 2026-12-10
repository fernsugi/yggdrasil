use std::sync::Arc;
use std::time::Duration;
use ygg_core::ports::Queue;
use ygg_queue::{EmbeddedQueue, testkit};

#[tokio::test]
async fn embedded_queue_passes_the_queue_suite() {
    let dir = tempfile::tempdir().unwrap();
    let q = EmbeddedQueue::open(dir.path(), Duration::from_millis(300)).unwrap();
    testkit::run_all(Arc::new(q), Duration::from_millis(300)).await;
}

#[tokio::test]
async fn messages_survive_a_crash_until_acknowledged() {
    let dir = tempfile::tempdir().unwrap();
    {
        let q = EmbeddedQueue::open(dir.path(), Duration::from_secs(60)).unwrap();
        q.publish("s", b"a", Some("a")).await.unwrap();
        q.publish("s", b"b", Some("b")).await.unwrap();
        let got = q.pull(1, Duration::from_millis(100)).await.unwrap();
        q.ack(&got[0]).await.unwrap();
        // "b" is not acknowledged. The process stops here.
    }
    let q = EmbeddedQueue::open(dir.path(), Duration::from_secs(60)).unwrap();
    assert_eq!(q.depth().await.unwrap(), 1);
    let got = q.pull(10, Duration::from_millis(100)).await.unwrap();
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].payload, b"b");
    // Dedup ids are remembered across the restart.
    q.publish("s", b"a again", Some("a")).await.unwrap();
    assert_eq!(q.depth().await.unwrap(), 1);
}

#[tokio::test]
async fn a_torn_last_line_does_not_break_the_queue() {
    let dir = tempfile::tempdir().unwrap();
    {
        let q = EmbeddedQueue::open(dir.path(), Duration::from_secs(60)).unwrap();
        q.publish("s", b"a", None).await.unwrap();
    }
    use std::io::Write;
    let mut f = std::fs::OpenOptions::new()
        .append(true)
        .open(dir.path().join("queue.log"))
        .unwrap();
    write!(f, "{{\"t\":\"pub\",\"seq\":2,\"subj").unwrap();
    drop(f);
    let q = EmbeddedQueue::open(dir.path(), Duration::from_secs(60)).unwrap();
    assert_eq!(q.depth().await.unwrap(), 1);
    q.publish("s", b"c", None).await.unwrap();
    assert_eq!(
        q.pull(10, Duration::from_millis(100)).await.unwrap().len(),
        2
    );
    drop(q);
    // The record written after the torn line must survive the next restart.
    let q = EmbeddedQueue::open(dir.path(), Duration::from_secs(60)).unwrap();
    let payloads: Vec<Vec<u8>> = q
        .pull(10, Duration::from_millis(100))
        .await
        .unwrap()
        .into_iter()
        .map(|d| d.payload)
        .collect();
    assert_eq!(payloads, [b"a".to_vec(), b"c".to_vec()]);
}

#[tokio::test]
async fn in_memory_queue_works() {
    let q = EmbeddedQueue::in_memory();
    q.publish("s", b"x", None).await.unwrap();
    let got = q.pull(1, Duration::from_millis(50)).await.unwrap();
    q.ack(&got[0]).await.unwrap();
    assert_eq!(q.depth().await.unwrap(), 0);
}
