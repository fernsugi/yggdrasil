use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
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

#[tokio::test]
async fn finished_messages_do_not_stay_in_the_file() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("queue.log");
    let holds = |text: &str| {
        let text = STANDARD.encode(text);
        std::fs::read_to_string(&log).unwrap().contains(&text)
    };
    let q = EmbeddedQueue::open(dir.path(), Duration::from_secs(60)).unwrap();
    q.publish("s", b"first text", None).await.unwrap();
    q.publish("s", b"second text", None).await.unwrap();
    let got = q.pull(2, Duration::ZERO).await.unwrap();
    q.ack(&got[0]).await.unwrap();
    assert!(holds("first text") && holds("second text"));

    // A start removes what is finished.
    drop(q);
    let q = EmbeddedQueue::open(dir.path(), Duration::from_secs(60)).unwrap();
    assert!(!holds("first text") && holds("second text"));

    // And nothing is left when nothing waits.
    let got = q.pull(2, Duration::ZERO).await.unwrap();
    assert_eq!(got.len(), 1);
    q.ack(&got[0]).await.unwrap();
    assert_eq!(std::fs::metadata(&log).unwrap().len(), 0);

    // The queue goes on in the same file, also after many messages.
    q.publish("s", b"it stays", None).await.unwrap();
    let old = q.pull(1, Duration::ZERO).await.unwrap().remove(0);
    for _ in 0..1000 {
        q.publish("s", b"many", None).await.unwrap();
        let got = q.pull(1, Duration::ZERO).await.unwrap().remove(0);
        q.ack(&got).await.unwrap();
    }
    assert!(holds("it stays") && !holds("many"));
    q.publish("s", b"the last one", None).await.unwrap();
    drop(q);
    let q = EmbeddedQueue::open(dir.path(), Duration::from_secs(60)).unwrap();
    let texts: Vec<_> = q.pull(9, Duration::ZERO).await.unwrap();
    let texts: Vec<_> = texts.into_iter().map(|d| d.payload).collect();
    assert_eq!(texts, [old.payload, b"the last one".to_vec()]);
}

#[tokio::test]
async fn a_damaged_line_costs_only_itself() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("queue.log");
    let q = EmbeddedQueue::open(dir.path(), Duration::from_secs(60)).unwrap();
    for text in ["one", "two", "three"] {
        q.publish("s", text.as_bytes(), None).await.unwrap();
    }
    drop(q);
    let text = std::fs::read_to_string(&log).unwrap();
    std::fs::write(&log, text.replacen("\"seq\":2", "\"seq\":?", 1)).unwrap();
    let q = EmbeddedQueue::open(dir.path(), Duration::from_secs(60)).unwrap();
    let got = q.pull(9, Duration::ZERO).await.unwrap();
    let texts: Vec<_> = got.iter().map(|d| d.payload.as_slice()).collect();
    assert_eq!(texts, [&b"one"[..], b"three"]);
    q.ack(&got[0]).await.unwrap();
    q.ack(&got[1]).await.unwrap();
    q.publish("s", b"four", None).await.unwrap();
    assert_eq!(q.depth().await.unwrap(), 1);
}
