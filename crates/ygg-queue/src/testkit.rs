//! One test suite for every queue.

use std::sync::Arc;
use std::time::Duration;
use ygg_core::ports::Queue;

/// Run every check. The queue must be empty at the start. `redelivery` is
/// the time after which an unacknowledged message comes back.
pub async fn run_all(q: Arc<dyn Queue>, redelivery: Duration) {
    let wait = Duration::from_millis(500);
    assert!(
        q.pull(10, Duration::from_millis(50))
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(q.depth().await.unwrap(), 0);
    assert_eq!(q.redelivery(), redelivery);

    // Publish, pull in order, acknowledge.
    q.publish("ygg.events.payments", b"one", Some("id-1"))
        .await
        .unwrap();
    q.publish("ygg.events.payments", b"two", Some("id-2"))
        .await
        .unwrap();
    q.publish("ygg.events.platform", b"three", None)
        .await
        .unwrap();
    // The same dedup id again is dropped.
    q.publish("ygg.events.payments", b"one again", Some("id-1"))
        .await
        .unwrap();
    assert_eq!(q.depth().await.unwrap(), 3);

    let first = q.pull(2, wait).await.unwrap();
    assert_eq!(
        first
            .iter()
            .map(|d| d.payload.as_slice())
            .collect::<Vec<_>>(),
        [b"one".as_slice(), b"two"]
    );
    assert_eq!(first[0].subject, "ygg.events.payments");
    assert_eq!(first[0].attempt, 1);
    let rest = q.pull(10, wait).await.unwrap();
    assert_eq!(rest.len(), 1);
    assert_eq!(rest[0].payload, b"three");
    assert_eq!(rest[0].subject, "ygg.events.platform");

    // Messages in flight are not delivered twice.
    assert!(
        q.pull(10, Duration::from_millis(50))
            .await
            .unwrap()
            .is_empty()
    );
    q.ack(&first[0]).await.unwrap();
    q.ack(&first[0]).await.unwrap(); // a second ack is harmless
    q.ack(&rest[0]).await.unwrap();
    assert_eq!(q.depth().await.unwrap(), 1);

    // A nack brings the message back after the delay.
    q.nack(&first[1], Duration::from_millis(20)).await.unwrap();
    let again = q.pull(10, wait).await.unwrap();
    assert_eq!(again.len(), 1);
    assert_eq!(
        (again[0].payload.as_slice(), again[0].attempt),
        (b"two".as_slice(), 2)
    );

    // No ack at all: the message comes back after the redelivery time.
    let back = q
        .pull(10, redelivery + Duration::from_secs(2))
        .await
        .unwrap();
    assert_eq!(
        back.len(),
        1,
        "an unacknowledged message must be delivered again"
    );
    assert_eq!(
        (back[0].payload.as_slice(), back[0].attempt),
        (b"two".as_slice(), 3)
    );
    q.ack(&back[0]).await.unwrap();
    assert_eq!(q.depth().await.unwrap(), 0);

    // A worker that needs more time keeps its message.
    q.publish("ygg.events.payments", b"slow work", None)
        .await
        .unwrap();
    let slow = q.pull(1, wait).await.unwrap();
    for _ in 0..5 {
        tokio::time::sleep(redelivery / 3).await;
        q.extend(&slow[0]).await.unwrap();
    }
    assert!(
        q.pull(1, Duration::from_millis(20))
            .await
            .unwrap()
            .is_empty(),
        "a message in work must not go to another worker"
    );
    // When it stops to say so, the message comes back.
    let back = q
        .pull(1, redelivery + Duration::from_secs(2))
        .await
        .unwrap();
    assert_eq!(back.len(), 1);
    assert_eq!(
        (back[0].payload.as_slice(), back[0].attempt),
        (b"slow work".as_slice(), 2)
    );
    q.ack(&back[0]).await.unwrap();
    q.extend(&back[0]).await.unwrap(); // harmless after the ack
    assert_eq!(q.depth().await.unwrap(), 0);

    // A waiting pull wakes up when a message arrives.
    let q2 = q.clone();
    let waiter = tokio::spawn(async move { q2.pull(1, Duration::from_secs(5)).await.unwrap() });
    tokio::time::sleep(Duration::from_millis(50)).await;
    q.publish("ygg.events.payments", b"late", None)
        .await
        .unwrap();
    let got = waiter.await.unwrap();
    assert_eq!(got.len(), 1);
    q.ack(&got[0]).await.unwrap();
}
