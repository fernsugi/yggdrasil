//! Keeps what a long pass holds. With slow models a pass can take longer than
//! the queue waits for an answer, and longer than a lease lives. A background
//! task says "still at work" until the pass ends.

use crate::turn::Turn;
use crate::vectors::VECTORS;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use ygg_core::Result;
use ygg_core::ports::{Delivery, Queue, Store};

/// How long a lease lives without a renewal. When a server stops in the
/// middle of a pass, another one takes over after this time.
const LEASE: Duration = Duration::from_secs(300);

/// The same for a look at the main branch and for work on the search vectors.
/// Other servers wait for that, so they must not wait long for one that is gone.
const LOOK: Duration = Duration::from_secs(60);

/// The lease of the server that brings the store in line with the main branch.
pub(crate) const MAIN: &str = "sync";

/// Failed calls after which one round stops. The next round tries again.
const ROUND_FAILURES: usize = 3;

/// A background task that ends together with its owner.
struct Beat(JoinHandle<()>);

impl Drop for Beat {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// The messages that a pass works on. They do not go to another worker while
/// the pass runs. Answer them through this object, so that a message is never
/// kept after its answer.
pub(crate) struct InWork {
    queue: Arc<dyn Queue>,
    open: Arc<Mutex<BTreeMap<String, Delivery>>>,
    _beat: Beat,
}

impl InWork {
    /// Keep these messages from now on.
    pub fn new(queue: Arc<dyn Queue>, deliveries: &[Delivery]) -> Self {
        let open: BTreeMap<String, Delivery> = deliveries
            .iter()
            .map(|d| {
                let light = Delivery {
                    id: d.id.clone(),
                    subject: d.subject.clone(),
                    payload: Vec::new(),
                    attempt: d.attempt,
                };
                (d.id.clone(), light)
            })
            .collect();
        let open = Arc::new(Mutex::new(open));
        let beat = tokio::spawn(keep(queue.clone(), open.clone()));
        Self {
            queue,
            open,
            _beat: Beat(beat),
        }
    }

    /// The work for this message is safely done.
    pub async fn ack(&self, delivery: &Delivery) {
        self.open.lock().await.remove(&delivery.id);
        if let Err(e) = self.queue.ack(delivery).await {
            // It comes back later. Then its source is known and it is skipped.
            tracing::warn!(error = %e, "cannot acknowledge a message");
        }
    }

    /// Give this message back, to be delivered again after `delay`.
    pub async fn nack(&self, delivery: &Delivery, delay: Duration) {
        self.open.lock().await.remove(&delivery.id);
        if let Err(e) = self.queue.nack(delivery, delay).await {
            tracing::warn!(error = %e, "cannot give a message back; it returns by itself");
        }
    }
}

async fn keep(queue: Arc<dyn Queue>, open: Arc<Mutex<BTreeMap<String, Delivery>>>) {
    let every = (queue.redelivery() / 3).max(Duration::from_millis(5));
    loop {
        tokio::time::sleep(every).await;
        let ids: Vec<String> = open.lock().await.keys().cloned().collect();
        let mut failures = 0;
        for id in ids {
            // The lock covers one call. So an answer waits for one call at
            // most, and no message is kept after its answer.
            let open = open.lock().await;
            let Some(delivery) = open.get(&id) else {
                continue;
            };
            if let Err(e) = queue.extend(delivery).await {
                tracing::warn!(error = %e, "cannot tell the queue that the work goes on");
                failures += 1;
                if failures >= ROUND_FAILURES {
                    break;
                }
            }
        }
    }
}

/// A lease that stays ours while a pass runs. After the pass it is not given
/// back: it runs out by itself, so the same server normally goes on. The leases
/// that others wait for are given back.
pub(crate) struct Lease {
    turn: Arc<Turn>,
    _beat: Beat,
}

impl Lease {
    /// Take the lease. `None` when another server has it. `store` is the plain
    /// one.
    pub async fn take(
        store: Arc<dyn Store>,
        name: &'static str,
        holder: &str,
    ) -> Result<Option<Self>> {
        Self::take_for(store, name, holder, LEASE).await
    }

    /// The same for a look at the main branch.
    pub async fn take_main(store: Arc<dyn Store>, holder: &str) -> Result<Option<Self>> {
        Self::take_for(store, MAIN, holder, LOOK).await
    }

    /// The same for work on the search vectors.
    pub async fn take_vectors(store: Arc<dyn Store>, holder: &str) -> Result<Option<Self>> {
        Self::take_for(store, VECTORS, holder, LOOK).await
    }

    async fn take_for(
        store: Arc<dyn Store>,
        name: &'static str,
        holder: &str,
        time: Duration,
    ) -> Result<Option<Self>> {
        if !store.try_lease(name, holder, time).await? {
            return Ok(None);
        }
        let turn = match Turn::start(store.clone(), name).await {
            Ok(turn) => turn,
            Err(e) => {
                // Nobody works with it now, so nobody has to wait for it.
                let _ = store.try_lease(name, holder, Duration::ZERO).await;
                return Err(e);
            }
        };
        let holder = holder.to_string();
        let beat = tokio::spawn(renew(store, name, holder, time, turn.clone()));
        Ok(Some(Self {
            turn,
            _beat: Beat(beat),
        }))
    }

    /// Do the work of the pass. It can change the store and the forge only as
    /// long as no other server has taken over.
    pub async fn run<T>(&self, work: impl Future<Output = T>) -> T {
        self.turn.run(work).await
    }

    /// True when another server can have the lease by now. The pass must stop.
    pub fn lost(&self) -> bool {
        self.turn.is_over()
    }

    pub fn turn(&self) -> &Turn {
        &self.turn
    }
}

async fn renew(store: Arc<dyn Store>, name: &str, holder: String, time: Duration, turn: Arc<Turn>) {
    let mut good = Instant::now();
    loop {
        tokio::time::sleep(time / 5).await;
        let asked = Instant::now();
        match store.try_lease(name, &holder, time).await {
            Ok(true) => good = asked,
            Ok(false) => {
                tracing::warn!(name, "another server took over; this pass stops");
                break;
            }
            Err(e) => {
                tracing::warn!(name, error = %e, "cannot renew the lease");
                if good.elapsed() >= time {
                    break;
                }
            }
        }
    }
    turn.end();
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use ygg_core::ports::ManualClock;
    use ygg_queue::EmbeddedQueue;
    use ygg_store::MemoryStore;

    #[tokio::test(start_paused = true)]
    async fn messages_stay_with_the_worker_until_it_answers() {
        let q = Arc::new(EmbeddedQueue::in_memory());
        for n in 0..3 {
            q.publish("s", format!("{n}").as_bytes(), None)
                .await
                .unwrap();
        }
        let got = q.pull(10, Duration::ZERO).await.unwrap();
        assert_eq!(got.len(), 3);
        let work = InWork::new(q.clone(), &got);
        // Three times as long as the queue waits.
        tokio::time::sleep(q.redelivery() * 3).await;
        assert!(q.pull(10, Duration::ZERO).await.unwrap().is_empty());
        work.ack(&got[0]).await;
        assert_eq!(q.depth().await.unwrap(), 2);
        // A message that was given back comes at the asked time, not later.
        work.nack(&got[1], Duration::from_secs(10)).await;
        assert!(q.pull(10, Duration::ZERO).await.unwrap().is_empty());
        let back = q.pull(10, Duration::from_secs(11)).await.unwrap();
        assert_eq!(back.len(), 1);
        assert_eq!(
            (back[0].payload.as_slice(), back[0].attempt),
            (&b"1"[..], 2)
        );
        q.ack(&back[0]).await.unwrap();
        // The worker stops without an answer: the last message comes back.
        drop(work);
        let back = q.pull(10, q.redelivery() * 2).await.unwrap();
        assert_eq!(back.len(), 1);
        assert_eq!(
            (back[0].payload.as_slice(), back[0].attempt),
            (&b"2"[..], 2)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_lease_stays_with_a_long_pass_and_is_never_shared() {
        let clock = Arc::new(ManualClock::new(chrono::Utc::now()));
        let store: Arc<dyn Store> = Arc::new(MemoryStore::new(clock.clone()));
        let a = Lease::take(store.clone(), "review", "a")
            .await
            .unwrap()
            .unwrap();
        // An hour of work.
        for _ in 0..60 {
            tokio::time::sleep(Duration::from_secs(60)).await;
            clock.advance(chrono::Duration::seconds(60));
            tokio::task::yield_now().await;
            let other = Lease::take(store.clone(), "review", "b").await.unwrap();
            assert!(other.is_none());
        }
        assert!(!a.lost());
        // The first server stops. The second one takes over after a while.
        drop(a);
        clock.advance(chrono::Duration::seconds(301));
        let b = Lease::take(store.clone(), "review", "b").await.unwrap();
        assert!(b.is_some());
    }

    #[tokio::test(start_paused = true)]
    async fn a_pass_learns_that_another_server_took_over() {
        let clock = Arc::new(ManualClock::new(chrono::Utc::now()));
        let store: Arc<dyn Store> = Arc::new(MemoryStore::new(clock.clone()));
        let a = Lease::take(store.clone(), "review", "a")
            .await
            .unwrap()
            .unwrap();
        // This server slept (for example a paused machine) and lost its lease.
        clock.advance(chrono::Duration::seconds(400));
        assert!(
            store
                .try_lease("review", "b", Duration::from_secs(300))
                .await
                .unwrap()
        );
        assert!(!a.lost());
        tokio::time::sleep(Duration::from_secs(61)).await;
        assert!(a.lost());
    }

    #[tokio::test(start_paused = true)]
    async fn a_pass_that_stood_still_keeps_no_lease_from_the_others() {
        let clock = Arc::new(ManualClock::new(chrono::Utc::now()));
        let store: Arc<dyn Store> = Arc::new(MemoryStore::new(clock.clone()));
        let a = Lease::take(store.clone(), "review", "a").await.unwrap();
        let a = a.unwrap();
        clock.advance(chrono::Duration::seconds(301));
        let b = Lease::take(store.clone(), "review", "b").await.unwrap();
        assert!(b.is_some());
        // Now `a` wakes up and wants to look at the main branch.
        let look = a.run(Lease::take_main(store.clone(), "a")).await;
        assert!(matches!(look, Err(ygg_core::Error::Conflict(_))));
        let look = Lease::take_main(store.clone(), "b").await.unwrap();
        assert!(look.is_some(), "b does not wait for a");
        // It is there for a minute, and longer only while the work goes on.
        let other = Lease::take_main(store.clone(), "c").await.unwrap();
        assert!(other.is_none());
        drop(look);
        clock.advance(chrono::Duration::seconds(61));
        let other = Lease::take_main(store.clone(), "c").await.unwrap();
        assert!(other.is_some());
    }

    /// A queue whose `extend` always fails.
    struct Deaf(EmbeddedQueue, AtomicUsize);

    #[async_trait::async_trait]
    impl Queue for Deaf {
        async fn publish(&self, s: &str, p: &[u8], id: Option<&str>) -> Result<()> {
            self.0.publish(s, p, id).await
        }
        async fn pull(&self, max: usize, wait: Duration) -> Result<Vec<Delivery>> {
            self.0.pull(max, wait).await
        }
        async fn ack(&self, d: &Delivery) -> Result<()> {
            self.0.ack(d).await
        }
        async fn nack(&self, d: &Delivery, delay: Duration) -> Result<()> {
            self.0.nack(d, delay).await
        }
        async fn extend(&self, _: &Delivery) -> Result<()> {
            self.1.fetch_add(1, Ordering::SeqCst);
            Err(ygg_core::Error::external("no connection"))
        }
        fn redelivery(&self) -> Duration {
            Duration::from_secs(30)
        }
        async fn depth(&self) -> Result<u64> {
            self.0.depth().await
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_dead_queue_server_does_not_block_the_answers() {
        let q = Arc::new(Deaf(EmbeddedQueue::in_memory(), AtomicUsize::new(0)));
        for _ in 0..50 {
            q.publish("s", b"x", None).await.unwrap();
        }
        let got = q.pull(50, Duration::ZERO).await.unwrap();
        let work = InWork::new(q.clone(), &got);
        tokio::time::sleep(Duration::from_secs(25)).await;
        assert_eq!(
            q.1.load(Ordering::SeqCst),
            2 * ROUND_FAILURES,
            "two rounds, each stops early"
        );
        work.ack(&got[0]).await;
        assert_eq!(q.depth().await.unwrap(), 49);
    }
}
