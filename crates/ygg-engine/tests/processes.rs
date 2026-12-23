//! Several processes on one store, one queue and one forge.

mod common;

use common::state::{assert_whole, card_of, merge_by_hand};
use common::{CANARY, TIMEOUT, World, node};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use ygg_core::NodeId;
use ygg_core::ports::{Forge, Store};
use ygg_engine::{Actor, Engine, FindOptions};

/// Another process: its own engine on the same servers.
async fn another(w: &World) -> Arc<Engine> {
    let e = Engine::new(
        w.store.clone(),
        w.flaky_queue.clone(),
        w.flaky_forge.clone(),
        w.engine.models.clone(),
        w.notices.clone(),
        w.clock.clone(),
    );
    e.start().await.unwrap();
    Arc::new(e)
}

fn knows(e: &Engine, id: &str) -> bool {
    e.loaded().tree.get(&NodeId::parse(id).unwrap()).is_some()
}

/// The first process proposes a policy and a new node, and merges both.
async fn change_policy_and_tree(w: &World) {
    let admin = World::admin();
    w.engine
        .propose_config(&admin, "settings", "find: { results: 2 }\n", "shorter")
        .await
        .unwrap();
    w.engine
        .propose_nodes(
            &admin,
            vec![node("research", None, "Research", "Studies and trials.")],
            vec![],
            "a new top level",
        )
        .await
        .unwrap();
    for _ in 0..3 {
        w.engine.run_review().await.unwrap();
    }
    assert!(knows(&w.engine, "research"));
}

#[tokio::test]
async fn a_gateway_follows_what_another_process_merges() {
    let w = World::new().await;
    let gateway = another(&w).await;
    // Nothing changed: the forge is not asked, only the store.
    w.flaky_forge.down.store(true, Ordering::SeqCst);
    assert!(!gateway.refresh().await.unwrap());
    w.flaky_forge.down.store(false, Ordering::SeqCst);

    change_policy_and_tree(&w).await;
    assert!(!knows(&gateway, "research"));
    assert_eq!(gateway.loaded().policy.settings.find.results, 5);

    // The forge is away: the old state stays, and the next call tries again.
    w.flaky_forge.down.store(true, Ordering::SeqCst);
    assert!(gateway.refresh().await.is_err());
    assert!(!knows(&gateway, "research"));
    w.flaky_forge.down.store(false, Ordering::SeqCst);
    assert!(gateway.refresh().await.unwrap());
    assert!(knows(&gateway, "research"));
    assert_eq!(gateway.loaded().policy.settings.find.results, 2);
    assert_eq!(gateway.loaded().head, w.engine.loaded().head);
    assert!(!gateway.refresh().await.unwrap());

    // A decision that one process takes in and another one merges.
    let me = Actor::member("emp-1");
    w.log(
        "emp-1",
        "payments",
        "d-1",
        "Payment timeout",
        "The payment API timeout is now 10s.",
        "Too many outages.",
    )
    .await;
    w.settle().await;
    gateway.refresh().await.unwrap();
    let found = gateway
        .find(&me, "payment API timeout", &FindOptions::default())
        .await
        .unwrap();
    assert_eq!(found.results.len(), 1, "{found:?}");
    assert!(!found.results[0].path.is_empty());
}

#[tokio::test]
async fn a_merge_bot_that_waits_or_takes_over_knows_the_newest_policy() {
    let w = World::new().await;
    // Both processes run the merge bot. Only one has the lease.
    let second = another(&w).await;
    change_policy_and_tree(&w).await;
    assert!(!knows(&second, "research"));
    let r = second.run_review().await.unwrap();
    assert!(r.merged.is_empty() && r.waiting.is_empty());
    assert!(knows(&second, "research"), "it follows while it waits");

    // The first one merges once more and stops without a word. Its lease runs
    // out. The store is in line with the main branch, but the second process
    // still has the old policy in memory.
    w.engine
        .propose_config(
            &World::admin(),
            "settings",
            "find: { results: 3 }\n",
            "a bit longer",
        )
        .await
        .unwrap();
    w.engine.run_review().await.unwrap();
    assert_eq!(second.loaded().policy.settings.find.results, 2);
    w.clock.advance(chrono::Duration::seconds(301));
    second.run_review().await.unwrap();
    assert_eq!(second.loaded().policy.settings.find.results, 3);
    assert!(
        !w.store
            .try_lease("review", "third", Duration::from_secs(1))
            .await
            .unwrap(),
        "the second process has the lease now"
    );
    assert_eq!(second.loaded().head, w.forge.head().await.unwrap().unwrap());
}

#[tokio::test]
async fn a_change_starts_from_the_newest_commit_also_after_a_merge_elsewhere() {
    let w = World::new().await;
    // Its last look at the main branch is older than the card.
    let second = another(&w).await;
    let key = w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.settle().await;
    let id = card_of(&w, &key).await.content.id;
    second
        .request_deletion(&World::admin(), &id, "privacy")
        .await
        .unwrap();
    // The change takes the card away. It does not add one.
    let open = w.store.list_prs(true).await.unwrap();
    assert_eq!(open.len(), 1);
    let info = w.forge.get_pr(&open[0].id).await.unwrap();
    assert_eq!(Some(info.base_commit), w.forge.head().await.unwrap());
    // Another merge comes first, so the deletion has to be planned again.
    w.say("slack", "t-2", "payments", CANARY).await;
    let other = w.engine.run_pipeline().await.unwrap().prs.remove(0);
    merge_by_hand(&w, &other).await;
    w.settle().await;
    assert!(w.store.get_card(&id).await.unwrap().is_none());
    assert_whole(&w).await;
}
