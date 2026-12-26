//! Several processes on one store, one queue and one forge.

mod common;

use common::state::{assert_whole, finish, merge_by_hand};
use common::{
    CANARY, NEWER, Setup, SlowWriter, TIMEOUT, World, card, card_of, carded, deliver_again, doc,
    node, reviewers, seed, sources,
};
use futures::FutureExt as _;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use ygg_core::NodeId;
use ygg_core::ports::{Forge, PrState, Store};
use ygg_core::tree::Tree;
use ygg_engine::{Actor, Engine, FindOptions};
use ygg_models::BaselineWriter;

/// It disagrees with `TIMEOUT` when another team says it.
const OTHER_TEAM: &str = "We decided the payment API timeout is 60s.";

/// Another process: its own engine on the same servers. Its models answer at
/// once.
async fn another(w: &World) -> Arc<Engine> {
    let mut models = w.engine.models.clone();
    models.writer = Arc::new(BaselineWriter);
    for reviewer in models.reviewers.values_mut() {
        reviewer.writer = Arc::new(BaselineWriter);
    }
    let e = Engine::new(
        w.store.clone(),
        w.flaky_queue.clone(),
        w.flaky_forge.clone(),
        models,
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

/// Many people work with a gateway that must read the new policy, and the forge
/// answers nothing.
#[tokio::test]
async fn callers_do_not_wait_one_after_the_other_for_a_forge_that_is_away() {
    let w = World::new().await;
    let gateway = another(&w).await;
    change_policy_and_tree(&w).await;
    w.flaky_forge.silent.store(400, Ordering::SeqCst);
    let start = Instant::now();
    let calls = (0..20).map(|_| gateway.refresh());
    for done in futures::future::join_all(calls).await {
        let e = done.unwrap_err();
        assert!(e.to_string().contains("timed out"), "{e}");
    }
    let took = start.elapsed();
    assert!(took < Duration::from_secs(3), "{took:?}");
    // An old error stops nobody: the next call asks again.
    assert!(gateway.refresh().await.is_err());
    w.flaky_forge.silent.store(0, Ordering::SeqCst);
    assert!(gateway.refresh().await.unwrap());
    assert!(knows(&gateway, "research"));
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

/// The file of the policy is noted as known, but this process never read it.
#[tokio::test]
async fn a_new_policy_counts_after_a_sync_that_stopped_before_its_end() {
    for takes_over in [true, false] {
        let mut w = World::new().await;
        let faults = w.with_outages().await;
        let second = another(&w).await;
        let admin = World::admin();
        let short = "find: { results: 2 }\n";
        let proposed = w
            .engine
            .propose_config(&admin, "settings", short, "shorter");
        proposed.await.unwrap();
        // The store goes away right before the note of the new commit.
        faults.lose("kv_put \"sync\"");
        let _ = w.engine.run_review().await;
        faults.clear();
        assert_ne!(
            w.engine.synced().await.unwrap(),
            w.forge.head().await.unwrap()
        );

        let next = if takes_over {
            w.engine.release_leases().await;
            &second
        } else {
            // A tool call comes before the next pass.
            w.engine.refresh().await.unwrap();
            &w.engine
        };
        next.run_review().await.unwrap();
        assert_eq!(next.loaded().head, w.forge.head().await.unwrap().unwrap());
        assert_eq!(next.loaded().policy.settings.find.results, 2);
    }
}

/// Another process starts or reads the tree while this one brings it in line.
#[tokio::test]
async fn the_tree_is_whole_at_every_moment_of_a_sync() {
    let mut nodes = seed();
    // Upkeep groups the many nodes below this one.
    for i in 0..18 {
        let topic = ["database storage", "frontend browser"][i % 2];
        let mut n = node(&format!("sub-{i}"), Some("engineering"), topic, topic);
        n.fixed = false;
        nodes.push(n);
    }
    for (id, parent) in [("a", "finance"), ("b", "a"), ("c", "b"), ("d", "people")] {
        nodes.push(node(id, Some(parent), id, "Budget and invoices."));
    }
    nodes.push(node("e", Some("d"), "e", "Hiring."));
    let mut w = World::with(Setup {
        nodes: Some(nodes),
        ..Default::default()
    })
    .await;
    let faults = w.with_outages().await;
    let broken = Arc::new(Mutex::new(Vec::new()));
    let (store, found) = (w.store.clone(), broken.clone());
    faults.set(move |call| {
        let nodes = store.nodes().now_or_never().unwrap().unwrap();
        if let Err(e) = Tree::build(nodes) {
            found.lock().unwrap().push(format!("{e}, before {call}"));
        }
        None
    });

    w.engine.run_upkeep().await.unwrap();
    w.settle().await;
    let tree = &w.engine.loaded().tree;
    let engineering = NodeId::parse("engineering").unwrap();
    assert_eq!(tree.child_nodes(Some(&engineering)).len(), 2);
    // People turn one branch around, and take a level out of another one.
    let changed = [("c", "finance"), ("a", "c"), ("e", "people")];
    let changed = changed.map(|(id, parent)| node(id, Some(parent), id, "Budget."));
    let gone = vec![NodeId::parse("d").unwrap()];
    let admin = World::admin();
    let proposed = w
        .engine
        .propose_nodes(&admin, changed.to_vec(), gone, "better");
    proposed.await.unwrap();
    w.settle().await;
    let tree = &w.engine.loaded().tree;
    let path = tree.path_titles(&NodeId::parse("b").unwrap());
    assert_eq!(path, ["Finance", "c", "a", "b"]);
    assert_eq!(*broken.lock().unwrap(), Vec::<String>::new());
    assert_whole(&w).await;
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

#[tokio::test]
async fn one_process_at_a_time_brings_the_store_in_line() {
    let w = World::new().await;
    let second = another(&w).await;
    let old = w.engine.loaded().head.clone();
    w.engine
        .propose_config(
            &World::admin(),
            "settings",
            "find: { results: 2 }\n",
            "shorter",
        )
        .await
        .unwrap();
    let pr = w.forge.open_prs().await.unwrap().remove(0);
    merge_by_hand(&w, &pr.id).await;
    let new = w.forge.head().await.unwrap().unwrap();
    assert_ne!(old, new);

    // A third process is at it.
    let minute = Duration::from_secs(60);
    assert!(w.store.try_lease("sync", "third", minute).await.unwrap());
    // One that starts does not wait. It has the state of before.
    let started = another(&w).await;
    assert_eq!(started.loaded().head, old);
    // The merge bot and a job wait. Nobody waits for them.
    let job = tokio::spawn(async move { second.sync_all().await });
    let engine = w.engine.clone();
    let bot = tokio::spawn(async move { engine.run_review().await });
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!job.is_finished() && !bot.is_finished());
    assert!(!w.engine.refresh().await.unwrap());
    assert_eq!(w.engine.synced().await.unwrap(), Some(old));

    let none = Duration::ZERO;
    assert!(w.store.try_lease("sync", "third", none).await.unwrap());
    assert_eq!(job.await.unwrap().unwrap().missing, []);
    bot.await.unwrap().unwrap();
    assert_eq!(w.engine.synced().await.unwrap(), Some(new.clone()));
    assert_eq!(w.engine.loaded().policy.settings.find.results, 2);
    assert!(started.refresh().await.unwrap());
    assert_eq!(started.loaded().head, new);
    // Both gave it back.
    assert!(w.store.try_lease("sync", "third", minute).await.unwrap());
}

#[tokio::test(start_paused = true)]
async fn nobody_waits_forever_for_another_process() {
    let w = World::new().await;
    let day = Duration::from_secs(24 * 3600);
    assert!(w.store.try_lease("sync", "other", day).await.unwrap());
    let start = tokio::time::Instant::now();
    let error = w.engine.sync().await.unwrap_err();
    assert!(error.to_string().contains("another server"), "{error}");
    assert_eq!(start.elapsed().as_secs(), 600);
    // The lease of a process that is gone runs out.
    w.clock.advance(chrono::Duration::days(2));
    w.engine.sync().await.unwrap();
}

// ---- a process that stands still for some time

#[tokio::test]
async fn a_merge_bot_that_stood_still_changes_nothing() {
    let main = SlowWriter::gated();
    let w = World::with(Setup {
        reviewers: Some(reviewers(main.clone())),
        ..Default::default()
    })
    .await;
    let key = w.say("slack", "t-1", "payments", TIMEOUT).await;
    let pr = w.engine.run_pipeline().await.unwrap().prs.remove(0);
    let engine = w.engine.clone();
    let first = tokio::spawn(async move { engine.run_review().await });
    main.busy(1).await;
    // Its machine stands still, so its lease runs out. Another process goes on.
    w.clock.advance(chrono::Duration::minutes(6));
    let second = another(&w).await;
    assert_eq!(second.run_review().await.unwrap().merged, [pr.clone()]);
    let merged = w.store.get_pr(&pr).await.unwrap().unwrap();
    assert_eq!(merged.state, PrState::Merged);
    w.say("slack", "t-2", "payments", NEWER).await;
    second.run_pipeline().await.unwrap();
    assert_eq!(second.run_review().await.unwrap().merged.len(), 1);

    // It wakes up and still has the old state in its hands.
    main.open_gate();
    let report = first.await.unwrap().unwrap();
    assert!(report.merged.is_empty() && report.rejected.is_empty());
    assert_eq!(w.store.get_pr(&pr).await.unwrap().unwrap(), merged);
    assert!(!card_of(&w, &key).await.pointer.counts());
    // Its next pass works again.
    w.clock.advance(chrono::Duration::minutes(6));
    w.say("slack", "t-3", "payments", CANARY).await;
    w.settle().await;
    assert!(card_of(&w, "slack:t-3").await.pointer.counts());
    assert_whole(&w).await;
}

#[tokio::test]
async fn a_slow_plan_takes_back_nothing_that_merged() {
    // The first one replaces the card, so it is planned again. The second one
    // disagrees with it, and that fits to the new state of the card too.
    for (team, text, failed) in [("payments", NEWER, 2), ("platform", OTHER_TEAM, 0)] {
        let slow = SlowWriter::gated_for("canary");
        let w = World::with(Setup {
            writer: Some(slow.clone()),
            ..Default::default()
        })
        .await;
        let second = another(&w).await;
        w.say("slack", "t-1", "payments", TIMEOUT).await;
        second.run_pipeline().await.unwrap();
        second.run_review().await.unwrap();
        let old = card_of(&w, "slack:t-1").await.content.id;
        let link = w.event("github", "7", "payments", TIMEOUT);

        // The models read the first event at once. For the second one of the
        // batch they need long.
        w.say("slack", "t-2", team, text).await;
        w.clock.advance(chrono::Duration::minutes(1));
        w.say("slack", "t-3", team, CANARY).await;
        let engine = w.engine.clone();
        let first = tokio::spawn(async move { engine.run_pipeline().await.unwrap() });
        while w.staged().await.is_empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        // The card gets another source meanwhile.
        deliver_again(&w, &link).await;
        second.run_pipeline().await.unwrap();
        assert_eq!(second.run_review().await.unwrap().merged.len(), 1);
        slow.open_gate();
        assert_eq!(first.await.unwrap().failed, failed, "{team}");
        second.release_leases().await;
        finish(&w).await;
        let old = card(&w, &old).await.unwrap();
        assert_eq!(sources(&old), ["github:7", "slack:t-1"], "{team}");
        let new = card_of(&w, "slack:t-2").await.pointer;
        if team == "payments" {
            assert_eq!(old.pointer.superseded_by, Some(new.id));
        } else {
            assert_eq!(old.pointer.conflicts_with, [new.id]);
        }
        assert_whole(&w).await;
    }
}

#[tokio::test]
async fn an_event_that_another_process_finished_gets_no_second_pull_request() {
    let slow = SlowWriter::gated();
    let w = World::with(Setup {
        writer: Some(slow.clone()),
        ..Default::default()
    })
    .await;
    let second = another(&w).await;
    let event = w.event("slack", "t-1", "payments", TIMEOUT);
    deliver_again(&w, &event).await;
    let engine = w.engine.clone();
    let first = tokio::spawn(async move { engine.run_pipeline().await.unwrap() });
    slow.busy(1).await;
    // The queue waited too long and gives the event to another process.
    deliver_again(&w, &event).await;
    let pr = second.run_pipeline().await.unwrap().prs.remove(0);
    slow.open_gate();
    let report = first.await.unwrap();
    assert_eq!((report.prs.len(), report.skipped), (0, 1));
    assert_eq!(carded(&w, "slack:t-1").await.1, Some(pr));
    finish(&w).await;
    assert_eq!(w.store.list_prs(false).await.unwrap().len(), 1);
    assert!(doc(&w, "slack:t-1").await.event.is_some());
    assert_whole(&w).await;
}
