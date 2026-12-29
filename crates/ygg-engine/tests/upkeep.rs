//! What upkeep does when the models cannot read a text, when people refuse its
//! changes, and when a card is hidden or deleted while it works.

mod common;

use async_trait::async_trait;
use common::state::{self, assert_whole};
use common::*;
use futures::future::BoxFuture;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use ygg_core::card::{CardContent, CardStatus, Draft, DraftStatus};
use ygg_core::event::Event;
use ygg_core::ids::CardId;
use ygg_core::ports::{
    Brief, Comparison, Forge, PrKind, PrRecord, PrState, Relation, Store, Verdict, Writer,
};
use ygg_core::repo::{CardsFile, FileChange, Op};
use ygg_core::tree::node_file;
use ygg_core::{Error, Result};
use ygg_models::BaselineWriter;

const INVOICES: &str = "We agreed to pay vendor invoices within 30 days.";
const INVOICES_AGAIN: &str = "FYI we agreed to pay vendor invoices within 30 days.";

/// The baseline writer. Its summaries tell everything that it reads.
#[derive(Default)]
struct Scribe {
    /// Every two cards are different.
    blind: AtomicBool,
    /// No answer about a text with this word.
    fails: Mutex<BTreeMap<&'static str, fn() -> Error>>,
    /// The texts of each question about a node or about two cards.
    asked: Mutex<Vec<String>>,
    /// This happens while it writes the next text of a node.
    meanwhile: Mutex<Option<BoxFuture<'static, ()>>>,
    /// Its titles end with a space.
    untidy: AtomicBool,
}

fn unusable() -> Error {
    Error::invalid("no usable answer")
}

fn away() -> Error {
    Error::external("the model does not answer")
}

impl Scribe {
    fn fail(&self, word: &'static str, error: fn() -> Error) {
        self.fails.lock().unwrap().insert(word, error);
    }

    fn answer(&self, text: String) -> Result<()> {
        let fails = self.fails.lock().unwrap();
        let fails = fails.iter().find(|(word, _)| text.contains(**word));
        self.asked.lock().unwrap().push(text.clone());
        fails.map_or(Ok(()), |(_, error)| Err(error()))
    }

    /// How often it was asked about a text with this word.
    fn count(&self, word: &str) -> usize {
        let asked = self.asked.lock().unwrap();
        asked.iter().filter(|text| text.contains(word)).count()
    }
}

#[async_trait]
impl Writer for Scribe {
    fn id(&self) -> String {
        "test/scribe".into()
    }
    fn prompt_version(&self) -> String {
        "test-1".into()
    }
    async fn extract(&self, event: &Event) -> Result<Vec<Draft>> {
        BaselineWriter.extract(event).await
    }
    async fn compare(&self, old: &CardContent, new: &CardContent) -> Result<Comparison> {
        if self.blind.load(Ordering::SeqCst) {
            return Ok(Comparison {
                relation: Relation::Different,
                ..BaselineWriter.compare(old, new).await?
            });
        }
        self.answer(format!("{} / {}", old.what, new.what))?;
        BaselineWriter.compare(old, new).await
    }
    async fn verify(
        &self,
        card: &CardContent,
        status: DraftStatus,
        sources: &[Event],
    ) -> Result<Verdict> {
        BaselineWriter.verify(card, status, sources).await
    }
    async fn check_orders(
        &self,
        card: &CardContent,
        status: DraftStatus,
        sources: &[Event],
        marked: bool,
    ) -> Result<Verdict> {
        BaselineWriter
            .check_orders(card, status, sources, marked)
            .await
    }
    async fn check_text(&self, text: &Brief, marked: bool) -> Result<Verdict> {
        BaselineWriter.check_text(text, marked).await
    }
    async fn summarize(&self, title: Option<&str>, below: &[Brief], max: usize) -> Result<Brief> {
        let all = below.iter().map(|b| format!("{} {}", b.title, b.summary));
        let all: Vec<String> = all.collect();
        self.answer(all.join("; "))?;
        let meanwhile = self.meanwhile.lock().unwrap().take();
        if let Some(meanwhile) = meanwhile {
            meanwhile.await;
        }
        let all = all.into_iter().map(|title| Brief {
            title,
            summary: String::new(),
        });
        let all: Vec<Brief> = all.collect();
        let mut brief = BaselineWriter.summarize(title, &all, max).await?;
        if self.untidy.load(Ordering::SeqCst) {
            brief.title.push(' ');
        }
        Ok(brief)
    }
    async fn review_change(&self, _: &str) -> Result<Verdict> {
        Ok(Verdict::ok())
    }
}

/// A person must approve everything that changes a merged card or the tree.
fn people_decide() -> Setup {
    Setup::default().levels(&levels(&[("L1", "approve: [ai:main, human:leads]")]))
}

async fn world(setup: Setup) -> (World, Arc<Scribe>) {
    let scribe = Arc::new(Scribe::default());
    let writer = Some(scribe.clone() as Arc<dyn Writer>);
    (World::with(Setup { writer, ..setup }).await, scribe)
}

/// Engineering has one node for its cards, and upkeep writes its text.
fn with_a_free_node(setup: Setup) -> Setup {
    let mut nodes = seed();
    let summary = "APIs, services, payment timeouts, gateways and deploys.";
    let mut apis = node("eng-apis", Some("engineering"), "APIs", summary);
    apis.fixed = false;
    nodes.push(apis);
    Setup {
        nodes: Some(nodes),
        ..setup
    }
}

/// Two small nodes that upkeep can join, and one with a text of its own.
fn with_small_nodes(setup: Setup) -> Setup {
    let mut nodes = seed();
    let apis = "APIs, services, payment timeouts, gateways and deploys.";
    for (id, above, title, summary) in [
        ("eng-apis", "engineering", "APIs", apis),
        ("eng-ops", "engineering", "Incidents", "The incident log."),
        ("fin-bills", "finance", "Bills", "Vendor invoices."),
    ] {
        let mut node = node(id, Some(above), title, summary);
        node.fixed = false;
        nodes.push(node);
    }
    Setup {
        nodes: Some(nodes),
        ..setup
    }
}

/// A summary can name every card of a large node.
fn long_summaries() -> Setup {
    Setup::default().settings("tree: { summary_max_tokens: 2000 }")
}

/// Many things changed in this node.
async fn stir(w: &World, node: &str) {
    let count = serde_json::json!(9);
    w.store.kv_put("dirty", node, count).await.unwrap();
}

async fn hours(w: &World, n: i64) {
    w.clock.advance(chrono::Duration::hours(n));
}

/// What became of this pull request, also when it goes on in others.
async fn end_of(w: &World, pr: &str) -> PrRecord {
    let mut record = w.store.get_pr(pr).await.unwrap().unwrap();
    while let Some(new) = record.replaced_by {
        record = w.store.get_pr(&new).await.unwrap().unwrap();
    }
    record
}

/// The open pull requests with this kind of title.
async fn open(w: &World, title: &str) -> Vec<PrRecord> {
    let mut open = w.store.list_prs(true).await.unwrap();
    open.retain(|r| r.title.starts_with(title));
    open
}

/// The only open pull request with this kind of title gets a no from a person.
async fn refuse(w: &World, title: &str) {
    let mut found = open(w, title).await;
    assert_eq!(found.len(), 1, "{title}");
    w.engine.run_review().await.unwrap();
    let (pr, lead) = (found.remove(0).id, lead());
    let no = w.engine.approve_change(&lead, &pr, false, "keep it").await;
    no.unwrap();
    w.engine.run_review().await.unwrap();
    let record = w.store.get_pr(&pr).await.unwrap().unwrap();
    assert_eq!(record.state, PrState::Closed);
}

/// Somebody hides a card of engineering in the forge.
async fn hide_by_hand(w: &World, card: &CardId) {
    let hide = |file: &mut CardsFile| {
        let mut line = file.get(card).unwrap().clone();
        line.status = CardStatus::Quarantined;
        file.put(line);
    };
    let change = state::edit_cards(w, &nid("engineering"), hide).await;
    let pr = state::open_by_hand(w, "hide", vec![change]).await;
    state::merge_by_hand(w, &pr).await;
}

/// Everything that the nodes of the tree say.
fn tree_text(w: &World) -> String {
    let l = w.engine.loaded();
    let nodes = l.tree.iter().map(|n| format!("{}: {}", n.title, n.summary));
    nodes.collect::<Vec<_>>().join("\n")
}

/// 18 cards about two topics in one leaf. That is too many.
async fn a_leaf_that_is_too_large(w: &World) -> Vec<CardId> {
    for i in 0..9 {
        let (db, fe) = (format!("db-{i}"), format!("fe-{i}"));
        let storage = topic_card(i, "database storage");
        w.say("slack", &db, "platform", &storage).await;
        let browser = topic_card(i + 9, "frontend browser");
        w.say("slack", &fe, "platform", &browser).await;
    }
    w.settle().await;
    let cards = w.store.cards_in_node(&nid("engineering")).await.unwrap();
    assert_eq!(cards.len(), 18);
    let mut ids = Vec::new();
    for i in 0..9 {
        ids.push(card_of(w, &format!("slack:db-{i}")).await.content.id);
    }
    ids
}

// ---- a text that the models cannot read

#[tokio::test]
async fn one_text_that_no_model_can_read_does_not_stop_the_other_jobs() {
    for (error, stops) in [(unusable as fn() -> Error, false), (away, true)] {
        let (w, scribe) = world(with_a_free_node(Setup::default())).await;
        let idea = "Maybe we should move the canary releases to another region.";
        w.say("slack", "t-1", "payments", idea).await;
        w.settle().await;
        let id = card_of(&w, "slack:t-1").await.content.id;
        let status = async || card(&w, &id).await.unwrap().pointer.status;
        assert_eq!(status().await, CardStatus::Proposed);
        hours(&w, 24 * 365).await;
        stir(&w, "eng-apis").await;
        scribe.fail("canary", error);
        // The caller hears of it when all models can be away.
        assert_eq!(w.engine.run_upkeep().await.is_err(), stops);
        assert_eq!(scribe.count("canary"), 1);
        w.settle().await;
        assert_eq!(status().await, CardStatus::Superseded, "its day is over");
    }
}

#[tokio::test]
async fn a_text_that_no_model_can_read_is_tried_less_and_less() {
    let (w, scribe) = world(with_a_free_node(Setup::default())).await;
    w.say("slack", "t-1", "payments", CANARY).await;
    w.settle().await;
    stir(&w, "eng-apis").await;
    scribe.fail("canary", unusable);
    let mut tries = Vec::new();
    for hour in 0..24 * 7 {
        let before = scribe.count("canary");
        w.engine.run_upkeep().await.unwrap();
        if scribe.count("canary") > before {
            tries.push(hour);
        }
        hours(&w, 1).await;
    }
    assert_eq!(tries, [0, 1, 2, 4, 8, 16, 32, 56, 80, 104, 128, 152]);
    // It can again.
    scribe.fails.lock().unwrap().clear();
    hours(&w, 24).await;
    w.engine.run_upkeep().await.unwrap();
    w.settle().await;
    assert!(tree_text(&w).contains("canary"), "{}", tree_text(&w));
    assert_eq!(w.store.kv_list("left").await.unwrap(), []);
}

/// The texts of a node and of the one above tell about a card that is deleted
/// now. The model cannot write the first text. The second one is made from it,
/// so it waits too: until then it would tell the same again.
#[tokio::test]
async fn a_text_waits_for_the_one_below_it() {
    let ids = ["eng-apis-live", "eng-apis"];
    let mut nodes = seed();
    for (id, parent) in [("eng-apis", "engineering"), ("eng-apis-live", "eng-apis")] {
        let summary = "APIs, services, payment timeouts, gateways and deploys.";
        let mut n = node(id, Some(parent), "APIs", summary);
        n.fixed = false;
        nodes.push(n);
    }
    let (w, scribe) = world(Setup {
        nodes: Some(nodes),
        ..Setup::default().settings("tree: { min_children: 1 }\n")
    })
    .await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.say("slack", "t-2", "payments", CANARY).await;
    w.settle().await;
    for _ in 0..2 {
        for id in ids {
            stir(&w, id).await;
        }
        w.engine.run_upkeep().await.unwrap();
        w.settle().await;
    }
    for id in ids.map(nid) {
        let l = w.engine.loaded();
        let summary = &l.tree.get(&id).unwrap().summary;
        assert!(summary.contains("canary"), "{id}: {summary}");
    }
    let gone = card_of(&w, "slack:t-2").await.content.id;
    let admin = World::admin();
    let ask = w.engine.request_deletion(&admin, &gone, "wrong");
    ask.await.unwrap();
    w.settle().await;
    scribe.fail("timeout", unusable);
    let before = scribe.count("timeout");
    w.engine.run_upkeep().await.unwrap();
    assert_eq!(scribe.count("timeout"), before + 1);
    scribe.fails.lock().unwrap().clear();
    hours(&w, 24).await;
    w.engine.run_upkeep().await.unwrap();
    w.settle().await;
    let text = tree_text(&w);
    assert!(!text.contains("canary"), "{text}");
}

#[tokio::test]
async fn two_cards_that_no_model_can_compare_do_not_stop_the_sweep() {
    for (error, stops) in [(unusable as fn() -> Error, false), (away, true)] {
        let (w, scribe) = world(Setup::default()).await;
        scribe.blind.store(true, Ordering::SeqCst);
        let texts = [TIMEOUT, AGAIN, INVOICES, INVOICES_AGAIN];
        for (i, text) in texts.into_iter().enumerate() {
            let team = ["payments", "finance"][i / 2];
            w.say("slack", &format!("t-{i}"), team, text).await;
            w.settle().await;
            hours(&w, 1).await;
        }
        scribe.blind.store(false, Ordering::SeqCst);
        scribe.fail("timeout", error);
        assert_eq!(w.engine.run_upkeep().await.is_err(), stops);
        if stops {
            // The next pass leaves out the two cards for some time.
            w.engine.run_upkeep().await.unwrap();
        }
        assert_eq!(scribe.count("timeout"), 1);
        w.settle().await;
        let dup = card_of(&w, "slack:t-3").await.pointer;
        assert_eq!(dup.note.as_deref(), Some("merged-duplicate"));
        let other = card_of(&w, "slack:t-1").await.pointer;
        assert_eq!(other.status, CardStatus::Active);
        // They are compared as soon as a model can do it.
        scribe.fails.lock().unwrap().clear();
        hours(&w, 1).await;
        for _ in 0..3 {
            w.engine.run_upkeep().await.unwrap();
            w.settle().await;
        }
        let other = card_of(&w, "slack:t-1").await.pointer;
        assert_eq!(other.note.as_deref(), Some("merged-duplicate"));
        assert_whole(&w).await;
    }
}

// ---- a card that is hidden or deleted

/// Far too many cards came into one leaf at once. The split must not make a
/// level that is too wide itself.
#[tokio::test]
async fn a_split_makes_no_level_that_is_too_wide() {
    let narrow = "tree: { max_children: 4, min_children: 2 }";
    let (w, _) = world(Setup::default().settings(narrow)).await;
    a_leaf_that_is_too_large(&w).await;
    let mut most = Vec::new();
    for _ in 0..4 {
        w.engine.run_upkeep().await.unwrap();
        w.settle().await;
        let tree = &w.engine.loaded().tree;
        let children = tree.iter().map(|n| tree.children(Some(&n.id)).count());
        most.push(children.max().unwrap());
        assert_whole(&w).await;
    }
    assert_eq!(most[0], 4, "{most:?}");
    assert!(most.iter().all(|&n| n <= 4), "{most:?}");
    // In the end no leaf holds too many cards either.
    let l = w.engine.loaded();
    for leaf in l.tree.iter().filter(|n| l.tree.is_leaf(&n.id)) {
        let cards = w.store.cards_in_node(&leaf.id).await.unwrap().len();
        assert!(cards <= 4, "{cards} cards in {}", leaf.title);
    }
}

/// Somebody moves a card by hand to the node above a leaf that is too large. It
/// goes down first. Divided in the same change, the leaf could not take it.
#[tokio::test]
async fn a_card_goes_down_before_the_leaf_below_it_is_divided() {
    let (w, _) = world(with_a_free_node(Setup::default())).await;
    for i in 0..9 {
        let (db, fe) = (format!("db-{i}"), format!("fe-{i}"));
        let storage = topic_card(i, "database storage");
        w.say("slack", &db, "platform", &storage).await;
        let browser = topic_card(i + 9, "frontend browser");
        w.say("slack", &fe, "platform", &browser).await;
    }
    w.settle().await;
    let (above, leaf) = (nid("engineering"), nid("eng-apis"));
    let card = card_of(&w, "slack:db-0").await.content.id;
    let mut line = None;
    let take = state::edit_cards(&w, &leaf, |file| line = file.take(&card)).await;
    let put = state::edit_cards(&w, &above, |file| file.put(line.unwrap())).await;
    let pr = state::open_by_hand(&w, "up", vec![take, put]).await;
    state::merge_by_hand(&w, &pr).await;
    w.settle().await;
    let count = async |node| w.store.cards_in_node(node).await.unwrap().len();
    assert_eq!([count(&above).await, count(&leaf).await], [1, 17]);

    w.engine.run_upkeep().await.unwrap();
    w.settle().await;
    assert_eq!([count(&above).await, count(&leaf).await], [0, 18]);
    assert_whole(&w).await;
    w.engine.run_upkeep().await.unwrap();
    w.settle().await;
    assert_eq!([count(&above).await, count(&leaf).await], [0, 0]);
    assert_whole(&w).await;
}

#[tokio::test]
async fn a_split_does_not_tell_about_a_hidden_card() {
    for merged in [true, false] {
        let (w, scribe) = world(long_summaries()).await;
        let cards = a_leaf_that_is_too_large(&w).await;
        let admin = World::admin();
        let hidden = w.engine.quarantine(&admin, &cards[0], "check it").await;
        hidden.unwrap();
        if merged {
            w.settle().await;
        }
        w.engine.run_upkeep().await.unwrap();
        w.settle().await;
        let l = w.engine.loaded();
        assert_eq!(l.tree.child_nodes(Some(&nid("engineering"))).len(), 2);
        assert_eq!((scribe.count(WORDS[0]), scribe.count(WORDS[6])), (0, 1));
        let text = tree_text(&w);
        assert!(
            !text.contains(WORDS[0]) && text.contains(WORDS[6]),
            "{text}"
        );
        let on_main = card(&w, &cards[0]).await.unwrap();
        assert_eq!(on_main.pointer.status, CardStatus::Quarantined);
        assert_whole(&w).await;
    }
}

#[tokio::test]
async fn a_summary_that_tells_about_a_card_changes_when_it_is_hidden() {
    let (w, _) = world(with_a_free_node(Setup::default())).await;
    w.say("slack", "t-1", "payments", CANARY).await;
    w.say("slack", "t-2", "payments", TIMEOUT).await;
    w.settle().await;
    stir(&w, "eng-apis").await;
    w.engine.run_upkeep().await.unwrap();
    w.settle().await;
    assert!(tree_text(&w).contains("canary"));
    let id = card_of(&w, "slack:t-1").await.content.id;
    let hidden = w.engine.quarantine(&World::admin(), &id, "check it").await;
    hidden.unwrap();
    w.settle().await;
    w.engine.run_upkeep().await.unwrap();
    w.settle().await;
    let text = tree_text(&w);
    assert!(
        !text.contains("canary") && text.contains("timeout"),
        "{text}"
    );
}

/// The tree holds a tidy form of what a model writes. A text that has this form
/// already is no change, also when the model writes it in another one.
#[tokio::test]
async fn a_text_that_is_the_same_in_its_tidy_form_is_no_change() {
    let (w, scribe) = world(with_a_free_node(Setup::default())).await;
    scribe.untidy.store(true, Ordering::SeqCst);
    w.say("slack", "t-1", "payments", CANARY).await;
    w.settle().await;
    // Something happened that the old text can tell about.
    let much = serde_json::json!(u32::MAX);
    for _ in 0..2 {
        w.store
            .kv_put("dirty", "eng-apis", much.clone())
            .await
            .unwrap();
        for _ in 0..3 {
            w.engine.run_upkeep().await.unwrap();
            w.settle().await;
            hours(&w, 1).await;
        }
    }
    assert!(tree_text(&w).contains("canary"));
    let mut made = w.store.list_prs(false).await.unwrap();
    made.retain(|r| r.kind == PrKind::Upkeep);
    assert_eq!(
        made.len(),
        1,
        "{:?}",
        made.iter().map(|r| &r.title).collect::<Vec<_>>()
    );
    assert!(w.store.kv_list("dirty").await.unwrap().is_empty());
}

/// Upkeep gives the cards of a leaf to the writer model. While the model
/// thinks, a card is deleted, or somebody hides it.
#[tokio::test]
async fn a_split_does_not_tell_about_a_card_that_goes_in_the_meantime() {
    for delete in [true, false] {
        let (w, scribe) = world(long_summaries()).await;
        let cards = a_leaf_that_is_too_large(&w).await;
        let (engine, id) = (w.engine.clone(), cards[0].clone());
        let goes = async move {
            let admin = World::admin();
            if delete {
                let gone = engine.request_deletion(&admin, &id, "privacy request");
                gone.await.unwrap();
                engine.run_review().await.unwrap();
            } else {
                engine.quarantine(&admin, &id, "check it").await.unwrap();
            }
        };
        *scribe.meanwhile.lock().unwrap() = Some(Box::pin(goes));
        let _ = w.engine.run_upkeep().await;
        assert!(scribe.meanwhile.lock().unwrap().is_none());
        assert_eq!(scribe.count(WORDS[0]), 1, "the model has read it");
        w.settle().await;
        assert!(!tree_text(&w).contains(WORDS[0]), "{}", tree_text(&w));
        hours(&w, 1).await;
        w.engine.run_upkeep().await.unwrap();
        w.settle().await;
        assert!(!tree_text(&w).contains(WORDS[0]), "{}", tree_text(&w));
        let l = w.engine.loaded();
        assert_eq!(l.tree.child_nodes(Some(&nid("engineering"))).len(), 2);
        assert_whole(&w).await;
    }
}

/// A node is gone, but it still has a card. So upkeep brings it back, and the card above it goes
/// along. While the model writes about both, somebody hides this one.
#[tokio::test]
async fn a_node_that_comes_back_does_not_tell_about_a_card_that_goes_in_the_meantime() {
    let (w, scribe) = world(with_a_free_node(Setup::default())).await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.settle().await;
    let path = node_file(&nid("engineering"), &nid("eng-apis"));
    let gone = vec![FileChange {
        path,
        content: None,
    }];
    state::merge_by_hand(&w, &state::open_by_hand(&w, "gone", gone).await).await;
    w.settle().await;
    w.say("slack", "t-2", "payments", CANARY).await;
    w.settle().await;
    let above = card_of(&w, "slack:t-2").await;
    assert_eq!(above.node, nid("engineering"));
    let (engine, id) = (w.engine.clone(), above.content.id);
    let hides = async move {
        let admin = World::admin();
        engine.quarantine(&admin, &id, "check it").await.unwrap();
    };
    *scribe.meanwhile.lock().unwrap() = Some(Box::pin(hides));
    let _ = w.engine.run_upkeep().await;
    assert!(scribe.meanwhile.lock().unwrap().is_none());
    assert_eq!(scribe.count("canary"), 1, "the model has read it");
    // What the model wrote does not even get into the forge.
    assert!(open(&w, "Tree upkeep").await.is_empty());
    w.settle().await;
    hours(&w, 1).await;
    w.engine.run_upkeep().await.unwrap();
    w.settle().await;
    let l = w.engine.loaded();
    let back = &l.tree.get(&nid("eng-apis")).unwrap().summary;
    assert!(
        back.contains("timeout") && !back.contains("canary"),
        "{back}"
    );
    assert_whole(&w).await;
}

/// The split waits for a person, and its texts tell about a card that goes in
/// the meantime. So it must not go on with these texts.
#[tokio::test]
async fn a_split_that_waits_does_not_go_on_when_its_card_is_deleted() {
    let setup = people_decide().settings("tree: { summary_max_tokens: 2000 }");
    let (w, _) = world(setup).await;
    let cards = a_leaf_that_is_too_large(&w).await;
    let yes = async |pr: &str| {
        w.engine.run_review().await.unwrap();
        let lead = lead();
        let vote = w.engine.approve_change(&lead, pr, true, "fine").await;
        vote.unwrap();
        w.settle().await;
    };
    w.engine.run_upkeep().await.unwrap();
    let split = open(&w, "Tree upkeep").await.remove(0);
    let ops = serde_json::to_string(&split.ops).unwrap();
    assert!(ops.contains(WORDS[0]), "{ops}");
    let admin = World::admin();
    let gone = w
        .engine
        .request_deletion(&admin, &cards[0], "privacy request");
    yes(&gone.await.unwrap()).await;
    // Nobody has to vote for it.
    let split = w.store.get_pr(&split.id).await.unwrap().unwrap();
    assert_eq!((split.state, split.replaced_by), (PrState::Closed, None));
    hours(&w, 1).await;
    w.engine.run_upkeep().await.unwrap();
    yes(&open(&w, "Tree upkeep").await.remove(0).id).await;
    let l = w.engine.loaded();
    assert_eq!(l.tree.child_nodes(Some(&nid("engineering"))).len(), 2);
    assert!(!tree_text(&w).contains(WORDS[0]), "{}", tree_text(&w));
    assert_whole(&w).await;
}

/// The same when the card is hidden in the meantime.
#[tokio::test]
async fn a_split_that_waits_does_not_go_on_when_its_card_is_hidden() {
    for by_tool in [true, false] {
        a_split_ends_when_its_card_is_hidden(by_tool).await;
    }
}

async fn a_split_ends_when_its_card_is_hidden(by_tool: bool) {
    let setup = people_decide().settings("tree: { summary_max_tokens: 2000 }");
    let (w, _) = world(setup).await;
    let cards = a_leaf_that_is_too_large(&w).await;
    w.engine.run_upkeep().await.unwrap();
    let split = open(&w, "Tree upkeep").await.remove(0);
    let ops = serde_json::to_string(&split.ops).unwrap();
    assert!(ops.contains(WORDS[0]), "{ops}");
    if by_tool {
        let admin = World::admin();
        let hidden = w.engine.quarantine(&admin, &cards[0], "check it").await;
        hidden.unwrap();
    } else {
        hide_by_hand(&w, &cards[0]).await;
    }
    // Nobody has to vote for it.
    w.settle().await;
    let on_main = card(&w, &cards[0]).await.unwrap();
    assert_eq!(on_main.pointer.status, CardStatus::Quarantined);
    let split = w.store.get_pr(&split.id).await.unwrap().unwrap();
    assert_eq!((split.state, split.replaced_by), (PrState::Closed, None));
    hours(&w, 1).await;
    w.engine.run_upkeep().await.unwrap();
    w.engine.run_review().await.unwrap();
    vote(&w, &open(&w, "Tree upkeep").await.remove(0).id).await;
    w.settle().await;
    let l = w.engine.loaded();
    assert_eq!(l.tree.child_nodes(Some(&nid("engineering"))).len(), 2);
    assert!(!tree_text(&w).contains(WORDS[0]), "{}", tree_text(&w));
    assert_whole(&w).await;
}

/// A card came into the node while its split waited, so the new texts do not
/// tell about it. Then it does not matter that it is hidden.
#[tokio::test]
async fn a_split_goes_on_when_a_card_is_hidden_that_came_later() {
    let (w, _) = world(people_decide()).await;
    a_leaf_that_is_too_large(&w).await;
    w.engine.run_upkeep().await.unwrap();
    let split = open(&w, "Tree upkeep").await.remove(0).id;
    let text = topic_card(20, "database storage");
    w.say("slack", "more", "platform", &text).await;
    w.settle().await;
    let late = card_of(&w, "slack:more").await;
    assert_eq!(late.node, nid("engineering"));
    let admin = World::admin();
    let hidden = w.engine.quarantine(&admin, &late.content.id, "check it");
    hidden.await.unwrap();
    w.settle().await;
    let waits = end_of(&w, &split).await;
    assert_eq!(waits.state, PrState::Open);
    vote(&w, &waits.id).await;
    w.settle().await;
    assert_eq!(end_of(&w, &split).await.state, PrState::Merged);
    let on_main = card(&w, &late.content.id).await.unwrap();
    assert_eq!(on_main.pointer.status, CardStatus::Quarantined);
    let parent = w.engine.loaded().tree.get(&on_main.node).unwrap().clone();
    assert_eq!(parent.parent, Some(nid("engineering")));
    assert_whole(&w).await;
}

/// A new card waits for people, and a new node waits too. The nodes that they need are
/// still empty. Upkeep does not take these away, only another one.
#[tokio::test]
async fn upkeep_keeps_the_nodes_that_waiting_changes_need() {
    let (w, _) = world(with_small_nodes(with_leads())).await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.settle().await;
    let pr = carded(&w, "slack:t-1").await.1.unwrap();
    let log = node("eng-log", Some("eng-ops"), "Log", "The incident log.");
    let admin = World::admin();
    let more = w.engine.propose_nodes(&admin, vec![log], vec![], "more");
    let more = more.await.unwrap();

    let prs = w.engine.run_upkeep().await.unwrap().prs;
    let record = w.store.get_pr(&prs[0]).await.unwrap().unwrap();
    let bills = nid("fin-bills");
    assert_eq!(record.ops, [Op::RemoveNode { id: bills }]);
    w.settle().await;
    vote(&w, &pr).await;
    w.settle().await;
    // Nothing had to be built again.
    for pr in [&prs[0], &pr, &more] {
        let record = w.store.get_pr(pr).await.unwrap().unwrap();
        assert_eq!(record.state, PrState::Merged, "{record:#?}");
    }
    assert_eq!(card_of(&w, "slack:t-1").await.node, nid("eng-apis"));
    assert_whole(&w).await;
}

/// Upkeep joins two small nodes, and writes no text about their cards. So it does
/// not matter that nobody may read one of them, also when that comes while the
/// change waits. Everything else in the same change goes on too.
#[tokio::test]
async fn small_nodes_are_joined_also_when_nobody_may_read_one_of_their_cards() {
    for (how, waits) in [("hidden", false), ("hidden", true), ("deleted", true)] {
        let (w, _) = world(with_small_nodes(people_decide())).await;
        let log = "We decided to keep the incident log for one year.";
        for (id, text) in [("t-1", TIMEOUT), ("t-2", log), ("t-3", INVOICES)] {
            w.say("slack", id, "payments", text).await;
        }
        w.settle().await;
        let id = card_of(&w, "slack:t-1").await.content.id;
        let places = ["eng-apis", "eng-ops", "fin-bills"];
        for (n, place) in (1..).zip(places) {
            let card = card_of(&w, &format!("slack:t-{n}")).await;
            assert_eq!(card.node, nid(place));
        }
        let goes = async || {
            let admin = World::admin();
            if how == "hidden" {
                let hidden = w.engine.quarantine(&admin, &id, "check it").await;
                hidden.unwrap();
            } else {
                let gone = w.engine.request_deletion(&admin, &id, "privacy request");
                let gone = gone.await.unwrap();
                w.engine.run_review().await.unwrap();
                vote(&w, &gone).await;
            }
            w.settle().await;
        };
        if !waits {
            goes().await;
        }
        stir(&w, "fin-bills").await;
        w.engine.run_upkeep().await.unwrap();
        let change = open(&w, "Tree upkeep").await.remove(0);
        let joins = |op: &Op| matches!(op, Op::RemoveNode { .. });
        assert_eq!(change.ops.iter().filter(|op| joins(op)).count(), 1);
        w.engine.run_review().await.unwrap();
        if waits {
            goes().await;
        }
        let end = end_of(&w, &change.id).await;
        assert_eq!(end.state, PrState::Open, "{how} {waits}");
        vote(&w, &end.id).await;
        w.settle().await;
        let end = end_of(&w, &change.id).await;
        assert_eq!(end.state, PrState::Merged, "{how} {waits}");

        let l = w.engine.loaded();
        let left = l.tree.child_nodes(Some(&nid("engineering")));
        assert_eq!(left.len(), 1);
        assert_eq!(card_of(&w, "slack:t-2").await.node, left[0].id);
        let on_main = card(&w, &id).await;
        assert_eq!(on_main.is_some(), how == "hidden");
        if let Some(card) = on_main {
            assert_eq!(card.node, left[0].id);
            assert_eq!(card.pointer.status, CardStatus::Quarantined);
        }
        assert!(tree_text(&w).contains("30 days"), "{}", tree_text(&w));
        assert_whole(&w).await;
    }
}

/// A lead can need some days. Each card that comes into the node builds the
/// split again. That is no reason to drop it, and its time goes on.
#[tokio::test]
async fn a_split_waits_while_cards_come_into_its_node() {
    let (w, _) = world(people_decide()).await;
    a_leaf_that_is_too_large(&w).await;
    w.engine.run_upkeep().await.unwrap();
    w.settle().await;
    let first = open(&w, "Tree upkeep").await.remove(0);
    for (i, pause) in [(20, 1), (21, 19)] {
        hours(&w, pause).await;
        let text = topic_card(i, "database storage");
        w.say("slack", &format!("late-{i}"), "platform", &text)
            .await;
        w.settle().await;
        w.engine.run_upkeep().await.unwrap();
        w.settle().await;
    }
    hours(&w, 5).await;
    let report = w.engine.run_review().await.unwrap();
    let last = open(&w, "Tree upkeep").await.remove(0);
    assert_eq!(report.escalated, [last.id.as_str()]);
    assert_eq!((last.created, last.rebuilds), (first.created, 2));
    w.settle().await;
    let l = w.engine.loaded();
    assert_eq!(l.tree.child_nodes(Some(&nid("engineering"))).len(), 2);
    assert_eq!(w.store.card_count().await.unwrap(), 20);
    assert_whole(&w).await;
}

// ---- a change that people refuse

/// A no counts until there is something new.
#[tokio::test]
async fn upkeep_does_not_make_a_refused_change_again() {
    let (w, scribe) = world(people_decide()).await;
    scribe.blind.store(true, Ordering::SeqCst);
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.settle().await;
    hours(&w, 1).await;
    w.say("slack", "t-2", "payments", AGAIN).await;
    let idea = "Maybe we should move the canary releases to another region.";
    w.say("slack", "t-3", "payments", idea).await;
    w.settle().await;
    scribe.blind.store(false, Ordering::SeqCst);
    hours(&w, 24 * 365).await;
    w.engine.run_upkeep().await.unwrap();
    refuse(&w, "Merge 1 ").await;
    refuse(&w, "Expire 1 ").await;
    let asked = scribe.count("timeout");
    for _ in 0..24 * 3 {
        hours(&w, 1).await;
        assert_eq!(w.engine.run_upkeep().await.unwrap().prs, [""; 0]);
    }
    assert_eq!(
        scribe.count("timeout"),
        asked,
        "nobody asks the model again"
    );
    // A person confirms one of the two. They still say what they said.
    let id = card_of(&w, "slack:t-1").await.content.id;
    let mut event = of(&w, "harness:log-1", &["emp-8"], "I confirm this.");
    event.links.clear();
    event.hints = Some(ygg_core::event::Hints {
        action: ygg_core::event::HintAction::Confirm,
        card: Some(id.clone()),
        ..Default::default()
    });
    w.send(event).await;
    w.settle().await;
    let people = card(&w, &id).await.unwrap().content.people;
    assert!(people.contains(&"emp-8".to_string()));
    assert_eq!(w.engine.run_upkeep().await.unwrap().prs, [""; 0]);
    // The proposal is not there any more, so nothing has to know about the no.
    let gone = card_of(&w, "slack:t-3").await.content.id;
    let admin = World::admin();
    let gone = w.engine.request_deletion(&admin, &gone, "old").await;
    w.engine.run_review().await.unwrap();
    vote(&w, &gone.unwrap()).await;
    w.settle().await;
    w.engine.run_upkeep().await.unwrap();
    let left = w.store.kv_list("left").await.unwrap();
    assert_eq!(left.len(), 1, "{left:?}");
    assert!(left[0].0.starts_with("pair:"));
}

/// The older of two equal cards gets the source of the newer one. A reviewer says that this
/// source does not support it, or people refuse the join. Then the owner hears about it once,
/// and upkeep does not make the same join again. After a yes it does: then the older card has
/// this source already, and only the other card changes. The newer card can get one more
/// source (`news`) before the owner answers.
#[tokio::test]
async fn a_join_that_does_not_get_through_waits_for_the_owner() {
    for (people, yes, news) in [
        (false, true, false),
        (false, true, true),
        (false, false, true),
        (true, true, false),
        (true, false, false),
    ] {
        let (reviewer, script) = ScriptedWriter::new("test/reviewer");
        let all = ["main", "judge", "judge-2"];
        let reviewers = all.map(|n| (n.to_string(), reviewer.clone() as Arc<dyn Writer>));
        let setup = match people {
            true => people_decide(),
            false => Setup::default(),
        };
        let reviewers = Some(reviewers.into());
        let (w, scribe) = world(Setup { reviewers, ..setup }).await;
        scribe.blind.store(true, Ordering::SeqCst);
        w.say("slack", "t-1", "payments", TIMEOUT).await;
        w.settle().await;
        hours(&w, 1).await;
        w.say("slack", "t-2", "payments", AGAIN).await;
        w.settle().await;
        if !people {
            // Another join in the same pull request.
            let first = "We decided that all visitors get blue badges.";
            w.say("slack", "t-3", "payments", first).await;
            w.settle().await;
            hours(&w, 1).await;
            let second = "FYI we agreed that visitors get blue badges now.";
            w.say("slack", "t-4", "payments", second).await;
            w.settle().await;
        }
        scribe.blind.store(false, Ordering::SeqCst);
        let ids = [
            card_of(&w, "slack:t-1").await,
            card_of(&w, "slack:t-2").await,
        ];
        let ids = ids.map(|card| card.content.id);
        let a_day = async || {
            for _ in 0..24 {
                hours(&w, 1).await;
                w.engine.run_upkeep().await.unwrap();
                w.settle().await;
            }
        };
        if !people {
            script.unverifiable.lock().unwrap().push("10s".into());
        }
        w.engine.run_upkeep().await.unwrap();
        match people {
            true => refuse(&w, "Merge 1 ").await,
            false => w.settle().await,
        }
        let notes = w.store.kv_list("left").await.unwrap();
        assert_eq!(notes.len(), 1, "only this join was refused: {notes:?}");
        a_day().await;
        let mut holds = w.store.list_holds().await.unwrap();
        assert_eq!((holds.len(), w.notices.count("hold")), (1, 1), "{people}");
        assert_eq!(scribe.count("timeout"), 1, "nobody asks the model again");
        if !people {
            assert_eq!(sources(&card_of(&w, "slack:t-3").await).len(), 2);
        }
        script.unverifiable.lock().unwrap().clear();
        if news {
            w.say("slack", "t-5", "payments", AGAIN).await;
            w.settle().await;
            let second = card(&w, &ids[1]).await.unwrap();
            assert_eq!(sources(&second), ["slack:t-2", "slack:t-5"]);
        }
        let admin = World::admin();
        let hold = holds.remove(0).id;
        let said = w.engine.resolve_hold(&admin, &hold, yes, "I read both");
        let said = said.await.unwrap();
        let first = async || card(&w, &ids[0]).await.unwrap();
        let second = async || card(&w, &ids[1]).await.unwrap().pointer;
        if yes && people {
            // They decide about the release first.
            a_day().await;
            assert_eq!(sources(&first().await), ["slack:t-1"]);
            assert_eq!(open(&w, "Merge 1 ").await.len(), 0);
            vote(&w, said.rsplit(' ').next().unwrap()).await;
            w.settle().await;
            w.engine.run_upkeep().await.unwrap();
            w.settle().await;
            assert_eq!(second().await.status, CardStatus::Active);
            vote(&w, &open(&w, "Merge 1 ").await[0].id).await;
        }
        a_day().await;
        assert!(w.store.list_holds().await.unwrap().is_empty());
        let (all, note): (&[&str], _) = match (yes, news) {
            (true, true) => (
                &["slack:t-1", "slack:t-2", "slack:t-5"],
                Some("merged-duplicate"),
            ),
            (true, false) => (&["slack:t-1", "slack:t-2"], Some("merged-duplicate")),
            (false, _) => (&["slack:t-1"], None),
        };
        assert_eq!(sources(&first().await), all, "{people} {news}");
        assert_eq!(second().await.note.as_deref(), note, "{people} {news}");
        assert_whole(&w).await;
    }
}

#[tokio::test]
async fn a_refused_structure_waits_until_the_node_has_another_size() {
    for in_the_forge in [false, true] {
        let (w, _) = world(people_decide()).await;
        a_leaf_that_is_too_large(&w).await;
        let pr = w.engine.run_upkeep().await.unwrap().prs.remove(0);
        if in_the_forge {
            w.forge.close(&pr).await.unwrap();
            w.engine.run_review().await.unwrap();
        } else {
            refuse(&w, "Tree upkeep").await;
        }
        for i in 18..23 {
            hours(&w, 24).await;
            assert_eq!(w.engine.run_upkeep().await.unwrap().prs, [""; 0]);
            let text = topic_card(i, "database storage");
            w.say("slack", &format!("more-{i}"), "platform", &text)
                .await;
            w.settle().await;
        }
        // It grew by more than a quarter.
        let prs = w.engine.run_upkeep().await.unwrap().prs;
        assert_eq!(prs.len(), 1, "in the forge: {in_the_forge}");
        let record = w.store.get_pr(&prs[0]).await.unwrap().unwrap();
        assert_eq!(record.kind, PrKind::Upkeep);
    }
}

/// People refuse the split at one level, and it waits for the next one. Then a
/// new card merges into the node, and the split goes on in another pull
/// request. Or a card of it is hidden, and the split does not fit any more.
#[tokio::test]
async fn a_no_to_upkeep_counts_also_when_the_main_branch_moves() {
    for end in ["fits", "has a hidden card", "has a card that people hid"] {
        for fails in [0, 1, 2] {
            a_no_counts_when_the_split(end, fails).await;
        }
    }
}

/// `fails`: so often the forge does not close the split.
async fn a_no_counts_when_the_split(end: &str, fails: usize) {
    let fits = end == "fits";
    let levels = levels(&[
        ("L1", "approve: [ai, human:leads]"),
        ("L2", "approve: [ai, human:board]"),
    ]);
    let (w, _) = world(Setup::default().levels(&levels)).await;
    let cards = a_leaf_that_is_too_large(&w).await;
    let pr = w.engine.run_upkeep().await.unwrap().prs.remove(0);
    w.engine.run_review().await.unwrap();
    let no = w
        .engine
        .approve_change(&lead(), &pr, false, "keep it")
        .await;
    no.unwrap();
    w.engine.run_review().await.unwrap();
    let record = async || w.store.get_pr(&pr).await.unwrap().unwrap();
    let waits = record().await;
    assert_eq!((waits.state, waits.level.as_str()), (PrState::Open, "L2"));

    match end {
        "fits" => {
            let text = topic_card(20, "database storage");
            w.say("slack", "more", "platform", &text).await;
        }
        "has a hidden card" => {
            let admin = World::admin();
            let hidden = w.engine.quarantine(&admin, &cards[0], "check it").await;
            hidden.unwrap();
        }
        _ => hide_by_hand(&w, &cards[0]).await,
    }
    w.flaky_forge.fail_closes.store(fails, Ordering::SeqCst);
    for _ in 0..=fails {
        w.settle().await;
    }
    assert_eq!(w.flaky_forge.fail_closes.load(Ordering::SeqCst), 0);
    if fits {
        assert_eq!(card_of(&w, "slack:more").await.node, nid("engineering"));
    }
    let ended = record().await;
    assert_eq!(ended.state, PrState::Closed);
    assert_eq!(ended.replaced_by.is_some(), fits);
    if let Some(new) = ended.replaced_by {
        let new = w.store.get_pr(&new).await.unwrap().unwrap();
        assert_eq!((new.state, new.level.as_str()), (PrState::Open, "L2"));
        assert!(new.reviews.iter().any(|r| r.by == "emp-5" && !r.approve));
    }
    for _ in 0..24 {
        hours(&w, 1).await;
        w.engine.run_upkeep().await.unwrap();
        // The text of the node tells about the hidden card, so that changes.
        let mut open = open(&w, "Tree upkeep").await;
        open.retain(|r| r.ops.iter().any(|op| matches!(op, Op::MoveCard { .. })));
        assert_eq!(open.len(), usize::from(fits));
        w.settle().await;
    }
}

// ---- nodes of people

/// The answer to the first split got lost, so nobody knew about it. One card
/// later upkeep split the node again. Git can still merge the first one.
#[tokio::test]
async fn two_splits_of_one_node_do_not_both_merge() {
    // After some days nobody knows any more that it is one of ours.
    let cases = [
        (0, PrKind::Upkeep, "continues in pull request"),
        (200, PrKind::External, "is not in node engineering any more"),
    ];
    for (pause, kind, problem) in cases {
        let (w, _) = world(Setup::default()).await;
        a_leaf_that_is_too_large(&w).await;
        let forge = &w.flaky_forge;
        forge.lose_open_answers.store(1, Ordering::SeqCst);
        w.engine.run_upkeep().await.unwrap_err();
        hours(&w, pause).await;
        w.say("slack", "late", "platform", "We decided to keep the logs.")
            .await;
        w.engine.run_pipeline().await.unwrap();
        assert_eq!(w.engine.run_review().await.unwrap().merged.len(), 1);
        assert_eq!(w.engine.run_upkeep().await.unwrap().prs.len(), 1);
        hours(&w, 1).await;
        w.settle().await;
        let mut splits = w.store.list_prs(false).await.unwrap();
        splits.retain(|r| r.title.starts_with("Tree upkeep"));
        splits.sort_by_key(|r| r.id.parse::<u32>().unwrap());
        let states: Vec<_> = splits.iter().map(|r| (r.kind, r.state)).collect();
        assert_eq!(states[0], (kind, PrState::Closed), "{pause}");
        let merged = |s: &&(PrKind, PrState)| s.1 == PrState::Merged;
        assert_eq!(states.iter().filter(merged).count(), 1, "{states:?}");
        let why = w.forge.comments(&splits[0].id).join("\n");
        assert!(why.contains(problem), "{why}");
        assert_eq!(w.store.card_count().await.unwrap(), 19);
        assert_whole(&w).await;
    }
}

/// An admin adds a node at the top and does not mark it as fixed.
#[tokio::test]
async fn upkeep_never_changes_the_top_level() {
    let (w, _) = world(Setup::default()).await;
    let mut legal = node("legal", None, "Legal", "Contracts and licenses.");
    legal.fixed = false;
    let admin = World::admin();
    let add = w.engine.propose_nodes(&admin, vec![legal], vec![], "new");
    add.await.unwrap();
    w.settle().await;
    let top = async || {
        let l = w.engine.loaded();
        let node = l.tree.get(&nid("legal")).unwrap();
        (node.title.clone(), node.summary.clone())
    };
    let before = top().await;
    // It is empty, then it has a few cards, then some more.
    for i in 0..6 {
        stir(&w, "legal").await;
        assert_eq!(w.engine.run_upkeep().await.unwrap().prs, [""; 0]);
        let text = topic_card(i, "contracts and licenses legal");
        w.say("slack", &format!("t-{i}"), "legal", &text).await;
        w.settle().await;
    }
    let cards = w.store.cards_in_node(&nid("legal")).await.unwrap();
    assert!(cards.len() > 3, "{}", cards.len());
    assert_eq!(top().await, before);
}

/// A fixed node stays where people put it, also when it has many neighbors.
#[tokio::test]
async fn upkeep_groups_only_nodes_that_can_move() {
    for (fixed, groups) in [(18, 0), (12, 0), (6, 2)] {
        let mut nodes = seed();
        for i in 0..18 {
            let topic = ["database storage", "frontend browser"][i % 2];
            let title = format!("{} {topic}", WORDS[i]);
            let mut n = node(&format!("sub-{i}"), Some("engineering"), &title, topic);
            n.fixed = i < fixed;
            nodes.push(n);
        }
        let (w, _) = world(Setup {
            nodes: Some(nodes),
            ..Default::default()
        })
        .await;
        // Each node has cards, so that none is too small.
        w.engine.run_upkeep().await.unwrap();
        w.settle().await;
        let l = w.engine.loaded();
        let children = l.tree.child_nodes(Some(&nid("engineering")));
        for i in 0..fixed {
            let id = nid(&format!("sub-{i}"));
            assert!(children.iter().any(|c| c.id == id), "{id} moved");
        }
        let new = children.iter().filter(|c| c.id.as_str().starts_with("n-"));
        assert_eq!(new.count(), groups, "{fixed} fixed nodes");
    }
}
