//! The stories. Each one starts with some cards.

use super::run::Run;
use crate::common::*;
use ygg_core::card::CardStatus;
use ygg_core::ports::{Forge, Relation, Store};
use ygg_engine::{Actor, Engine};

const INVOICES: &str = "We agreed to pay vendor invoices within 30 days.";

pub async fn three_cards(run: &mut Run) {
    run.say("slack:t-1", "payments", TIMEOUT).await;
    run.say("slack:t-2", "payments", CANARY).await;
    run.say("slack:t-3", "finance", INVOICES).await;
    run.passes().await;
}

const CANARY_AGAIN: &str = "FYI we agreed to deploy the API gateway service with canary releases.";
const HIRING: &str = "We agreed to hire two people for the support desk.";
const HOLIDAYS: &str = "We agreed to give all teams two more holidays in summer.";

/// A new card, an update, a source for an old card and a conflict.
pub async fn a_batch(run: &mut Run) {
    run.say("slack:t-4", "payments", HIRING).await;
    run.say("slack:t-5", "payments", NEWER).await;
    run.say("slack:t-6", "payments", CANARY_AGAIN).await;
    let other = "We agreed to pay vendor invoices within 60 days.";
    run.say("slack:t-7", "platform", other).await;
    run.passes().await;
}

/// The embedding model changes while events wait. One of them repeats an old
/// decision, and only the vectors show that.
pub async fn another_model(run: &mut Run) {
    run.say("slack:t-4", "payments", AGAIN).await;
    run.say("slack:t-5", "payments", HIRING).await;
    run.new_model().await;
    run.passes().await;
}

/// Two teams change one file: the second pull request is built again.
pub async fn two_teams(run: &mut Run) {
    run.say("slack:t-4", "payments", HIRING).await;
    run.say("slack:t-5", "platform", HOLIDAYS).await;
    run.passes().await;
}

/// Every small change waits for a person.
pub fn voted() -> Setup {
    let l0 = "{ approve: [ai:main, human:leads] }";
    let l1 = "{ approve: [ai:main, human:leads], notify: owner }";
    Setup::default().levels(&levels(&[("L0", l0), ("L1", l1)]))
}

/// An update waits for a vote. A person changes the state of the old card in
/// the forge. So the update does not fit, and its event is processed again.
pub async fn a_clash(run: &mut Run) {
    run.say("slack:t-4", "payments", NEWER).await;
    run.passes().await;
    let card = run.cards("slack:t-1").await.remove(0);
    run.edit(&card, |p| p.status = CardStatus::Conflict).await;
    run.passes().await;
    run.vote().await;
    run.passes().await;
    run.vote().await;
    run.passes().await;
}

pub async fn three_voted_cards(run: &mut Run) {
    run.say("slack:t-1", "payments", TIMEOUT).await;
    run.say("slack:t-2", "payments", CANARY).await;
    run.say("slack:t-3", "finance", INVOICES).await;
    run.passes().await;
    run.vote().await;
    run.passes().await;
}

/// Two pull requests wait for a person. The second one is built again.
pub async fn a_vote(run: &mut Run) {
    run.say("slack:t-4", "payments", HIRING).await;
    run.say("slack:t-5", "platform", HOLIDAYS).await;
    run.passes().await;
    run.vote().await;
    run.passes().await;
}

const FLOOR: &str = "We agreed to rent the second floor because the old rooms are too small.";
const FLOOR_AGAIN: &str = "FYI we agreed to rent the second floor.";

/// An event leaves an open pull request. Another one said the same.
pub async fn off_the_record_while_open(run: &mut Run) {
    run.say("slack:t-4", "payments", FLOOR).await;
    run.say("slack:t-5", "payments", FLOOR_AGAIN).await;
    run.say("slack:t-6", "payments", HIRING).await;
    run.passes().await;
    run.off_the_record("slack:t-4").await;
    run.gone.push("rooms");
    run.passes().await;
    run.vote().await;
    run.passes().await;
    run.vote().await;
    run.passes().await;
}

pub async fn an_update_with_two_sources(run: &mut Run) {
    three_cards(run).await;
    run.say("slack:t-4", "payments", NEWER).await;
    run.passes().await;
    let again = "FYI we decided to change the payment API timeout to 15s.";
    run.say("slack:t-5", "payments", again).await;
    run.passes().await;
}

/// An event leaves a merged card, and the card goes. The older decision
/// counts again, and the other source gives its own card.
pub async fn off_the_record_when_merged(run: &mut Run) {
    run.off_the_record("slack:t-4").await;
    run.gone.push("refunds");
    run.passes().await;
}

/// An event leaves a merged card that has another source.
pub async fn one_source_goes(run: &mut Run) {
    run.off_the_record("slack:t-5").await;
    run.gone.push("FYI");
    run.passes().await;
}

const GATEWAY: &str = "We decided to use canary releases to deploy the API gateway service.";

/// Two cards say the same. The check at the start did not see it.
pub async fn a_late_duplicate(run: &mut Run) {
    three_cards(run).await;
    *run.writer.relation.lock().unwrap() = Some(Relation::Different);
    run.say("slack:t-4", "platform", GATEWAY).await;
    run.passes().await;
    *run.writer.relation.lock().unwrap() = None;
}

pub async fn an_upkeep(run: &mut Run) {
    run.upkeep().await;
    run.passes().await;
}

pub async fn a_merged_duplicate(run: &mut Run) {
    a_late_duplicate(run).await;
    an_upkeep(run).await;
}

/// A person deletes a card. A duplicate of it goes too.
pub async fn a_deletion(run: &mut Run) {
    let card = run.cards("slack:t-2").await.remove(0);
    let person = Actor::member("emp-1");
    let ask = async |e: &Engine| e.request_deletion(&person, &card, "private").await;
    let _ = run.ask(ask).await;
    run.gone.push("canary");
    run.passes().await;
}

/// A reviewer does not find a claim in the source. The owner lets it through.
pub async fn an_unverified_card(run: &mut Run) {
    run.reviewer.set("holidays", Trouble::Unsupported);
    run.say("slack:t-4", "payments", HIRING).await;
    run.say("slack:t-5", "payments", HOLIDAYS).await;
    run.passes().await;
    run.reviewer.trouble.lock().unwrap().clear();
    run.release().await;
    run.passes().await;
}

/// A pull request gives a card a new source, and has another card that replaces this one.
pub async fn a_replaced_card_with_a_new_source(run: &mut Run) {
    three_cards(run).await;
    run.say("slack:t-4", "payments", AGAIN).await;
    run.wait(60).await;
    run.say("slack:t-5", "payments", NEWER).await;
    run.pipeline().await;
}

/// A reviewer does not find the card in this source. The owner lets it through.
pub async fn an_unverified_source(run: &mut Run) {
    run.reviewer.set("timeout to 10s", Trouble::Unsupported);
    run.passes().await;
    run.reviewer.trouble.lock().unwrap().clear();
    run.release().await;
    run.passes().await;
}

/// A confidential text waits for its owner, who lets it through. Nobody decides
/// about another one.
pub async fn a_held_event(run: &mut Run) {
    let text = "We agreed to tell the teams about the merger in March.";
    run.say("slack:t-4", "payments", text).await;
    run.say("slack:t-5", "payments", HIRING).await;
    run.passes().await;
    run.release().await;
    run.passes().await;
    let text = "We agreed that the merger needs a new name.";
    run.say("slack:t-6", "payments", text).await;
    run.passes().await;
}

/// The owner refuses a card that a reviewer did not find in the source, and a
/// confidential text. Their words are gone.
pub async fn a_no_of_the_owner(run: &mut Run) {
    run.reviewer.set("holidays", Trouble::Unsupported);
    run.say("slack:t-4", "payments", HIRING).await;
    run.say("slack:t-5", "payments", HOLIDAYS).await;
    let text = "We agreed to tell the teams about the merger in March.";
    run.say("slack:t-6", "payments", text).await;
    run.passes().await;
    run.reviewer.trouble.lock().unwrap().clear();
    run.discard().await;
    run.gone.extend(["more holidays", "merger"]);
    run.passes().await;
}

/// A lead refuses a change with two cards. The owner of the cards lets them
/// through after all.
pub async fn a_refused_change(run: &mut Run) {
    run.say("slack:t-4", "payments", HIRING).await;
    run.say("slack:t-5", "payments", HOLIDAYS).await;
    run.passes().await;
    run.refuse().await;
    run.passes().await;
    run.release().await;
    run.passes().await;
    run.vote().await;
    run.passes().await;
}

/// The same, and the owner refuses them too.
pub async fn a_change_that_nobody_wants(run: &mut Run) {
    run.say("slack:t-4", "payments", HIRING).await;
    run.say("slack:t-5", "payments", HOLIDAYS).await;
    run.passes().await;
    run.refuse().await;
    run.passes().await;
    run.discard().await;
    run.gone.extend(["support desk", "more holidays"]);
    run.passes().await;
}

/// Somebody who was there says that a new card is wrong. It leaves the pull
/// request, and its owner refuses it.
pub async fn a_reported_card(run: &mut Run) {
    run.say("slack:t-4", "payments", HIRING).await;
    run.say("slack:t-5", "payments", HOLIDAYS).await;
    run.passes().await;
    run.report("slack:t-5").await;
    run.passes().await;
    run.discard().await;
    run.gone.push("more holidays");
    run.passes().await;
    run.vote().await;
    run.passes().await;
}

/// Two events say the same, and their card waits for a vote. This is no part of
/// the story: after trouble the second event can come when the first one is
/// decided, and then it speaks for itself.
pub async fn a_card_with_two_sources(run: &mut Run) {
    three_voted_cards(run).await;
    run.say("slack:t-4", "payments", FLOOR).await;
    run.say("slack:t-5", "payments", FLOOR_AGAIN).await;
    run.say("slack:t-6", "payments", HIRING).await;
    run.passes().await;
}

/// Somebody reports a card with two sources, and its owner refuses it. So the
/// words of both are gone.
pub async fn a_no_to_a_card_with_two_sources(run: &mut Run) {
    run.report("slack:t-4").await;
    run.passes().await;
    run.discard().await;
    run.gone.push("second floor");
    run.passes().await;
    run.vote().await;
    run.passes().await;
}

/// A meeting brings two decisions. One of them is held, and its owner refuses it
/// while the other one waits for a vote.
pub async fn a_no_to_one_of_two(run: &mut Run) {
    run.reviewer.set("holidays", Trouble::Unsupported);
    let both = format!("{HIRING} {HOLIDAYS}");
    run.say("slack:t-4", "payments", &both).await;
    run.passes().await;
    run.reviewer.trouble.lock().unwrap().clear();
    run.discard().await;
    run.passes().await;
    run.vote().await;
    run.passes().await;
}

/// The same, and the owner lets it through. The other one is merged before.
pub async fn a_yes_to_one_of_two(run: &mut Run) {
    run.reviewer.set("holidays", Trouble::Unsupported);
    let both = format!("{HIRING} {HOLIDAYS}");
    run.say("slack:t-4", "payments", &both).await;
    run.passes().await;
    run.reviewer.trouble.lock().unwrap().clear();
    run.vote().await;
    run.passes().await;
    run.release().await;
    run.passes().await;
    run.vote().await;
    run.passes().await;
}

/// One of two events in a pull request does not get on record. So its card goes
/// to its owner.
async fn a_card_without_its_event(run: &mut Run) {
    run.say("slack:t-4", "payments", HIRING).await;
    run.say("slack:t-5", "payments", HOLIDAYS).await;
    run.without_the_record_of("slack:t-5").await;
    let holds = run.store.get().list_holds().await.unwrap();
    assert_eq!(holds.len(), 1);
    assert_eq!(holds[0].sources, ["slack:t-5"]);
}

pub async fn a_card_held_too_early(run: &mut Run) {
    three_cards(run).await;
    a_card_without_its_event(run).await;
}

/// The same, and the other card still waits for a vote.
pub async fn a_card_held_and_one_open(run: &mut Run) {
    three_voted_cards(run).await;
    a_card_without_its_event(run).await;
    assert_eq!(run.store.get().list_prs(true).await.unwrap().len(), 1);
}

/// The event comes after all. Then nobody has to decide about its card.
pub async fn its_event_comes(run: &mut Run) {
    run.say("slack:t-5", "payments", HOLIDAYS).await;
    run.passes().await;
    let left = run.store.get().list_holds().await.unwrap();
    assert!(left.is_empty(), "{left:?}");
}

/// The event waits for the end of the open pull request.
pub async fn its_event_comes_before_the_vote(run: &mut Run) {
    run.say("slack:t-5", "payments", HOLIDAYS).await;
    for _ in 0..2 {
        run.passes().await;
        run.vote().await;
    }
    run.passes().await;
    let left = run.store.get().list_holds().await.unwrap();
    assert!(left.is_empty(), "{left:?}");
}

/// People merge and close pull requests in the forge.
pub async fn by_hand(run: &mut Run) {
    run.say("slack:t-4", "payments", HIRING).await;
    run.say("slack:t-5", "platform", HOLIDAYS).await;
    run.passes().await;
    let forge = run.forge.get();
    for pr in forge.open_prs().await.unwrap() {
        if pr.title.contains("payments") {
            forge.merge(&pr, "by hand").await.unwrap();
        } else {
            forge.close(&pr.id).await.unwrap();
        }
    }
    run.passes().await;
}

/// A tree that splits early.
pub fn small_nodes() -> Setup {
    Setup::default().settings("tree: { max_children: 4, min_children: 2 }")
}

const TOPICS: [&str; 6] = [
    "We decided: nightly backups go to another region, for all database services.",
    "We decided: slow queries raise an alert at once, for all database services.",
    "We decided: customer tables are split by country, for all database services.",
    "We decided: old versions get a warning page, for all browser services.",
    "We decided: icons come from one shared set, for all browser services.",
    "We decided: forms keep a draft while someone types, for all browser services.",
];

pub async fn six_cards(run: &mut Run) {
    for (n, text) in TOPICS.iter().enumerate() {
        run.say(&format!("slack:t-{n}"), "platform", text).await;
    }
    run.passes().await;
}

/// The owner of a card hides it, checks it and shows it again.
pub async fn a_quarantine(run: &mut Run) {
    let card = run.cards("slack:t-2").await.remove(0);
    let admin = World::admin();
    let ask = async |e: &Engine| e.quarantine(&admin, &card, "wrong").await;
    let _ = run.ask(ask).await;
    run.passes().await;
    let ask = async |e: &Engine| e.release_quarantine(&admin, &card, "right").await;
    let _ = run.ask(ask).await;
    run.passes().await;
}

/// A proposal that nobody decides.
pub async fn a_proposal(run: &mut Run) {
    let maybe = "Maybe we should move the payment API deploys to Tuesday.";
    run.say("slack:t-4", "payments", maybe).await;
    run.passes().await;
    run.wait(31 * 86_400).await;
    run.upkeep().await;
    run.passes().await;
}

/// Every merge is checked again, and the check does not believe in holidays.
pub fn audited() -> Setup {
    let (auditor, script) = ScriptedWriter::new("auditor");
    script.unverifiable.lock().unwrap().push("holidays".into());
    let mut setup = Setup::default().settings("audit: { sample_rate: 1.0 }");
    setup.auditor = Some(auditor);
    setup
}

/// The second check of a merge finds a mistake.
pub async fn a_failed_audit(run: &mut Run) {
    run.say("slack:t-4", "payments", HOLIDAYS).await;
    run.passes().await;
}
