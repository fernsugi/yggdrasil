//! What is left when a process stops, or a call fails, at any step.
//!
//! A test plays a short story without trouble first. Then it plays the story
//! again and again, and each time one call to the store, the queue or the
//! forge goes wrong. After a stop another process goes on, and a person who got
//! no answer asks again. In the end everything must look as in the story
//! without trouble.
//!
//! A normal run tries a few calls in each test, always the same ones.
//! `YGG_TEST_EXPLORE=100` tries 100 calls in each test, and a big number tries
//! all of them. `YGG_TEST_CALL=17` tries only this one and prints what is left.

#[path = "../common/mod.rs"]
mod common;
mod faults;
mod forge;
mod run;
mod stories;

use common::{Setup, with_leads};
use faults::{Fault, Plan};
use run::{First, Picture, Run};
use std::collections::{BTreeMap, BTreeSet};
use stories::*;
use ygg_core::ids::sha256_hex;

/// How many calls go wrong in a normal run of one test.
const TRIES: usize = 4;

/// What is different. An entry too many in the audit log is fine. The notice about
/// a report can get lost with its process: the merge bot takes the card out, and
/// the owner hears about that.
fn compare(expected: &Picture, got: &Picture) -> Vec<String> {
    let names: BTreeSet<&String> = expected.keys().chain(got.keys()).collect();
    let both = names
        .into_iter()
        .map(|n| (n, expected.get(n), got.get(n)))
        .filter(|(n, a, b)| a != b && !(a.is_none() && n.starts_with("audit ")))
        .filter(|(n, _, b)| !(b.is_none() && n.starts_with("notice flagged")));
    both.map(|(n, a, b)| format!("{n}: expected {a:?}, got {b:?}"))
        .collect()
}

/// Play a story without trouble. Then play it with trouble at one call: at
/// each call with the name `only`, or at some of all calls.
async fn sweep(
    name: &str,
    (fault, first): (Fault, First),
    only: Option<&str>,
    setup: Setup,
    before: impl AsyncFn(&mut Run),
    story: impl AsyncFn(&mut Run),
) {
    let mut run = Run::new(setup, first).await;
    before(&mut run).await;
    let start = run.save();
    run.rewind(&start).await;
    // This one never comes. It only lists the calls.
    let at = usize::MAX;
    run.goes_wrong(Plan { fault, at });
    story(&mut run).await;
    let names = run.faults.calls.lock().unwrap().clone();
    let (expected, bad) = run.end().await;
    assert!(bad.is_empty(), "without trouble: {bad:#?}");
    let calls = names.len();

    let var = |name: &str| {
        std::env::var(name)
            .ok()
            .map(|v| v.parse::<usize>().unwrap())
    };
    let one = var("YGG_TEST_CALL");
    let tries = var("YGG_TEST_EXPLORE").unwrap_or(TRIES).min(calls);
    // Every test begins at another call.
    let digest = sha256_hex(format!("{name} {fault:?} {first:?}"));
    let begin = usize::from_str_radix(&digest[..8], 16).unwrap();
    let some = (0..tries).map(|n| 1 + (begin + n * calls / tries) % calls);
    let tried = match (one, only) {
        (Some(call), _) => vec![call],
        (None, None) => some.collect(),
        (None, Some(only)) => (1..=calls).filter(|n| names[n - 1] == only).collect(),
    };
    assert!(!tried.is_empty());

    let mut problems: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for at in tried {
        run.rewind(&start).await;
        run.goes_wrong(Plan { fault, at });
        story(&mut run).await;
        let (pictures, mut bad) = run.end().await;
        for (when, (expected, got)) in ["now", "later"].iter().zip(expected.iter().zip(&pictures)) {
            let other = compare(expected, got).into_iter();
            bad.extend(other.map(|b| format!("{when}: {b}")));
        }
        if one.is_some() {
            run.tell().await;
        }
        if !bad.is_empty() {
            let hit = run.faults.hit.lock().unwrap().clone().unwrap_or_default();
            let hit: String = hit.chars().take(110).collect();
            let calls = problems.entry(format!("{bad:#?}")).or_default();
            calls.push(format!("{at} {hit}"));
        }
    }
    let list: Vec<String> = problems
        .iter()
        .map(|(bad, calls)| format!("at\n  {}\n{bad}", calls.join("\n  ")))
        .collect();
    let list = list.join("\n");
    assert!(
        list.is_empty(),
        "{name}, {fault:?}, {first:?} first, {list}"
    );
}

/// A server stands still between its look at the turn and its change of a
/// card. The change comes after the ones of the server that took over.
#[tokio::test(start_paused = true)]
async fn a_change_that_comes_too_late_is_repaired() {
    let how = (Fault::Sleep, First::MergeBot);
    let only = Some("Store::apply_pointer");
    sweep("late", how, only, audited(), three_cards, a_failed_audit).await;
}

macro_rules! sweeps {
    ($($name:ident: $setup:expr, $before:ident, $story:ident;)*) => {$(
        mod $name {
            use super::*;
            async fn run(fault: Fault, first: First) {
                let how = (fault, first);
                sweep(stringify!($name), how, None, $setup, $before, $story).await;
            }
            #[tokio::test(start_paused = true)]
            async fn stop() { run(Fault::Stop, First::MergeBot).await; }
            #[tokio::test(start_paused = true)]
            async fn stop_then_pipeline() { run(Fault::Stop, First::Pipeline).await; }
            #[tokio::test(start_paused = true)]
            async fn down() { run(Fault::Down, First::MergeBot).await; }
            #[tokio::test(start_paused = true)]
            async fn down_then_pipeline() { run(Fault::Down, First::Pipeline).await; }
            #[tokio::test(start_paused = true)]
            async fn lost() { run(Fault::Lost, First::MergeBot).await; }
            #[tokio::test(start_paused = true)]
            async fn lost_then_pipeline() { run(Fault::Lost, First::Pipeline).await; }
            #[tokio::test(start_paused = true)]
            async fn away() { run(Fault::Away, First::MergeBot).await; }
            #[tokio::test(start_paused = true)]
            async fn sleep() { run(Fault::Sleep, First::MergeBot).await; }
        }
    )*};
}

sweeps! {
    batch: Setup::default(), three_cards, a_batch;
    teams: Setup::default(), three_cards, two_teams;
    clash: voted(), three_voted_cards, a_clash;
    vote: with_leads(), three_voted_cards, a_vote;
    otr_open: with_leads(), three_voted_cards, off_the_record_while_open;
    otr_merged: Setup::default(), an_update_with_two_sources, off_the_record_when_merged;
    otr_link: Setup::default(), an_update_with_two_sources, one_source_goes;
    deletion: Setup::default(), a_merged_duplicate, a_deletion;
    duplicate: Setup::default(), a_late_duplicate, an_upkeep;
    unverified: Setup::default(), three_cards, an_unverified_card;
    replaced: Setup::default(), a_replaced_card_with_a_new_source, an_unverified_source;
    held: Setup::default(), three_cards, a_held_event;
    discard: Setup::default(), three_cards, a_no_of_the_owner;
    refused: with_leads(), three_voted_cards, a_refused_change;
    unwanted: with_leads(), three_voted_cards, a_change_that_nobody_wants;
    reported: with_leads(), three_voted_cards, a_reported_card;
    sources: with_leads(), a_card_with_two_sources, a_no_to_a_card_with_two_sources;
    half: with_leads(), three_voted_cards, a_no_to_one_of_two;
    other_half: with_leads(), three_voted_cards, a_yes_to_one_of_two;
    late: Setup::default(), a_card_held_too_early, its_event_comes;
    late_open: voted(), a_card_held_and_one_open, its_event_comes_before_the_vote;
    hand: with_leads(), three_voted_cards, by_hand;
    split: small_nodes(), six_cards, an_upkeep;
    quarantine: Setup::default(), three_cards, a_quarantine;
    proposal: Setup::default(), three_cards, a_proposal;
    audit: audited(), three_cards, a_failed_audit;
    model: Setup::default(), three_cards, another_model;
}
