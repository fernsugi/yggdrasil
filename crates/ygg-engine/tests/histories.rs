//! Random histories. People and tools say things, admins change cards and
//! nodes, the forge and the queue fail, and two processes do the work. When
//! nothing waits any more, everything has to fit together, and the last
//! decision on each subject has to count.

mod common;

use chrono::Duration;
use common::state::*;
use common::*;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use ygg_core::card::{CardRecord, CardStatus};
use ygg_core::event::{Event, HintAction};
use ygg_core::ports::{Forge, PrState, Queue, SourceOutcome, Store};
use ygg_core::repo::{FileChange, node_bytes};
use ygg_core::tree::NodeMeta;
use ygg_core::{CardId, NodeId};
use ygg_engine::{Actor, Engine};

const SUBJECTS: &[&str] = &[
    "payment gateway timeout",
    "nightly backup window",
    "canary deploy share",
    "login session length",
    "outage page delay",
    "vendor contract notice",
    "invoice approval limit",
    "holiday carry quota",
    "office badge renewal",
    "hiring interview slot",
];
const VALUES: &[&str] = &["10s", "15s", "20s", "30s"];
const TEAMS: &[&str] = &["payments", "platform", "people-ops"];
const TOOLS: &[&str] = &["slack", "github", "google-meet"];
/// The most cards and child nodes of a node.
const MOST: usize = 4;

/// Numbers that look random, and are the same for the same seed.
struct Dice(u64);

impl Dice {
    fn new(seed: u64) -> Self {
        let mut dice = Self(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        for _ in 0..5 {
            dice.roll(2);
        }
        dice
    }

    /// 0 to n - 1.
    fn roll(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) as usize % n
    }

    fn pick<T: Clone>(&mut self, from: &[T]) -> Option<T> {
        (!from.is_empty()).then(|| from[self.roll(from.len())].clone())
    }
}

/// An event that says something about a subject.
#[derive(Clone)]
struct Said {
    event: Event,
    subject: usize,
    value: usize,
    decided: bool,
    off_the_record: bool,
}

struct History {
    w: World,
    /// A second process with the same store, queue and forge.
    other: Engine,
    /// A free node with fewer cards goes into another one, when they fit.
    least: usize,
    dice: Dice,
    said: Vec<Said>,
    events: usize,
    /// A person refused a pull request, so something can be missing.
    refused: bool,
    /// Somebody hid a card for some time, so an older decision can count.
    hid: bool,
    hidden: BTreeSet<CardId>,
    deleted: BTreeSet<CardId>,
    /// What happened, for the message of a failure.
    story: Vec<String>,
    wrong: Vec<String>,
}

impl History {
    async fn run(seed: u64) -> Self {
        let mut history = Self::new(seed).await;
        for _ in 0..10 + history.dice.roll(31) {
            let line = history.step().await;
            history.story.push(line);
            history.w.clock.advance(Duration::minutes(1));
        }
        match history.finish().await {
            Ok(()) => {
                history.wrong = problems(&history.w).await;
                history.limits().await;
                history.promises().await;
                history.answers().await;
            }
            Err(e) => history.wrong.push(e),
        }
        history
    }

    async fn new(seed: u64) -> Self {
        // In some histories a person decides about every change.
        let setup = if seed.is_multiple_of(4) {
            with_leads()
        } else {
            Setup::default()
        };
        // In others the upkeep joins nodes with only one card.
        let least = 1 + usize::from(seed % 3 == 2);
        let w = World::with(setup.settings(&format!(
            "tree: {{ max_children: {MOST}, min_children: {least} }}\n\
             limits: {{ reads_per_minute: 1000000, writes_per_minute: 1000000, cards_per_day: 1000000 }}\n\
             proposed: {{ review_days: 5 }}\n"
        )))
        .await;
        let other = Engine::new(
            w.store.clone(),
            w.flaky_queue.clone(),
            w.flaky_forge.clone(),
            w.engine.models.clone(),
            w.notices.clone(),
            w.clock.clone(),
        );
        other.start().await.unwrap();
        Self {
            w,
            other,
            least,
            dice: Dice::new(seed),
            said: Vec::new(),
            events: 0,
            refused: false,
            hid: false,
            hidden: BTreeSet::new(),
            deleted: BTreeSet::new(),
            story: Vec::new(),
            wrong: Vec::new(),
        }
    }

    // ---- one step

    /// One thing happens. Gives a line for the story.
    async fn step(&mut self) -> String {
        match self.dice.roll(100) {
            0..=30 => self.say().await,
            31..=34 => self.say_again().await,
            35..=39 => self.name_a_card().await,
            40..=45 => self.act_on_a_card().await,
            46..=48 => self.take_off_the_record().await,
            49..=53 => self.change_the_tree().await,
            54..=81 => self.work().await,
            82..=86 => {
                let hours = [1, 5, 12, 48, 200][self.dice.roll(5)];
                self.w.clock.advance(Duration::hours(hours));
                format!("{hours} hours pass")
            }
            87..=91 => self.act_in_the_forge().await,
            92..=97 => self.fail_next_time(),
            _ => {
                self.w.redeliver().await;
                "the queue delivers again".into()
            }
        }
    }

    async fn send(&mut self, event: Event, subject: usize, value: usize, decided: bool) -> String {
        let line = format!("{} says: {}", event.key(), event.content);
        let connector = Actor::system("connector");
        match self.w.engine.submit(&connector, event.clone()).await {
            Ok(_) => {
                self.said.push(Said {
                    event,
                    subject,
                    value,
                    decided,
                    off_the_record: false,
                });
                line
            }
            Err(e) => format!("{line}: {e}"),
        }
    }

    /// The id of a new event, and a word that no other event has.
    fn number(&mut self) -> (String, String) {
        let n = self.events;
        self.events += 1;
        let letter = |n: usize| char::from(b'a' + (n % 26) as u8);
        (format!("e-{n}"), format!("{}{}", letter(n / 26), letter(n)))
    }

    async fn say(&mut self) -> String {
        let (id, word) = self.number();
        let any = |dice: &mut Dice| dice.roll(SUBJECTS.len());
        // The first subjects come more often, so that events meet.
        let subject = any(&mut self.dice).min(any(&mut self.dice));
        let subject = subject.min(any(&mut self.dice));
        let value = self.dice.roll(VALUES.len());
        let (what, is) = (SUBJECTS[subject], VALUES[value]);
        let kind = self.dice.roll(7);
        let text = match kind {
            0 | 1 => format!("We decided the {what} is {is} ({word})."),
            2 => format!("We agreed on {is} for the {what} ({word})."),
            3 | 4 => format!("We decided to change the {what} to {is} ({word})."),
            5 => format!("FYI: the {what} is now {is} ({word})."),
            _ => format!("Should we go for {is} as {what} ({word})?"),
        };
        let tool = self.dice.pick(TOOLS).unwrap();
        let team = self.dice.pick(TEAMS).unwrap();
        let mut event = self.w.event(tool, &id, team, &text);
        if self.dice.roll(10) == 0 {
            // It arrives late.
            event.time -= Duration::hours(1 + self.dice.roll(30) as i64);
        }
        self.send(event, subject, value, kind < 6).await
    }

    /// The same event a second time, or the same words from another tool.
    async fn say_again(&mut self) -> String {
        let Some(said) = self.dice.pick(&self.said) else {
            return "nothing to say again".into();
        };
        if self.dice.roll(2) == 0 || said.event.hints.is_some() {
            deliver_again(&self.w, &said.event).await;
            return format!("{} arrives a second time", said.event.key());
        }
        let event = Event {
            source: "zoom".into(),
            id: self.number().0,
            time: self.w.engine.now(),
            links: Vec::new(),
            ..said.event
        };
        self.send(event, said.subject, said.value, said.decided)
            .await
    }

    /// A person confirms a card, or changes it.
    async fn name_a_card(&mut self) -> String {
        let Some(card) = self.a_card().await else {
            return "no card to name".into();
        };
        let (id, word) = self.number();
        if self.dice.roll(2) == 0 {
            let text = format!("I confirm it ({word}).");
            let mut event = hinted(&self.w, &id, HintAction::Confirm, &card, &text);
            event.people.clear();
            let person = Actor::member("emp-8");
            let result = self.w.engine.submit(&person, event).await;
            return format!("{id} confirms {card}: {result:?}");
        }
        // It can be gone from the store while the main branch still has it.
        let Some(old) = self.w.store.get_card(&card).await.unwrap() else {
            return format!("{card} is gone");
        };
        let what = &old.content.what;
        let subject = SUBJECTS.iter().position(|s| what.contains(s)).unwrap();
        let value = self.dice.roll(VALUES.len());
        let text = format!("The {} is {} ({word}).", SUBJECTS[subject], VALUES[value]);
        let event = hinted(&self.w, &id, HintAction::Update, &card, &text);
        let line = self.send(event, subject, value, true).await;
        format!("update of {card}: {line}")
    }

    async fn act_on_a_card(&mut self) -> String {
        let admin = World::admin();
        let action = self.dice.roll(3);
        if action == 0 {
            let mut hidden = all_cards(&self.w).await;
            hidden.retain(|c| c.hidden);
            let Some(card) = self.dice.pick(&hidden).map(|c| c.content.id) else {
                return "no card to release".into();
            };
            let result = self.w.engine.release_quarantine(&admin, &card, "test");
            let result = result.await;
            // Without an answer it can be shown again too.
            self.hidden.remove(&card);
            return format!("release {card}: {result:?}");
        }
        let Some(card) = self.a_card().await else {
            return "no card to change".into();
        };
        if action == 1 {
            self.hid = true;
            let result = self.w.engine.quarantine(&admin, &card, "test").await;
            if result.is_ok() {
                self.hidden.insert(card.clone());
            }
            return format!("quarantine {card}: {result:?}");
        }
        let result = self.w.engine.request_deletion(&admin, &card, "test").await;
        // Without an answer it can be deleted too.
        self.hid = true;
        if result.is_ok() {
            self.deleted.insert(card.clone());
        }
        format!("delete {card}: {result:?}")
    }

    async fn take_off_the_record(&mut self) -> String {
        if self.said.is_empty() {
            return "nothing to take off the record".into();
        }
        let n = self.dice.roll(self.said.len());
        let said = &mut self.said[n];
        let Event { source, id, .. } = &said.event;
        let admin = World::admin();
        let result = self.w.engine.off_the_record(&admin, source, id).await;
        said.off_the_record |= result.is_ok();
        format!("off the record {}: {result:?}", said.event.key())
    }

    async fn change_the_tree(&mut self) -> String {
        let admin = World::admin();
        let main = main_branch(&self.w).await;
        let nodes: Vec<NodeMeta> = main.nodes.into_values().collect();
        let mut one = self.dice.pick(&nodes).unwrap();
        let n = self.dice.roll(10);
        let about = format!("All about the {}.", SUBJECTS[n]);
        let (new, gone) = match self.dice.roll(5) {
            0 => {
                let id = format!("top-{}", n % 4);
                (vec![node(&id, None, &format!("Area {n}"), &about)], vec![])
            }
            1 => {
                let parent = Some(one.id.as_str());
                let mut child = node(&format!("sub-{n}"), parent, &format!("Part {n}"), &about);
                child.fixed = false;
                (vec![child], vec![])
            }
            2 => (
                vec![NodeMeta {
                    summary: about,
                    ..one
                }],
                vec![],
            ),
            3 => (vec![], vec![one.id]),
            _ => {
                // Somebody does it in the forge.
                let id = one.id.clone();
                one.summary = about;
                let change = FileChange {
                    path: main.files[&id].clone(),
                    content: Some(node_bytes(&one)),
                };
                let name = format!("node-{}", self.story.len());
                let pr = open_by_hand(&self.w, &name, vec![change]).await;
                merge_by_hand(&self.w, &pr).await;
                return format!("a person changes {id}, pull request {pr}");
            }
        };
        let line = format!("nodes {:?}, without {gone:?}", new.first().map(|n| &n.id));
        let result = self.w.engine.propose_nodes(&admin, new, gone, "test").await;
        format!("{line}: {result:?}")
    }

    /// One of the two processes makes a pass.
    async fn work(&mut self) -> String {
        let second = self.dice.roll(8) == 0;
        let (name, engine) = match second {
            true => ("second", &self.other),
            false => ("first", &*self.w.engine),
        };
        if second {
            self.w.engine.release_leases().await;
        }
        let what = match self.dice.roll(6) {
            0 | 1 => format!("{:?}", engine.run_pipeline().await),
            2 | 3 => format!("{:?}", engine.run_review().await),
            4 => format!("{:?}", engine.run_upkeep().await),
            _ => {
                let (p, r) = (engine.run_pipeline().await, engine.run_review().await);
                format!("{p:?} {r:?}")
            }
        };
        if second {
            self.other.release_leases().await;
        }
        format!("{name} process: {what}")
    }

    /// A person closes or merges a pull request in the forge, or votes.
    async fn act_in_the_forge(&mut self) -> String {
        let Some(pr) = self.dice.pick(&self.open().await) else {
            return "no pull request is open".into();
        };
        match self.dice.roll(4) {
            0 => {
                self.refused = true;
                format!("close {pr}: {:?}", self.w.forge.close(&pr).await)
            }
            1 => {
                // It can be closed by now.
                let seen = self.w.forge.get_pr(&pr).await.unwrap();
                let merged = self.w.forge.merge(&seen, "by hand").await;
                format!("merge {pr} by hand: {merged:?}")
            }
            vote => {
                let yes = vote == 2;
                self.refused |= !yes;
                let lead = lead();
                let result = self.w.engine.approve_change(&lead, &pr, yes, "test");
                format!("vote on {pr}, {yes}: {:?}", result.await)
            }
        }
    }

    /// The next call of this kind fails, or its answer gets lost.
    fn fail_next_time(&mut self) -> String {
        let (forge, queue) = (&self.w.flaky_forge, &self.w.flaky_queue);
        let (what, count) = [
            ("opening a pull request fails", &forge.fail_opens),
            (
                "the answer to opening a pull request gets lost",
                &forge.lose_open_answers,
            ),
            ("closing a pull request fails", &forge.fail_closes),
            ("the answer to a close gets lost", &forge.lose_close_answers),
            ("a commit fails", &forge.fail_commits),
            (
                "the answer to a commit gets lost",
                &forge.lose_commit_answers,
            ),
            ("a comment fails", &forge.fail_comments),
            ("an ack gets lost", &queue.fail_acks),
            ("the queue takes no message", &queue.fail_publishes),
        ][self.dice.roll(9)];
        count.store(1, Ordering::SeqCst);
        format!("next time {what}")
    }

    async fn a_card(&mut self) -> Option<CardId> {
        let main = main_branch(&self.w).await;
        let living = main.cards.into_iter().map(|(_, p)| p);
        let mut ids: Vec<CardId> = living.filter(|p| !p.deleted).map(|p| p.id).collect();
        ids.sort();
        self.dice.pick(&ids)
    }

    async fn open(&self) -> Vec<String> {
        let mut records = self.w.store.list_prs(true).await.unwrap();
        records.retain(|r| r.state == PrState::Open);
        records.into_iter().map(|r| r.id).collect()
    }

    // ---- the end

    /// Nothing fails any more, and people say yes, until no work is left.
    async fn finish(&mut self) -> Result<(), String> {
        let (forge, queue) = (&self.w.flaky_forge, &self.w.flaky_queue);
        for count in [
            &forge.fail_opens,
            &forge.lose_open_answers,
            &forge.fail_closes,
            &forge.lose_close_answers,
            &forge.fail_commits,
            &forge.lose_commit_answers,
            &forge.fail_comments,
            &queue.fail_acks,
            &queue.fail_publishes,
        ] {
            count.store(0, Ordering::SeqCst);
        }
        if tidy(&self.w).await {
            self.story.push("a person tidies the tree".into());
        }
        let engine = &self.w.engine;
        let mut quiet = 0;
        for _ in 0..60 {
            self.w.redeliver().await;
            let planned = engine.run_pipeline().await.map_err(|e| e.to_string())?;
            let reviewed = engine.run_review().await.map_err(|e| e.to_string())?;
            for pr in &reviewed.waiting {
                // It can be closed by now.
                let _ = engine.approve_change(&lead(), pr, true, "yes").await;
            }
            let kept = engine.run_upkeep().await.map_err(|e| e.to_string())?;
            self.w.clock.advance(Duration::minutes(6));
            let idle = planned.events == 0
                && kept.prs.is_empty()
                && self.open().await.is_empty()
                && self.w.queue.depth().await.unwrap() == 0;
            quiet = if idle { quiet + 1 } else { 0 };
            if quiet == 2 {
                if self.w.store.list_holds().await.unwrap().is_empty() {
                    return Ok(());
                }
                // The reminder comes first. Then nothing is left of them.
                for _ in 0..2 {
                    self.w.clock.advance(Duration::days(8));
                    engine.run_upkeep().await.map_err(|e| e.to_string())?;
                }
                quiet = 0;
            }
        }
        Err(format!(
            "the work never ends, open: {:?}",
            self.open().await
        ))
    }

    /// No node has too many cards or child nodes, and none has too few cards
    /// that fit into another one. A node that people did not want to change
    /// waits until its size changed by more than a quarter.
    async fn limits(&mut self) {
        let main = main_branch(&self.w).await;
        let left = self.w.store.kv_list("left").await.unwrap();
        let left: BTreeMap<String, _> = left.into_iter().collect();
        for id in main.nodes.keys() {
            let nodes = main.nodes.values();
            let nodes = nodes.filter(|n| n.parent.as_ref() == Some(id)).count();
            let cards = main.cards.iter();
            let cards = cards.filter(|(n, p)| n == id && !p.deleted).count();
            let then = left.get(&format!("node:{id}")).and_then(|v| v.as_u64());
            let waits = |then: u64| nodes.max(cards).abs_diff(then as usize) * 4 <= then as usize;
            if (nodes > MOST || cards > MOST) && !then.is_some_and(waits) {
                self.wrong
                    .push(format!("{id} has {nodes} nodes and {cards} cards"));
            }
            let node = &main.nodes[id];
            // Also those of deleted cards.
            let lines = |id: &NodeId| main.cards.iter().filter(|(n, _)| n == id).count();
            let leaf = |id: &NodeId| !main.nodes.values().any(|n| n.parent.as_ref() == Some(id));
            let free = !node.fixed && node.parent.is_some() && leaf(id);
            let mut beside = main.nodes.values().filter(|n| {
                n.id != *id
                    && n.parent == node.parent
                    && leaf(&n.id)
                    && lines(&n.id) + lines(id) <= MOST
            });
            let fits = lines(id) == 0 || beside.next().is_some();
            if free && lines(id) < self.least && fits && !then.is_some_and(waits) {
                self.wrong
                    .push(format!("{id} has only {} cards", lines(id)));
            }
        }
    }

    /// What people asked for has happened, and no event got lost.
    async fn promises(&mut self) {
        let store = &self.w.store;
        let cards = all_cards(&self.w).await;
        let named_by = |key: &str| {
            let named = |c: &&CardRecord| c.content.source_keys().any(|k| k == key);
            cards.iter().filter(named).map(|c| &c.content.id).next()
        };
        for said in &self.said {
            let key = said.event.key();
            if said.off_the_record {
                if let Some(card) = named_by(&key).filter(|_| !self.refused) {
                    self.wrong
                        .push(format!("{card} names {key}, which is off the record"));
                }
                continue;
            }
            match doc(&self.w, &key).await.outcome {
                SourceOutcome::Rejected if !self.refused => {
                    self.wrong
                        .push(format!("{key} is rejected, but nobody refused it"));
                }
                // The owner decides about a hint on a card that is gone.
                SourceOutcome::Held { hold, .. } => {
                    let hold = store.get_hold(&hold).await.unwrap();
                    let why = hold.map(|h| h.detail).unwrap_or_default();
                    if said.event.hints.is_none() || !why.contains("not found: card") {
                        self.wrong.push(format!("{key} is held: {why}"));
                    }
                }
                _ => {}
            }
        }
        for card in &cards {
            let id = &card.content.id;
            let status = card.pointer.status;
            if !self.refused && self.deleted.contains(id) {
                self.wrong.push(format!("{id} is not deleted"));
            }
            if !self.refused && self.hidden.contains(id) && status != CardStatus::Quarantined {
                self.wrong.push(format!("{id} is {status:?}, not hidden"));
            }
            let from = |s: &&Said| card.content.source_keys().any(|k| k == s.event.key());
            let from: Vec<&Said> = self.said.iter().filter(from).collect();
            let decided = from.iter().any(|s| s.decided);
            let is_decided = match status {
                CardStatus::Active | CardStatus::Conflict => true,
                CardStatus::Proposed => false,
                CardStatus::Superseded | CardStatus::Quarantined => continue,
            };
            if !from.is_empty() && is_decided != decided {
                self.wrong
                    .push(format!("{id} is {status:?}, decided: {decided}"));
            }
        }
    }

    /// Each subject has one answer, or answers that name each other. The last
    /// decision is one of them.
    async fn answers(&mut self) {
        let mut cards = all_cards(&self.w).await;
        cards.retain(|c| matches!(c.pointer.status, CardStatus::Active | CardStatus::Conflict));
        for (subject, name) in SUBJECTS.iter().enumerate() {
            let mut now: BTreeMap<&CardId, &CardRecord> = BTreeMap::new();
            for card in cards.iter().filter(|c| c.content.what.contains(name)) {
                for (id, other) in &now {
                    if !card.pointer.conflicts_with.contains(id) {
                        let (a, b) = (&card.content.what, &other.content.what);
                        self.wrong.push(format!("two answers: {a} and {b}"));
                    }
                }
                now.insert(&card.content.id, card);
            }
            let decisions = self.said.iter();
            let decisions =
                decisions.filter(|s| s.subject == subject && s.decided && !s.off_the_record);
            let Some(last) = decisions.max_by_key(|s| s.event.time) else {
                if !now.is_empty() {
                    self.wrong.push(format!("nobody decided the {name}"));
                }
                continue;
            };
            let value = VALUES[last.value];
            let counts = now.values().any(|c| c.content.what.contains(value));
            if !counts && !self.refused && !self.hid {
                let key = last.event.key();
                self.wrong
                    .push(format!("the {name} is not {value}, but {key} said so"));
            }
        }
    }

    /// The whole story, for the message of a failure.
    async fn tell(&self) -> String {
        let mut out = self.wrong.join("\n");
        for line in &self.story {
            out.push_str(&format!("\n  {line}"));
        }
        for card in all_cards(&self.w).await {
            let pointer = serde_json::to_string(&card.pointer).unwrap();
            out.push_str(&format!("\n  {}: {pointer}", card.content.what));
        }
        for line in done(&self.w).await {
            out.push_str(&format!("\n  {line}"));
        }
        out
    }
}

/// `YGG_TEST_EXPLORE=300` tries 300 histories. `YGG_TEST_SEED=17` tries only
/// this one. Both together try 300 histories from 17 on.
#[test]
fn everything_fits_together_after_random_histories() {
    let var = |name: &str| std::env::var(name).ok().map(|v| v.parse::<u64>().unwrap());
    let (first, count) = (var("YGG_TEST_SEED"), var("YGG_TEST_EXPLORE"));
    let count = count.unwrap_or(if first.is_some() { 1 } else { 12 });
    let first = first.unwrap_or(0);
    let seeds: Vec<u64> = (first..first + count).collect();
    let next = AtomicUsize::new(0);
    let wrong = Mutex::new(Vec::new());
    std::thread::scope(|s| {
        for _ in 0..3 {
            s.spawn(|| {
                while let Some(seed) = seeds.get(next.fetch_add(1, Ordering::SeqCst)) {
                    let rt = tokio::runtime::Builder::new_current_thread();
                    let rt = { rt }.enable_all().build().unwrap();
                    rt.block_on(async {
                        let history = Box::pin(History::run(*seed)).await;
                        if !history.wrong.is_empty() {
                            let story = history.tell().await;
                            wrong.lock().unwrap().push(format!("seed {seed}: {story}"));
                        }
                    });
                }
            });
        }
    });
    let wrong = wrong.into_inner().unwrap();
    assert!(
        wrong.is_empty(),
        "{} of {} histories end wrong\n\n{}",
        wrong.len(),
        seeds.len(),
        wrong.join("\n\n")
    );
}
