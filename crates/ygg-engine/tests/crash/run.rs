//! One story: two processes that work, people who act, and what is left in the
//! end.

use super::faults::{Faults, Plan, Slot};
use super::forge::{MemoryForge, Pr, Repo};
use crate::common::*;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use ygg_core::card::Pointer;
use ygg_core::event::{Event, EventKind, Link};
use ygg_core::ids::{CardId, ContentHash};
use ygg_core::ports::{
    AuditQuery, Clock, Forge, ManualClock, NewPr, PrState, Queue, SourceOutcome, Store, Writer,
};
use ygg_core::repo::{CardsFile, FileChange, parse_node};
use ygg_core::tree::{RepoPath, cards_file, classify};
use ygg_core::{Error, Result};
use ygg_engine::{Actor, Engine, Models, PipelineReport, ReviewReport, Reviewer};
use ygg_models::{BaselineDecider, HashEmbedder};
use ygg_queue::EmbeddedQueue;
use ygg_store::MemoryStore;

/// Two processes on one store, queue and forge. The first one does all the
/// work until it stops. Then the second one goes on.
pub struct Run {
    pub store: Arc<Slot<MemoryStore>>,
    pub queue: Arc<Slot<EmbeddedQueue>>,
    pub forge: Arc<Slot<MemoryForge>>,
    pub faults: Arc<Faults>,
    clock: Arc<ManualClock>,
    notices: Arc<Recorder>,
    /// What the writer and the first reviewer say.
    pub writer: Arc<Script>,
    pub reviewer: Arc<SlowWriter>,
    /// The last two have another embedding model.
    processes: [Arc<Engine>; 4],
    /// The process that works now.
    now: usize,
    /// Something went wrong, and time has not gone on since.
    troubled: bool,
    /// The keys of all events.
    events: BTreeSet<String>,
    /// Words that must be nowhere in the end.
    pub gone: Vec<&'static str>,
    first: First,
    dir: tempfile::TempDir,
}

/// Which worker comes first after trouble. The pipeline can wait for its
/// window of up to an hour, or for nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum First {
    MergeBot,
    Pipeline,
}

/// Where a story starts.
pub struct Start {
    store: Vec<u8>,
    repo: Repo,
    at: DateTime<Utc>,
    events: BTreeSet<String>,
}

/// What the cards, the events, the holds and the notices say, by name.
pub type Picture = BTreeMap<String, String>;

impl Run {
    pub async fn new(setup: Setup, first: First) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let at = DateTime::parse_from_rfc3339("2026-12-10T09:00:00Z").unwrap();
        let clock = Arc::new(ManualClock::new(at.with_timezone(&Utc)));
        let store = MemoryStore::open(dir.path().join("store.json"), clock.clone()).unwrap();
        let faults = Arc::new(Faults::default());
        let store = Slot::new(&faults, store);
        let queue = Slot::new(&faults, EmbeddedQueue::in_memory());
        let forge = Slot::new(&faults, MemoryForge::default());
        let notices = Arc::new(Recorder::default());
        let (writer, writes) = ScriptedWriter::new("writer");
        let reviewer = SlowWriter::new(0);
        let with = |name: &str, writer: Arc<dyn Writer>| Reviewer {
            name: name.into(),
            vendor: format!("vendor-{name}"),
            writer,
        };
        let reviewers = reviewers(reviewer.clone()).into_iter();
        let models = Models {
            decider: Arc::new(BaselineDecider),
            confidential: Arc::new(BaselineDecider),
            writer,
            embedder: Arc::new(HashEmbedder),
            reviewers: reviewers.map(|(n, w)| (n.clone(), with(&n, w))).collect(),
            auditor: setup.auditor.map(|w| with("auditor", w)),
        };
        let processes = [0, 1, 2, 3].map(|n| {
            let mut models = models.clone();
            if n > 1 {
                models.embedder = Arc::new(NewModel);
            }
            Arc::new(Engine::new(
                store.of(n),
                queue.of(n),
                forge.of(n),
                models,
                notices.clone(),
                clock.clone(),
            ))
        });
        let init = processes[0].init_repo_with("Test Org", seed(), &setup.policy);
        init.await.unwrap();
        for other in &processes[1..] {
            other.start().await.unwrap();
        }
        processes[0].check_embedder(false).await.unwrap();
        Self {
            store,
            queue,
            forge,
            faults,
            clock,
            notices,
            writer: writes,
            reviewer,
            processes,
            now: 0,
            troubled: false,
            events: BTreeSet::new(),
            gone: Vec::new(),
            first,
            dir,
        }
    }

    pub fn save(&self) -> Start {
        self.store.get().flush().unwrap();
        let file = self.dir.path().join("store.json");
        Start {
            store: std::fs::read(file).unwrap(),
            repo: self.forge.get().repo().clone(),
            at: self.clock.now(),
            events: self.events.clone(),
        }
    }

    /// Go back to the start of the story.
    pub async fn rewind(&mut self, start: &Start) {
        self.clock.advance(start.at - self.clock.now());
        let file = self.dir.path().join("store.json");
        std::fs::write(&file, &start.store).unwrap();
        let store = MemoryStore::open(file, self.clock.clone());
        self.store.put(store.unwrap());
        self.queue.put(EmbeddedQueue::in_memory());
        self.forge.put(MemoryForge(Mutex::new(start.repo.clone())));
        self.notices.0.lock().unwrap().clear();
        *self.writer.relation.lock().unwrap() = None;
        self.reviewer.trouble.lock().unwrap().clear();
        self.events = start.events.clone();
        self.gone.clear();
        self.now = 0;
        self.troubled = false;
        for engine in &self.processes {
            // A process reads the policy again when another one has moved on.
            // That takes longer than the story, and the policy is the same.
            let seen = json!(engine.loaded().head);
            let store = self.store.get();
            store.kv_put("sync", "main", seen).await.unwrap();
            engine.sync().await.unwrap();
        }
    }

    pub fn goes_wrong(&self, plan: Plan) {
        *self.faults.plan.lock().unwrap() = Some(plan);
        *self.faults.hit.lock().unwrap() = None;
    }

    /// Time goes by.
    pub async fn wait(&self, seconds: u64) {
        let by = ChronoDuration::seconds(i64::try_from(seconds).unwrap());
        self.clock.advance(by);
        tokio::time::advance(Duration::from_secs(seconds)).await;
    }

    /// Work of a process. `None`: it stopped in the middle.
    async fn work<T>(&mut self, work: impl AsyncFnOnce(&Engine) -> T) -> Option<T> {
        let before = self.faults.plan.lock().unwrap().is_some();
        let engine = self.processes[self.now].clone();
        let mut pass = Box::pin(work(&engine));
        let mut done = tokio::select! {
            biased;
            () = self.faults.died.notified() => None,
            done = &mut pass => Some(done),
        };
        let sleeps = done.is_none() && self.faults.asleep.load(Ordering::SeqCst) > 0;
        if done.is_none() {
            self.now ^= 1;
        }
        if sleeps {
            // Another process does all the work. Then this one wakes up.
            self.wait(301).await;
            Box::pin(self.passes()).await;
            self.faults.asleep.store(0, Ordering::SeqCst);
            self.faults.awake.notify_waiters();
            done = Some(pass.await);
        }
        self.faults.dead.store(false, Ordering::SeqCst);
        self.faults.away.store(false, Ordering::SeqCst);
        self.troubled = before && self.faults.plan.lock().unwrap().is_none();
        done
    }

    /// A lease and a message of a process that stopped come free after five
    /// minutes. The merge bot looks every 30 seconds, the pipeline once an
    /// hour, or it looks all the time.
    async fn time_heals(&mut self) {
        if !std::mem::take(&mut self.troubled) {
            return;
        }
        match self.first {
            First::MergeBot => {
                for seconds in [301, 30, 30, 660, 30] {
                    self.wait(seconds).await;
                    self.review().await;
                }
            }
            First::Pipeline => {
                self.wait(301).await;
                self.pipeline().await;
            }
        }
    }

    /// A person asks until there is an answer. The merge bot works meanwhile.
    /// "Not now" is an answer when it comes three times.
    pub async fn ask<T>(&mut self, ask: impl AsyncFn(&Engine) -> Result<T>) -> Result<T> {
        let mut not_now = 0;
        for _ in 0..20 {
            let answer = self.work(&ask).await;
            self.time_heals().await;
            match answer {
                None => {}
                Some(Err(Error::Conflict(_))) if not_now < 2 => not_now += 1,
                Some(Err(e)) if e.is_retryable() && not_now < 2 => {}
                Some(answer) => return answer,
            }
            self.wait(60).await;
            Box::pin(self.review()).await;
        }
        self.give_up("no answer").await
    }

    /// An event of two people comes in.
    pub async fn say(&mut self, key: &str, team: &str, text: &str) {
        let (source, id) = key.split_once(':').unwrap();
        let event = Event {
            source: source.into(),
            kind: EventKind::Chat,
            id: id.into(),
            time: self.clock.now(),
            people: vec!["emp-1".into(), "emp-2".into()],
            lang: Some("en".into()),
            team: Some(team.into()),
            title: None,
            content: text.into(),
            links: vec![Link::new(source, format!("https://{source}.example/{id}"))],
            hints: None,
            submitted_by: None,
        };
        self.events.insert(key.into());
        let connector = Actor::system("connector");
        let sent = self.ask(async |e| e.submit(&connector, event.clone()).await);
        sent.await.unwrap();
    }

    /// All processes stop. They start again with another embedding model, and a
    /// person runs the job for it.
    pub async fn new_model(&mut self) {
        self.now = 2;
        // The leases of the old ones run out.
        self.wait(301).await;
        let done = self.ask(async |e| e.reembed().await).await;
        done.unwrap();
    }

    /// One pass of the pipeline. After an error the next pass goes on. When the
    /// change to another embedding model did not end, a person runs the job.
    pub async fn pipeline(&mut self) -> PipelineReport {
        let pass = async |e: &Engine| match e.run_pipeline().await {
            Err(Error::Unavailable(_)) => {
                e.reembed().await?;
                e.run_pipeline().await
            }
            done => done,
        };
        let done = self.work(pass).await;
        done.and_then(Result::ok).unwrap_or_default()
    }

    /// One pass of the merge bot. After an error the next pass goes on.
    async fn review(&mut self) -> ReviewReport {
        let done = self.work(async |e| e.run_review().await).await;
        done.and_then(Result::ok).unwrap_or_default()
    }

    /// The pipeline reads what is new, but the store does not take the record of
    /// this event. After that only the merge bot works, for some hours.
    pub async fn without_the_record_of(&mut self, key: &str) {
        *self.faults.unrecorded.lock().unwrap() = Some(key.into());
        self.pipeline().await;
        *self.faults.unrecorded.lock().unwrap() = None;
        for _ in 0..4 {
            self.review().await;
            self.wait(3600).await;
        }
    }

    /// The workers run until nothing moves any more.
    pub async fn passes(&mut self) {
        let mut quiet = 0;
        for _ in 0..40 {
            let p = self.pipeline().await;
            self.time_heals().await;
            let r = self.review().await;
            self.time_heals().await;
            // An event can wait for a pull request that waits for a person.
            let depth = self.queue.get().depth().await.unwrap();
            let idle = p.events == p.deferred
                && depth == p.deferred as u64
                && r.merged.is_empty()
                && r.rejected.is_empty()
                && r.rebuilt.is_empty()
                && r.escalated.is_empty();
            quiet = if idle { quiet + 1 } else { 0 };
            if quiet == 2 {
                return;
            }
            self.wait(60).await;
        }
        self.give_up("the system does not come to rest").await
    }

    async fn give_up(&self, why: &str) -> ! {
        self.tell().await;
        panic!("{why} after trouble at {:?}", self.faults.hit.lock());
    }

    /// Print what happened, to find out why.
    pub async fn tell(&self) {
        let store = self.store.get();
        eprintln!("{:#?}", self.picture().await);
        eprintln!("{:#?}", store.list_prs(false).await.unwrap());
        for (id, pr) in &self.forge.get().repo().prs {
            eprintln!("{id}: {:?} {}", pr.info, pr.comments.join("\n"));
        }
        let query = AuditQuery {
            limit: Some(100),
            ..AuditQuery::default()
        };
        for a in store.audit_query(&query).await.unwrap() {
            eprintln!("{} {} {} {}", a.at, a.action, a.target, a.detail);
        }
    }

    /// One pass of the upkeep. It comes every hour, so what went wrong is done
    /// then.
    pub async fn upkeep(&mut self) {
        let _ = self.work(async |e| e.run_upkeep().await).await;
        let again = self.troubled;
        self.time_heals().await;
        if again {
            self.wait(3600).await;
            let _ = self.work(async |e| e.run_upkeep().await).await;
        }
    }

    /// The story is over. What is there now, and three days later? Gives two
    /// pictures and everything that is wrong.
    pub async fn end(&mut self) -> (Vec<Picture>, Vec<String>) {
        self.passes().await;
        let mut pictures = vec![self.picture().await];
        self.wait(73 * 3600).await;
        for _ in 0..2 {
            self.upkeep().await;
            self.passes().await;
        }
        let mut later = self.picture().await;
        later.extend(self.records());
        pictures.push(later);
        let mut bad = Vec::new();
        self.quiet(&mut bad).await;
        self.leftovers(&mut bad).await;
        self.same_as_main(&mut bad).await;
        self.nowhere(&mut bad);
        (pictures, bad)
    }

    /// All that the store keeps.
    fn stored(&self) -> String {
        self.store.get().flush().unwrap();
        std::fs::read_to_string(self.dir.path().join("store.json")).unwrap()
    }

    /// What must be gone is not in the store and in no description.
    fn nowhere(&self, bad: &mut Vec<String>) {
        let mut all = vec![("the store".to_string(), self.stored())];
        for (id, pr) in &self.forge.get().repo().prs {
            all.push((format!("the description of {id}"), pr.body.clone()));
        }
        for word in &self.gone {
            for (place, text) in &all {
                for (at, _) in text.match_indices(word).take(3) {
                    let from = (0..=at.saturating_sub(200)).rev();
                    let from = from.into_iter().find(|i| text.is_char_boundary(*i));
                    let near: String = text[from.unwrap_or(0)..].chars().take(260).collect();
                    bad.push(format!("{word:?} is still in {place}: {near}"));
                }
            }
        }
    }

    /// The cards of an event.
    pub async fn cards(&self, key: &str) -> Vec<CardId> {
        let doc = self.store.get().get_source(key).await.unwrap();
        match doc.map(|d| d.outcome) {
            Some(SourceOutcome::Carded { cards, .. }) => cards,
            _ => Vec::new(),
        }
    }

    /// A person changes a pointer in the forge and merges this at once.
    pub async fn edit(&self, id: &CardId, change: impl FnOnce(&mut Pointer)) {
        let card = self.store.get().get_card(id).await.unwrap().unwrap();
        let path = cards_file(&card.node, &card.node);
        let forge = self.forge.get();
        let base = forge.head().await.unwrap().unwrap();
        let bytes = forge.read(&base, &path).await.unwrap().unwrap();
        let mut file = CardsFile::parse(&bytes).unwrap();
        let mut pointer = file.iter().find(|p| p.id == *id).unwrap().clone();
        change(&mut pointer);
        file.put(pointer);
        let new = NewPr {
            branch: format!("by-hand/{id}"),
            base,
            title: "By hand".into(),
            body: String::new(),
            message: "By hand".into(),
            author: None,
            changes: vec![FileChange {
                path,
                content: Some(file.to_bytes()),
            }],
        };
        let pr = forge.open_pr(new).await.unwrap();
        forge.merge(&pr, "By hand").await.unwrap();
    }

    /// A lead says yes to everything that waits for the leads.
    pub async fn vote(&mut self) {
        self.say_to_all(true).await;
    }

    /// A lead says no to everything that waits for the leads.
    pub async fn refuse(&mut self) {
        self.say_to_all(false).await;
    }

    async fn say_to_all(&mut self, yes: bool) {
        let queue = self.ask(async |e| e.review_queue(&lead()).await).await;
        for pr in queue.unwrap().waiting {
            let vote = async |e: &Engine| e.approve_change(&lead(), &pr.id, yes, "because").await;
            let _ = self.ask(vote).await;
        }
    }

    /// Somebody who was there reports the card of an event.
    pub async fn report(&mut self, key: &str) {
        let card = self.cards(key).await.remove(0);
        let person = Actor::member("emp-1");
        let ask = async |e: &Engine| e.flag_card(&person, &card, "not what we said").await;
        let _ = self.ask(ask).await;
    }

    /// A person takes an event off the record.
    pub async fn off_the_record(&mut self, key: &str) {
        let (source, id) = key.split_once(':').unwrap();
        let person = Actor::member("emp-1");
        let ask = async |e: &Engine| e.off_the_record(&person, source, id).await;
        self.ask(ask).await.unwrap();
    }

    /// The owner lets everything through that is held.
    pub async fn release(&mut self) {
        self.resolve(true).await;
    }

    /// The owner refuses everything that is held.
    pub async fn discard(&mut self) {
        self.resolve(false).await;
    }

    async fn resolve(&mut self, yes: bool) {
        // By then the owner heard about it, also when a process stopped.
        self.wait(3600).await;
        self.upkeep().await;
        let admin = World::admin();
        let queue = self.ask(async |e| e.review_queue(&admin).await).await;
        for hold in queue.unwrap().holds {
            let say = async |e: &Engine| e.resolve_hold(&admin, &hold.id, yes, "because").await;
            let _ = self.ask(say).await;
        }
    }

    /// What the cards, the events, the holds and the notices say. Nothing in
    /// it depends on the time or on the number of a pull request.
    async fn picture(&self) -> Picture {
        let mut out = Picture::new();
        let store = self.store.get();
        for node in store.nodes().await.unwrap() {
            for card in store.cards_in_node(&node.id).await.unwrap() {
                let mut p = card.pointer.clone();
                // The hash covers the time of the card.
                p.hash = ContentHash::of(&0).unwrap();
                let c = &card.content;
                let text = (&node.id, p, &c.what, &c.why, &c.people, &c.links);
                let hidden = card.hidden;
                out.insert(format!("card {}", c.id), format!("{text:?} {hidden}"));
            }
            out.insert(format!("node {}", node.id), format!("{node:?}"));
        }
        for key in &self.events {
            let doc = store.get_source(key).await.unwrap();
            let text = doc.map(|mut d| {
                if let SourceOutcome::Carded { pr, .. } = &mut d.outcome {
                    *pr = None;
                }
                format!("{:?}, text: {}", d.outcome, d.event.is_some())
            });
            out.insert(format!("event {key}"), text.unwrap_or_default());
        }
        for hold in store.list_holds().await.unwrap() {
            let cards: Vec<&CardId> = hold.cards.iter().map(|c| &c.id).collect();
            let event = hold.event.map(|e| e.key());
            let name = format!("hold {:?} {event:?} {cards:?}", hold.reason);
            *out.entry(name).or_default() += "x";
        }
        for notice in self.notices.0.lock().unwrap().iter() {
            let about = notice.detail.get("card").or(notice.detail.get("event"));
            let name = format!("notice {} {about:?}", notice.kind);
            out.insert(name, "sent".into());
        }
        out
    }

    /// What the audit log tells about, and how many notes there are of each
    /// kind.
    fn records(&self) -> Picture {
        let all: Value = serde_json::from_str(&self.stored()).unwrap();
        let entries = all["audit"].as_array().unwrap().iter();
        let actions = entries.map(|e| e["action"].as_str().unwrap());
        // After trouble a card can take another way to the main branch.
        let ways = ["pr.", "off_the_record.drop"];
        let mut out: Picture = actions
            .filter(|a| !ways.iter().any(|w| a.starts_with(w)))
            .map(|a| (format!("audit {a}"), "written".into()))
            .collect();
        for (name, notes) in all["kv"].as_object().unwrap() {
            let count = notes.as_object().unwrap().len();
            // A change that counts twice renews a summary earlier.
            if count > 0 && name != "dirty" {
                out.insert(format!("notes {name}"), count.to_string());
            }
        }
        out
    }

    /// More passes tell nobody anything new.
    async fn quiet(&mut self, bad: &mut Vec<String>) {
        let count = |run: &Self| {
            let forge = run.forge.get();
            let repo = forge.repo();
            let comments: usize = repo.prs.values().map(|p| p.comments.len()).sum();
            (run.notices.kinds(), repo.prs.len(), comments)
        };
        let before = count(self);
        for _ in 0..2 {
            self.wait(3700).await;
            self.review().await;
            self.upkeep().await;
        }
        let after = count(self);
        if before != after {
            bad.push(format!("it never ends: {before:?}, then {after:?}"));
        }
    }

    /// Nothing waits, and no note is left that could stop something later.
    async fn leftovers(&self, bad: &mut Vec<String>) {
        let (store, forge) = (self.store.get(), self.forge.get());
        let depth = self.queue.get().depth().await.unwrap();
        if depth > 0 {
            bad.push(format!("{depth} messages in the queue"));
        }
        for ns in ["again", "votes", "asked", "otr.todo", "failures"] {
            for (key, value) in store.kv_list(ns).await.unwrap() {
                bad.push(format!("a note is left: {ns} {key:?} {value}"));
            }
        }
        let dim = self.processes[self.now].models.embedder.dim();
        let all: Value = serde_json::from_str(&self.stored()).unwrap();
        for (hash, version) in all["versions"].as_object().unwrap() {
            let length = version["embedding"].as_array().unwrap().len();
            if length != dim {
                bad.push(format!("a vector of length {length}: {hash}"));
            }
        }
        let later = self.clock.now() + ChronoDuration::days(1);
        for (hash, pr) in store.staged_before(later).await.unwrap() {
            bad.push(format!("staged text is left: {hash} of {pr:?}"));
        }
        for r in store.list_prs(true).await.unwrap() {
            bad.push(format!("open on record: {} {}", r.id, r.title));
        }
        let repo = forge.repo().clone();
        for Pr { info, .. } in repo.prs.values() {
            let record = store.get_pr(&info.id).await.unwrap();
            let state = record.as_ref().map(|r| r.state);
            // Someone can merge or close one before we ever saw it.
            let unseen = record.is_none() && info.state != PrState::Open;
            if state != Some(info.state) && !unseen {
                let state = info.state;
                bad.push(format!("{state:?} in the forge, on record: {record:?}"));
            }
        }
    }

    /// The store says the same as the main branch.
    async fn same_as_main(&self, bad: &mut Vec<String>) {
        let store = self.store.get();
        let repo = self.forge.get().repo().clone();
        let (mut nodes, mut cards) = (BTreeMap::new(), Vec::new());
        for (path, bytes) in repo.files(repo.main.as_ref().unwrap()).unwrap() {
            match classify(path) {
                RepoPath::Node { id, .. } => {
                    nodes.insert(id, parse_node(bytes).unwrap());
                }
                RepoPath::Cards { id, .. } => {
                    let file = CardsFile::parse(bytes).unwrap();
                    cards.extend(file.iter().map(|p| (id.clone(), p.clone())));
                }
                _ => {}
            }
        }
        let stored = store.nodes().await.unwrap();
        if stored.iter().ne(nodes.values()) {
            bad.push(format!("nodes: main {nodes:?}, store {stored:?}"));
        }
        for (node, pointer) in &cards {
            let card = store.get_card(&pointer.id).await.unwrap();
            let card = card.map(|c| (c.node, c.pointer));
            let main = (!pointer.deleted).then(|| (node.clone(), pointer.clone()));
            if card != main {
                bad.push(format!("card: main {main:?}, store {card:?}"));
            }
        }
        let live = cards.iter().filter(|(_, p)| !p.deleted).count();
        let stored = store.card_count().await.unwrap();
        if stored != live as u64 {
            bad.push(format!("{live} cards on main, {stored} in the store"));
        }
    }
}
