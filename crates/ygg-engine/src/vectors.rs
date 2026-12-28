//! The search vectors, and the model that made them.
//!
//! The vectors of two embedding models do not fit together. So the store has a
//! note with the name of the model. A process with another one gives the store
//! no vectors.
//!
//! A new model starts with no vectors at all: the store forgets the old ones.
//! Then the texts get new ones, in batches. Until all have one, the pipeline
//! takes no events, because it compares a new decision with all others. The
//! merge bot waits with a change that it must compare. Reading goes on. The
//! search by meaning finds the texts that have their vector.

use crate::engine::Engine;
use crate::keep::Lease;
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::Ordering;
use std::time::Duration;
use ygg_core::card::CardContent;
use ygg_core::ids::ContentHash;
use ygg_core::ports::{Embedder, SearchScope, Store};
use ygg_core::{Error, Result};

/// The place of the note. `yggd` made it first.
const NS: &str = "yggd";
const KEY: &str = "embedder";

/// The end of the note while the store forgets the vectors. No model has such a
/// name, so nobody gives the store a vector then.
const UNFINISHED: &str = " (the change to another model did not end)";

/// The name of a model that left no note.
const UNKNOWN: &str = "that nobody noted";

/// The lease of the server that works on the vectors.
pub(crate) const VECTORS: &str = "vectors";

/// How many texts get their vector at a time. What a process that stops has not
/// saved yet is done again.
const BATCH: usize = 64;

/// The place of a second note, see [`Trouble`].
const TROUBLE: &str = "embedder.trouble";

/// A text as long as that of a normal card. A server that does not read it now
/// says nothing about any other text. One word is not enough for that: a server
/// that is busy, or short of memory, can still read a word.
const SAMPLE: &str = "\
We keep the old report for one more year. The new report shows the same numbers, \
but some teams still read the old one each Monday, and they need time to change \
their own lists. From the first of March, new lists use only the new report. The \
team that owns the old report answers questions about it and repairs mistakes, but \
adds nothing. We talked about a shorter time. Two teams said that they cannot \
change before the end of the year, because one of their people is away until June. \
After that year the old report goes away, and a link on its page leads to the new \
one. Nobody needs to do anything today.";

/// So often the model server can fail with one text while it works with others.
/// Then the text gets no vector. The pipeline tries about once a minute.
const TRIES: u64 = 30;
/// The store forgets the failed tries after this time. Many texts that are too
/// long for a slow server need days for their tries.
const TRIES_TTL: Duration = Duration::from_secs(30 * 86_400);

/// So often a server says of one text that it cannot read it, or fails with a
/// new one. Each time it reads the sample after that.
const REFUSALS: usize = 3;
/// So often a server can go down with the texts of a new event. That is on
/// record for this time.
const DOWN: u64 = 3;
const DOWN_TTL: Duration = Duration::from_secs(2 * 86_400);

/// The work ends for now after so many texts that failed. Each can cost a
/// minute, and the admins hear of it at the end.
const MOST_FAILED: usize = 10;

/// Texts that did not work this time, with the card and the reason.
type Failed = BTreeMap<ContentHash, String>;

/// What a pass that did not end well leaves for the next one.
#[derive(Default, serde::Serialize, serde::Deserialize)]
struct Trouble {
    /// A batch did not work, and nobody knows why. So its texts go one by one.
    alone: bool,
    /// The model did not read these texts. They come last, so that no other
    /// text waits for their tries.
    last: BTreeSet<ContentHash>,
}

/// What [`Engine::reembed`] did.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ReembedReport {
    /// The embedding model of this process.
    pub model: String,
    /// The model that the store had before. The same when nothing changed.
    pub before: Option<String>,
    /// Texts that got a vector.
    pub made: usize,
    /// Texts that the model cannot read, or that somebody changed in the
    /// database. The search by meaning does not find them. The next call tries
    /// them again.
    pub refused: usize,
    /// Texts that have no vector yet.
    pub left: u64,
}

/// The name of a model in the note.
fn name_of(embedder: &dyn Embedder) -> String {
    format!("{} (dim {})", embedder.id(), embedder.dim())
}

/// The model of the vectors in the store. `None` for a store from before the
/// first start.
async fn noted(store: &dyn Store) -> Result<Option<String>> {
    let note = store.kv_get(NS, KEY).await?;
    Ok(note.and_then(|v| v.as_str().map(str::to_string)))
}

/// An error when another model made the vectors in the store. Call this before
/// a new vector goes in.
pub(crate) async fn check_model(store: &dyn Store, embedder: &dyn Embedder) -> Result<()> {
    let ours = name_of(embedder);
    match noted(store).await? {
        Some(model) if model != ours => Err(Error::Unavailable(format!(
            "the embedding model of the store is {model}, and this process still works with {ours}: restart it with the new config"
        ))),
        _ => Ok(()),
    }
}

impl Engine {
    /// Call this at the start, before any work. When another embedding model
    /// made the search vectors, `take` says whether this process takes them all
    /// away, so that its model makes new ones. For that, the model must answer.
    /// Else that is an error. A store without texts has nothing to lose, and
    /// nobody is asked.
    pub async fn check_embedder(&self, take: bool) -> Result<()> {
        let ours = name_of(&*self.models.embedder);
        let model = match noted(&*self.store).await? {
            Some(model) if model == ours => return Ok(()),
            Some(model) => model,
            None if self.vectors_fit().await? => {
                return self.store.kv_put(NS, KEY, json!(ours)).await;
            }
            None => UNKNOWN.into(),
        };
        let empty = !self.store.has_versions().await?;
        if take && !empty {
            self.server_works().await?;
        }
        if take || empty {
            return self.on_vectors(async || self.take_model().await).await;
        }
        let back = match model.ends_with(UNFINISHED) {
            true => "",
            false => ". Or put the old model back into the config",
        };
        Err(Error::invalid(format!(
            "the search vectors in the store are from the embedding model {model}, but the config names {ours}. The vectors of two models do not fit together. To change to the new model, stop all yggd processes and run yggd job reembed --config <file>{back}"
        )))
    }

    /// A store without a note can hold vectors of a length that is not ours.
    async fn vectors_fit(&self) -> Result<bool> {
        let any = vec![1.0; self.models.embedder.dim()];
        let near = self.store.search_vector(&any, 1, SearchScope::default());
        match near.await {
            Err(Error::Invalid(_)) => Ok(false),
            near => near.map(|_| true),
        }
    }

    /// Change the search vectors to the embedding model of this process, and
    /// make all that are missing, also those of texts that the model did not
    /// read before. It can stop at any time, and the next call goes on.
    pub async fn reembed(&self) -> Result<ReembedReport> {
        self.server_works().await?;
        let mut report = ReembedReport {
            model: name_of(&*self.models.embedder),
            before: noted(&*self.store).await?,
            ..ReembedReport::default()
        };
        if let Some(before) = &mut report.before {
            before.truncate(before.trim_end_matches(UNFINISHED).len());
        }
        self.on_vectors(async || {
            self.take_model().await?;
            self.store.forget_zero_vectors().await?;
            self.make_vectors(&mut report).await
        })
        .await?;
        report.left = self.store.count_without_vector().await?;
        Ok(report)
    }

    /// Does every text have its vector? Makes the missing ones, unless another
    /// process is at it.
    pub(crate) async fn all_have_vectors(&self) -> Result<bool> {
        check_model(&*self.store, &*self.models.embedder).await?;
        if self.vectors_missing().await?
            && let Some(lease) = Lease::take_vectors(self.unchecked.clone(), &self.instance).await?
        {
            let mut report = ReembedReport::default();
            let done = lease.run(self.make_vectors(&mut report)).await;
            drop(lease);
            self.give_back(VECTORS).await;
            done?;
        }
        Ok(!self.vectors_missing().await?)
    }

    /// True while a text has no vector. A comparison can miss it.
    pub async fn vectors_missing(&self) -> Result<bool> {
        Ok(!self.store.without_vector(1).await?.is_empty())
    }

    /// Long work that can go on later stops soon.
    pub fn stop_soon(&self) {
        self.stopping.store(true, Ordering::Relaxed);
    }

    /// Work on the vectors. Only one process at a time does that, and this one
    /// waits for its turn.
    async fn on_vectors(&self, work: impl AsyncFnOnce() -> Result<()>) -> Result<()> {
        let mut waits = false;
        let lease = loop {
            let lease = Lease::take_vectors(self.unchecked.clone(), &self.instance).await?;
            if let Some(lease) = lease {
                break lease;
            }
            if self.stopping.load(Ordering::Relaxed) {
                return Err(Error::Unavailable("stopped before the work began".into()));
            }
            if !std::mem::replace(&mut waits, true) {
                tracing::info!(
                    "another process works on the search vectors, or it has just stopped: waiting"
                );
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        };
        let done = lease.run(work()).await;
        drop(lease);
        self.give_back(VECTORS).await;
        done
    }

    /// Forget the vectors of another model, and take ours from now on. The
    /// caller holds the lease. After a stop between two steps the note names no
    /// model, so the next start does all of it again.
    async fn take_model(&self) -> Result<()> {
        let ours = name_of(&*self.models.embedder);
        let before = noted(&*self.store).await?;
        if before.as_ref() == Some(&ours) {
            return Ok(());
        }
        let before = before.unwrap_or_default();
        let before = before.trim_end_matches(UNFINISHED);
        let detail = json!({ "before": before, "now": ours });
        self.audit("system", "admin.embedder", "", detail).await;
        let unfinished = json!(format!("{before}{UNFINISHED}"));
        self.store.kv_put(NS, KEY, unfinished).await?;
        self.store.forget_vectors().await?;
        self.store.kv_delete(NS, TROUBLE).await?;
        self.store.kv_put(NS, KEY, json!(ours)).await?;
        tracing::warn!(
            before,
            now = ours,
            "the store has a new embedding model: all texts get a new search vector"
        );
        Ok(())
    }

    /// Make the missing vectors, batch by batch. The caller holds the lease.
    async fn make_vectors(&self, report: &mut ReembedReport) -> Result<()> {
        // Another process can have changed the model right before.
        check_model(&*self.store, &*self.models.embedder).await?;
        let mut failed = Failed::new();
        let note = self.store.kv_get(NS, TROUBLE).await?;
        let note = note.and_then(|v| serde_json::from_value(v).ok());
        let mut trouble: Trouble = note.unwrap_or_default();
        while failed.len() < MOST_FAILED && !self.stopping.load(Ordering::Relaxed) {
            let most = BATCH + trouble.last.len();
            let mut batch = self.store.without_vector(most).await?;
            let is_last = |(hash, _): &(ContentHash, _)| trouble.last.contains(hash);
            if batch.iter().all(is_last) {
                // Texts that somebody deleted since are not among them.
                batch.retain(|(hash, _)| !failed.contains_key(hash));
                trouble.alone = true;
            } else {
                batch.retain(|text| !is_last(text));
            }
            batch.truncate(BATCH);
            if batch.is_empty() {
                trouble.last = failed.keys().cloned().collect();
                break;
            }
            // The store has said already that somebody changed these texts.
            for (hash, _) in batch.extract_if(.., |(hash, text)| text.hash() != *hash) {
                self.refuse(&hash, report).await?;
            }
            if !trouble.alone && !self.all_at_once(&batch, report).await? {
                // One text is enough for that. Or a slow model needs too long
                // for all of them. When one of them takes the server down, this
                // pass ends without an answer. So the next one must know that
                // they go one by one.
                trouble.alone = true;
                self.note_trouble(&trouble).await?;
            }
            if trouble.alone {
                self.one_by_one(&batch, report, &mut failed, &mut trouble)
                    .await?;
                trouble.alone = false;
            }
            tracing::info!(
                made = report.made,
                refused = report.refused,
                "texts got their search vector"
            );
        }
        if trouble.last.is_empty() {
            return self.store.kv_delete(NS, TROUBLE).await;
        }
        self.note_trouble(&trouble).await?;
        if failed.is_empty() {
            return Ok(());
        }
        let n = failed.len();
        let some: Vec<String> = failed.into_values().take(3).collect();
        Err(Error::external(format!(
            "the embedding model works, but not with {n} of the texts. They get more tries. Perhaps they are too long for it: see max_input_chars and timeout_secs of the embedder in the config. {}",
            some.join("; ")
        )))
    }

    async fn note_trouble(&self, trouble: &Trouble) -> Result<()> {
        self.store.kv_put(NS, TROUBLE, json!(trouble)).await
    }

    /// False when the model did not read these texts.
    async fn all_at_once(
        &self,
        batch: &[(ContentHash, CardContent)],
        report: &mut ReembedReport,
    ) -> Result<bool> {
        let texts: Vec<String> = batch.iter().map(|(_, c)| c.search_text()).collect();
        let Ok(vectors) = self.embed(&texts).await else {
            return Ok(false);
        };
        for ((hash, _), vector) in batch.iter().zip(vectors) {
            self.store.set_vector(hash, vector).await?;
            report.made += 1;
        }
        Ok(true)
    }

    /// Find out which text of a batch is the reason that it did not work. When
    /// the model never reads it, it gets a vector that is never a hit, so that
    /// it does not stop all others.
    async fn one_by_one(
        &self,
        batch: &[(ContentHash, CardContent)],
        report: &mut ReembedReport,
        failed: &mut Failed,
        trouble: &mut Trouble,
    ) -> Result<()> {
        // When the server is away, the texts are fine.
        self.server_works().await?;
        for (hash, content) in batch {
            if failed.len() == MOST_FAILED || self.stopping.load(Ordering::Relaxed) {
                break;
            }
            let mut read = self.alone(content, 1).await;
            let mut tries = 0;
            if !matches!(read, Ok(Ok(_))) {
                // Also when the server does not answer at all now: this text can
                // be the reason.
                let key = format!("embed:{}:{hash}", self.models.embedder.id());
                tries = self.store.incr(&key, 1, TRIES_TTL).await?;
            }
            if matches!(&read, Ok(Err(e)) if !e.is_retryable()) {
                read = self.alone(content, REFUSALS - 1).await;
            }
            let why = match read {
                Ok(Ok(vector)) => {
                    self.store.set_vector(hash, vector).await?;
                    report.made += 1;
                    continue;
                }
                // Some servers fail with a text that they can never read, and it
                // looks like any other trouble.
                Ok(Err(e)) if tries < TRIES && e.is_retryable() => {
                    failed.insert(hash.clone(), format!("card {}: {e}", content.id));
                    trouble.last.insert(hash.clone());
                    continue;
                }
                Err(e) if tries < TRIES => {
                    trouble.last.insert(hash.clone());
                    self.note_trouble(trouble).await?;
                    return Err(e);
                }
                Ok(Err(e)) | Err(e) => e,
            };
            self.note_error("embed", content.id.as_str(), &why).await;
            self.refuse(hash, report).await?;
        }
        Ok(())
    }

    /// The vector of a new text. When the model reads others but not this one,
    /// it gets the vector that is never a hit: a decision does not wait for
    /// that.
    pub(crate) async fn vector_of(&self, content: &CardContent) -> Result<Vec<f32>> {
        // A text can take the server down for a while. Then only the number of
        // such tries tells that it is the reason. A model can find other words
        // each time, so they count for the event.
        let event = content.source_keys().next().unwrap_or(content.id.as_str());
        let key = format!("embed-down:{}:{event}", self.models.embedder.id());
        if self.store.incr(&key, 0, DOWN_TTL).await? > 0 {
            // An outage is not the fault of a text.
            self.server_works().await?;
        }
        let e = match self.alone(content, REFUSALS).await {
            Ok(Ok(vector)) => return Ok(vector),
            Ok(Err(e)) => e,
            Err(e) if self.store.incr(&key, 1, DOWN_TTL).await? < DOWN => return Err(e),
            Err(e) => e,
        };
        self.note_error("embed", content.id.as_str(), &e).await;
        Ok(self.nothing())
    }

    /// Ask for the vector of one text, up to so many times. The inner error says
    /// that the model did not read it, and each time read the sample after it.
    async fn alone(&self, content: &CardContent, times: usize) -> Result<Result<Vec<f32>>> {
        let text = [content.search_text()];
        let mut tries = 0;
        loop {
            let e = match self.embed(&text).await {
                Ok(vectors) => return Ok(Ok(vectors.concat())),
                Err(e) => e,
            };
            self.server_works().await?;
            tries += 1;
            if tries >= times {
                return Ok(Err(e));
            }
        }
    }

    /// An error when the model does not even read a normal text.
    async fn server_works(&self) -> Result<()> {
        self.embed(&[SAMPLE.into()]).await.map(drop)
    }

    /// The vector of a text that has none.
    fn nothing(&self) -> Vec<f32> {
        vec![0.0; self.models.embedder.dim()]
    }

    async fn refuse(&self, hash: &ContentHash, report: &mut ReembedReport) -> Result<()> {
        self.store.set_vector(hash, self.nothing()).await?;
        report.refused += 1;
        Ok(())
    }

    /// One vector for each text.
    async fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>> {
        if texts.is_empty() {
            return Ok(vec![]);
        }
        let vectors = self.models.embedder.embed(texts).await?;
        if vectors.len() != texts.len() || vectors.iter().any(Vec::is_empty) {
            return Err(Error::external(
                "the embedding model did not give a vector for each text",
            ));
        }
        Ok(vectors)
    }
}
