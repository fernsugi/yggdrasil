//! Drop folders: put a file into a folder and it becomes events.
//!
//! The folder is polled. File types:
//!
//! * `.json`, `.yaml`, `.yml`: one event or a list of events in the
//!   standard event format.
//! * `.jsonl`: one event per line.
//! * `.eml`: an e-mail.
//! * `.txt`, `.md`: plain text. The id is the sha256 of the content, the
//!   time is the time of the file, the title is the file name.
//! * `.mp3`, `.m4a`, `.wav` and more ([`Recording::FORMATS`]): recordings. The
//!   speech-to-text model writes down what is said. The rest is like a plain
//!   text.
//!
//! A file is taken when it has not changed for a while. Hidden and
//! temporary files (a leading dot, or the endings `~`, `.tmp` and `.part`)
//! wait until they get their final name. A good file goes to `done/` (or is
//! deleted). A bad file goes to `failed/`, with the reason next to it in
//! `<name>.error.txt`; nothing of it is taken. (Only the queue can refuse
//! an event later, for example because it is too large for a message. Then
//! the events before it are in, and the reason says so.) Symbolic links and
//! subfolders are left alone.
//!
//! When the store does not work or ingestion is stopped, the files stay
//! where they are. A file that was handled but cannot be moved stays too.
//! The store remembers it, so its events are not submitted again.
//!
//! The files in `done/` and `failed/` hold the raw text. They are deleted
//! after `keep_days`.

use std::collections::BTreeMap;
use std::ffi::{OsStr, OsString};
use std::fs::{File, Metadata};
use std::io::{ErrorKind, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, SystemTime};

use chrono::{DateTime, Datelike, SecondsFormat, TimeDelta, Utc};
use encoding_rs::{Encoding, UTF_8};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use ygg_core::event::{Event, EventKind};
use ygg_core::ids::sha256_hex;
use ygg_core::ports::{Recording, Transcriber};
use ygg_core::{Error, Result};
use ygg_engine::Engine;

use crate::ingest::{Ingest, People, Stopped};
use crate::record::Recorder;
use crate::runner::no_panic;
use crate::sandbox::RawEvent;
use crate::standard::{self, Defaults, Fault};

/// The kind of these sources in the state.
pub(crate) const FOLDER: &str = "folder";

/// The subfolder for files that were taken.
const DONE: &str = "done";

/// The subfolder for files that were refused.
const FAILED: &str = "failed";

/// Files that were handled but could not be moved: `<source>/<hash of the
/// name>` and a [`Handled`].
const HANDLED: &str = "connector.folder";

/// Largest YAML file, in bytes. The YAML parser needs up to 100 times the
/// memory of the file.
const MAX_YAML_BYTES: u64 = 4 * 1024 * 1024;

/// Longest file name of most file systems, in bytes.
const MAX_NAME_BYTES: usize = 255;

/// The ending of the file with the reason.
const NOTE: &str = ".error.txt";

/// How long a pass keeps the folder for itself after its last file.
const LEASE: Duration = Duration::from_secs(120);

/// Time between two looks for old files in `done/` and `failed/`.
const CLEAN_EVERY: TimeDelta = TimeDelta::hours(1);

/// Wait before the speech-to-text model gets the same recording again. The
/// time doubles after each failure.
const FIRST_WAIT: Duration = Duration::from_secs(60);

/// The longest wait before the model gets the same recording again.
const LONGEST_WAIT: Duration = Duration::from_secs(3600);

/// What happens to a file after its events are submitted.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OnSuccess {
    /// Move it to `done/`.
    #[default]
    Move,
    /// Delete it.
    Delete,
}

/// One drop folder.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DropFolder {
    /// The name of the source of all events from this folder.
    pub source: String,
    /// The folder. It must exist.
    pub path: PathBuf,
    /// The kind of plain text files, of recordings, and of events that have
    /// no `type`. Without it, a recording is `voice` and the others are `doc`.
    #[serde(default)]
    pub kind: Option<EventKind>,
    /// The team for events that name none.
    #[serde(default)]
    pub team: Option<String>,
    /// What the people ids in JSON and YAML files are. The addresses in
    /// e-mail files are always mapped.
    #[serde(default)]
    pub people: People,
    /// Take a file when it has not changed for this time, in seconds.
    #[serde(default = "default_settle")]
    pub settle_seconds: u32,
    /// Time between two looks at the folder, in seconds.
    #[serde(default = "default_poll")]
    pub poll_seconds: u32,
    /// Largest file, in bytes. A YAML file can have 4 MiB at most.
    #[serde(default = "default_file_bytes")]
    pub max_file_bytes: u64,
    /// Most events in one file.
    #[serde(default = "default_events")]
    pub max_events: usize,
    /// What happens to a file after its events are submitted.
    #[serde(default)]
    pub on_success: OnSuccess,
    /// Days that files stay in `done/` and `failed/`. With 0 they stay until
    /// somebody deletes them.
    #[serde(default = "default_keep")]
    pub keep_days: u32,
    /// The character set of text files that do not say it themselves, for
    /// example `shift_jis`. The default is UTF-8. A byte order mark wins.
    #[serde(default)]
    pub charset: Option<String>,
}

fn default_settle() -> u32 {
    5
}
fn default_poll() -> u32 {
    10
}
fn default_keep() -> u32 {
    30
}
fn default_file_bytes() -> u64 {
    25 * 1024 * 1024
}
fn default_events() -> usize {
    10_000
}

/// What one pass over a folder did.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct FolderReport {
    /// The source.
    pub source: String,
    /// Files that were taken.
    pub files: usize,
    /// Events that were submitted.
    pub events: usize,
    /// Files that were refused.
    pub failed: usize,
    /// Why the pass ended early.
    pub error: Option<String>,
}

/// What tells that a file is still the same one with the same content.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Stamp {
    len: u64,
    modified: Option<SystemTime>,
    /// The last change of the file or its data. Programs cannot set it, so
    /// it moves while a file with an old date is copied in.
    changed: Option<SystemTime>,
    /// Device and number of the file.
    file: (u64, u64),
}

impl Stamp {
    #[cfg(unix)]
    fn of(m: &Metadata) -> Self {
        use std::os::unix::fs::MetadataExt;
        let changed = u64::try_from(m.ctime()).ok().map(|s| {
            let nanos = u32::try_from(m.ctime_nsec()).unwrap_or(0);
            SystemTime::UNIX_EPOCH + Duration::new(s, nanos)
        });
        Self {
            len: m.len(),
            modified: m.modified().ok(),
            changed,
            file: (m.dev(), m.ino()),
        }
    }

    #[cfg(not(unix))]
    fn of(m: &Metadata) -> Self {
        Self {
            len: m.len(),
            modified: m.modified().ok(),
            changed: None,
            file: (0, 0),
        }
    }
}

/// Text that is the same as long as the file and its content are the same.
/// Without the device: it can change when the folder is mounted again.
fn mark(stamp: &Stamp) -> String {
    let nanos = |t: Option<SystemTime>| match t.map(|t| t.duration_since(SystemTime::UNIX_EPOCH)) {
        Some(Ok(d)) => d.as_nanos().to_string(),
        Some(Err(e)) => format!("-{}", e.duration().as_nanos()),
        None => String::new(),
    };
    let (modified, changed) = (nanos(stamp.modified), nanos(stamp.changed));
    format!("{}:{modified}:{changed}:{}", stamp.len, stamp.file.1)
}

/// Where a file goes after it was read.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Target {
    Done,
    Failed(String),
}

/// A file that was handled but could not be moved, in the store. With it, a
/// new process does not submit the events again.
#[derive(Debug, Serialize, Deserialize)]
struct Handled {
    /// See [`mark`]. With another one it is a new file.
    mark: String,
    target: Target,
}

/// What the folder remembers about a file between two passes.
struct Look {
    stamp: Stamp,
    /// When this stamp was seen first.
    since: Instant,
    /// Set when the file was handled but could not be moved: only the move
    /// is tried again.
    handled: Option<Target>,
    /// Set when the speech-to-text model did not work for this file.
    wait: Option<Wait>,
}

/// A recording waits before its model gets it again.
struct Wait {
    time: Duration,
    until: Instant,
    /// What went wrong the last time.
    error: String,
}

/// Why a file gave no events.
enum NotTaken {
    /// It is gone or it changed: look again in the next pass.
    Changed,
    /// It is bad.
    Bad(String),
    /// It cannot be read now. Other files can still work.
    Unreadable(Error),
    /// The speech-to-text model does not work now.
    NotHeard(Error),
    /// The store or the queue does not work now.
    Later(Error),
}

/// The events of a file.
struct Content {
    events: Vec<Event>,
    /// The line of each event when each one is a line. `None` for a file
    /// that is one text or one e-mail.
    lines: Option<Vec<usize>>,
}

/// Where event `i` of a file is, for a reason.
fn place(lines: Option<&[usize]>, i: usize) -> String {
    match lines.map(|l| l.get(i)) {
        None => String::new(),
        Some(Some(line)) => format!("line {line}: "),
        Some(None) => format!("event {i}: "),
    }
}

/// Why the handling of a file ended with an error.
struct Trouble {
    error: Error,
    /// True when the other files would have the same trouble.
    for_all: bool,
}

/// Watches one drop folder.
pub struct Folder {
    engine: Arc<Engine>,
    config: DropFolder,
    charset: &'static Encoding,
    ingest: Ingest,
    recorder: Recorder,
    transcriber: Option<Arc<dyn Transcriber>>,
    looks: Mutex<BTreeMap<OsString, Look>>,
    /// The last look for old files.
    cleaned: Mutex<Option<DateTime<Utc>>>,
}

impl Folder {
    /// Make a watcher. Nothing is read yet.
    pub fn new(engine: Arc<Engine>, config: DropFolder) -> Result<Self> {
        Ok(Self {
            charset: charset(config.charset.as_deref())?,
            ingest: Ingest::new(engine.clone(), &config.source)?.with_people(config.people),
            recorder: Recorder::new(engine.clone(), FOLDER, &config.source),
            transcriber: None,
            looks: Mutex::default(),
            cleaned: Mutex::default(),
            engine,
            config,
        })
    }

    /// The model that reads recordings. Without it they are bad files.
    pub fn set_transcriber(&mut self, transcriber: Arc<dyn Transcriber>) {
        self.transcriber = Some(transcriber);
    }

    /// The settings.
    pub fn config(&self) -> &DropFolder {
        &self.config
    }

    /// Make the folder visible in `health`.
    pub async fn announce(&self) -> Result<()> {
        self.recorder.announce().await
    }

    /// The key of the state row.
    pub(crate) fn key(&self) -> String {
        self.recorder.key()
    }

    /// Look at the folder again and again until `cancel`. The file that is
    /// read at that time is finished first.
    pub async fn run(&self, cancel: CancellationToken) {
        let pause = Duration::from_secs(u64::from(self.config.poll_seconds.max(1)));
        while !cancel.is_cancelled() {
            // A recording takes minutes. New texts should not wait for a row
            // of them.
            self.look(&cancel, 1).await;
            tokio::select! {
                () = cancel.cancelled() => {}
                () = tokio::time::sleep(pause) => {}
            }
        }
    }

    /// One pass: take every file that is ready. `cancel` ends the pass after
    /// the current file. It ends a recording at once: its text is written
    /// down again in the next pass.
    pub async fn cycle(&self, cancel: &CancellationToken) -> FolderReport {
        self.look(cancel, usize::MAX).await
    }

    /// A pass with this many recordings at most.
    async fn look(&self, cancel: &CancellationToken, recordings: usize) -> FolderReport {
        let mut report = FolderReport {
            source: self.config.source.clone(),
            ..Default::default()
        };
        // A panic in one pass must not end the worker.
        let result = no_panic(self.pass(cancel, recordings, &mut report)).await;
        match result.and_then(|r| r) {
            Ok(true) => self.recorder.works().await,
            Ok(false) => {}
            Err(e) => {
                self.recorder.broken(&e).await;
                report.error = Some(e.to_string());
            }
        }
        report
    }

    async fn pass(
        &self,
        cancel: &CancellationToken,
        recordings: usize,
        report: &mut FolderReport,
    ) -> Result<bool> {
        let worked = self.new_files(cancel, recordings, report).await;
        let cleaned = self.clean_up().await;
        worked.and_then(|w| cleaned.map(|()| w))
    }

    /// Delete the files in `done/` and `failed/` that are older than
    /// `keep_days`. Nothing is deleted during the emergency stop: somebody
    /// can need these files to find out what happened.
    async fn clean_up(&self) -> Result<()> {
        let now = self.engine.now();
        {
            let mut last = self.cleaned.lock().unwrap_or_else(PoisonError::into_inner);
            let early = last.is_some_and(|t| t <= now && now - t < CLEAN_EVERY);
            if self.config.keep_days == 0 || early {
                return Ok(());
            }
            *last = Some(now);
        }
        if self.stopped().await? {
            return Ok(());
        }
        let limit = now - TimeDelta::days(i64::from(self.config.keep_days));
        let dir = self.config.path.clone();
        let files = blocking(move || delete_older(&dir, limit.into())).await?;
        if files > 0 {
            tracing::info!(source = %self.config.source, files, "deleted old files of the drop folder");
        }
        Ok(())
    }

    /// False when this process did not work on the folder: ingestion is
    /// stopped or another process has it.
    async fn new_files(
        &self,
        cancel: &CancellationToken,
        recordings: usize,
        report: &mut FolderReport,
    ) -> Result<bool> {
        let Ready {
            mut files,
            waiting,
            gone,
        } = self.ready().await?;
        for name in gone {
            let _ = self.engine.store.kv_delete(HANDLED, &self.row(&name)).await;
        }
        // The recordings are at the end.
        let mut left = recordings;
        files.retain(|(name, _)| {
            let take = left > 0 || !is_recording(name);
            left -= usize::from(take && is_recording(name));
            take
        });
        if !files.is_empty() {
            if self.stopped().await? || !self.lease(LEASE).await? {
                return Ok(false);
            }
            let result = self.files(files, cancel, report).await;
            // Give the lease back: it ends now.
            let _ = self.lease(Duration::ZERO).await;
            result?;
        }
        // The folder is not well as long as a recording cannot be read.
        waiting.map_or(Ok(true), |error| Err(Error::External(error)))
    }

    /// Take the files that are ready, one after the other.
    async fn files(
        &self,
        ready: Vec<(OsString, Stamp)>,
        cancel: &CancellationToken,
        report: &mut FolderReport,
    ) -> Result<()> {
        self.subfolders().await?;
        let mut result = Ok(());
        for (name, stamp) in ready {
            // Another process can take over only when this one is slow.
            if cancel.is_cancelled() || self.stopped().await? || !self.lease(LEASE).await? {
                break;
            }
            // One file that cannot be read or moved must not stop the files
            // behind it.
            let handled = no_panic(self.file(&name, stamp, cancel, report)).await;
            let handled = handled.unwrap_or_else(|error| {
                Err(Trouble {
                    error,
                    for_all: false,
                })
            });
            if let Err(trouble) = handled {
                // The emergency stop in the middle of a file is no trouble.
                if trouble.for_all && self.stopped().await? {
                    break;
                }
                result = Err(trouble.error);
                if trouble.for_all {
                    break;
                }
            }
        }
        result
    }

    async fn stopped(&self) -> Result<bool> {
        self.engine.flag("stop.ingest").await
    }

    async fn lease(&self, time: Duration) -> Result<bool> {
        let name = format!("folder/{}", self.config.source);
        let store = &self.engine.store;
        store.try_lease(&name, &self.engine.instance, time).await
    }

    fn looks(&self) -> std::sync::MutexGuard<'_, BTreeMap<OsString, Look>> {
        self.looks.lock().unwrap_or_else(PoisonError::into_inner)
    }

    async fn ready(&self) -> Result<Ready> {
        let dir = self.config.path.clone();
        let found = blocking(move || list(&dir)).await?;
        let settle = Duration::from_secs(u64::from(self.config.settle_seconds));
        let (now, clock) = (Instant::now(), SystemTime::now());
        let mut looks = self.looks();
        let mut old = std::mem::take(&mut *looks);
        let (mut files, mut waiting) = (Vec::new(), None);
        for (name, stamp) in found {
            let look = match old.remove(&name) {
                Some(look) if look.stamp == stamp => look,
                _ => Look {
                    stamp,
                    since: now,
                    handled: None,
                    wait: None,
                },
            };
            // The file system knows it at the first look. The own clock
            // helps when the file system has another time.
            let age = stamp.changed.and_then(|c| clock.duration_since(c).ok());
            if let Some(wait) = look.wait.as_ref().filter(|w| now < w.until) {
                waiting = Some(wait.error.clone());
            } else if now - look.since >= settle || age.is_some_and(|a| a >= settle) {
                files.push((name.clone(), stamp));
            }
            looks.insert(name, look);
        }
        files
            .sort_by_cached_key(|(name, stamp)| (is_recording(name), stamp.modified, name.clone()));
        let gone = old.into_iter().filter(|(_, look)| look.handled.is_some());
        Ok(Ready {
            files,
            waiting,
            gone: gone.map(|(name, _)| name).collect(),
        })
    }

    /// Make sure that files can go to `done/` and `failed/` before anything
    /// is submitted.
    async fn subfolders(&self) -> Result<()> {
        let dir = self.config.path.clone();
        let done = self.config.on_success == OnSuccess::Move;
        blocking(move || {
            if done {
                subfolder(&dir.join(DONE))?;
            }
            subfolder(&dir.join(FAILED))
        })
        .await
    }

    /// Take one file and move it away.
    async fn file(
        &self,
        name: &OsStr,
        stamp: Stamp,
        cancel: &CancellationToken,
        report: &mut FolderReport,
    ) -> std::result::Result<(), Trouble> {
        let trouble = |error, for_all| Err(Trouble { error, for_all });
        let known = self.looks().get(name).and_then(|l| l.handled.clone());
        let first = known.is_none();
        let (row, mark) = (self.row(name), mark(&stamp));
        let saved = match &known {
            Some(_) => None,
            None => match self.handled(&row).await {
                Ok(saved) => saved,
                Err(e) => return trouble(e, true),
            },
        };
        // Without this process knowing it, the store can still know it.
        let is_saved = known.is_some() || saved.is_some();
        let known = known.or(saved.filter(|h| h.mark == mark).map(|h| h.target));
        let target = match known {
            Some(target) => target,
            None => match self.take(name, stamp, cancel).await {
                Ok(events) => {
                    report.files += 1;
                    report.events += events;
                    self.recorder.success(events).await;
                    Target::Done
                }
                Err(NotTaken::Changed) => return Ok(()),
                Err(NotTaken::Unreadable(e)) => return trouble(e, false),
                Err(NotTaken::NotHeard(e)) => {
                    let error = format!("{}: {e}", name.to_string_lossy());
                    if let Some(look) = self.looks().get_mut(name) {
                        let last = look.wait.as_ref();
                        let time = last.map_or(FIRST_WAIT, |w| (w.time * 2).min(LONGEST_WAIT));
                        look.wait = Some(Wait {
                            time,
                            until: Instant::now() + time,
                            error: error.clone(),
                        });
                    }
                    return trouble(Error::External(error), false);
                }
                Err(NotTaken::Later(e)) => return trouble(e, true),
                Err(NotTaken::Bad(reason)) => {
                    report.failed += 1;
                    let e = Error::invalid(format!("{}: {reason}", name.to_string_lossy()));
                    self.recorder.failure("file", &e).await;
                    Target::Failed(reason)
                }
            },
        };
        if let Some(look) = self.looks().get_mut(name) {
            look.handled = Some(target.clone());
        }
        let (dir, n, t) = (self.config.path.clone(), name.to_owned(), target.clone());
        let delete = self.config.on_success == OnSuccess::Delete;
        let moved = blocking(move || put_away(&dir, &n, stamp, &t, delete)).await;
        let store = &self.engine.store;
        match moved {
            Ok(()) => {
                self.looks().remove(name);
                if is_saved && let Err(e) = store.kv_delete(HANDLED, &row).await {
                    // It does no harm: the next file has another mark.
                    tracing::debug!(source = %self.config.source, error = %e, "cannot delete the mark of a file");
                }
                Ok(())
            }
            Err(e) => {
                let what = match target {
                    Target::Done => "taken",
                    Target::Failed(_) => "refused",
                };
                if first {
                    let handled = serde_json::to_value(Handled { mark, target });
                    let saved = match handled.map_err(Error::from) {
                        Ok(v) => store.kv_put(HANDLED, &row, v).await,
                        Err(e) => Err(e),
                    };
                    if let Err(e) = saved {
                        tracing::warn!(source = %self.config.source, error = %e, "cannot save that a file was handled; a new process submits it again");
                    }
                }
                let name = name.to_string_lossy();
                let text = format!("{name} was {what}, but it cannot leave the folder: {e}");
                trouble(Error::external(text), false)
            }
        }
    }

    /// The key of a file in [`HANDLED`]. A name can be any bytes and longer
    /// than a key should be.
    fn row(&self, name: &OsStr) -> String {
        let hash = sha256_hex(name.as_encoded_bytes());
        format!("{}/{hash}", self.config.source)
    }

    async fn handled(&self, row: &str) -> Result<Option<Handled>> {
        let row = self.engine.store.kv_get(HANDLED, row).await?;
        Ok(row.and_then(|v| serde_json::from_value(v).ok()))
    }

    /// Read a file and submit its events.
    async fn take(
        &self,
        name: &OsStr,
        stamp: Stamp,
        cancel: &CancellationToken,
    ) -> std::result::Result<usize, NotTaken> {
        let Content { events, lines } = self.events(name, stamp, cancel).await?;
        let count = events.len();
        match self.ingest.submit_prepared(events).await {
            Ok(_) => Ok(count),
            Err(Stopped { taken, error }) => Err(match error {
                // The queue will never take it. The file must not stand in
                // the way of the files behind it.
                Error::Invalid(reason) => {
                    let n = taken.len();
                    let place = place(lines.as_deref(), n);
                    let before = match n {
                        0 => String::new(),
                        n => format!("; the {n} events before it were taken"),
                    };
                    NotTaken::Bad(format!("{place}{reason}{before}"))
                }
                error => NotTaken::Later(error),
            }),
        }
    }

    async fn events(
        &self,
        name: &OsStr,
        stamp: Stamp,
        cancel: &CancellationToken,
    ) -> std::result::Result<Content, NotTaken> {
        let title = clean(&name.to_string_lossy());
        let kind = FileKind::of(&ending(name)).ok_or_else(|| {
            NotTaken::Bad(
                "this file type is not known; use .json, .jsonl, .yaml, .yml, .eml, .txt, .md or a recording such as .mp3"
                    .into(),
            )
        })?;
        if kind == FileKind::Recording && self.transcriber.is_none() {
            return Err(NotTaken::Bad(
                "this is a recording, and there is no speech-to-text model (models.transcriber in the config)"
                    .into(),
            ));
        }
        let max = match kind {
            FileKind::Yaml => self.config.max_file_bytes.min(MAX_YAML_BYTES),
            _ => self.config.max_file_bytes,
        };
        let path = self.config.path.join(name);
        let bytes = tokio::task::spawn_blocking(move || read(&path, stamp, max))
            .await
            .map_err(|e| NotTaken::Later(Error::internal(e)))??;
        let time = stamp
            .modified
            .and_then(file_time)
            .unwrap_or_else(|| self.engine.now());
        let charset = self.charset;
        let default_kind = self.config.kind.unwrap_or(EventKind::Doc);
        let parsed = if kind == FileKind::Recording {
            let raw = self.hear(name, bytes, time, title, cancel).await?;
            Ok(Parsed::One(raw))
        } else {
            tokio::task::spawn_blocking(move || {
                parse(kind, &bytes, charset, time, default_kind, title)
            })
            .await
            // The parser stopped with a panic: it would do so every time.
            .unwrap_or_else(|_| Err("the file cannot be read as this file type".into()))
        };
        let defaults = Defaults {
            kind: Some(default_kind),
            team: self.config.team.clone(),
        };
        match parsed.map_err(NotTaken::Bad)? {
            Parsed::One(mut raw) => {
                raw.team = defaults.team;
                // These people are addresses, whatever the config says.
                let ingest = self.ingest.clone().with_people(People::External);
                match ingest.prepare(raw, None).await {
                    Ok(event) => Ok(Content {
                        events: vec![event],
                        lines: None,
                    }),
                    Err(Error::Invalid(reason)) => Err(NotTaken::Bad(reason)),
                    Err(e) => Err(NotTaken::Later(e)),
                }
            }
            Parsed::Standard { items, lines } => {
                if items.len() > self.config.max_events {
                    return Err(NotTaken::Bad(format!(
                        "more than {} events in one file",
                        self.config.max_events
                    )));
                }
                match standard::prepare(&self.ingest, &defaults, items).await {
                    Ok(events) => Ok(Content {
                        events,
                        lines: Some(lines),
                    }),
                    Err(Fault::Later(e)) => Err(NotTaken::Later(e)),
                    Err(Fault::Bad { index, reason }) => {
                        let place = index.map_or_else(String::new, |i| place(Some(&lines), i));
                        Err(NotTaken::Bad(format!("{place}{reason}")))
                    }
                }
            }
        }
    }
}

impl Folder {
    /// Let the speech-to-text model write down a recording. It can take many
    /// minutes, so the folder is kept for this process meanwhile.
    async fn hear(
        &self,
        name: &OsStr,
        bytes: Vec<u8>,
        time: DateTime<Utc>,
        title: String,
        cancel: &CancellationToken,
    ) -> std::result::Result<RawEvent, NotTaken> {
        let Some(transcriber) = &self.transcriber else {
            return Err(NotTaken::Bad("there is no speech-to-text model".into()));
        };
        let kind = self.config.kind.unwrap_or(EventKind::Voice);
        let mut raw = one_text(kind, &bytes, time, title, String::new());
        let mut work = transcriber.transcribe(Recording {
            format: ending(name),
            bytes,
        });
        let heard = loop {
            tokio::select! {
                heard = &mut work => break heard,
                () = cancel.cancelled() => return Err(NotTaken::Changed),
                () = tokio::time::sleep(LEASE / 4) => {
                    // Another process has the folder now, or the emergency
                    // stop is on: this text would not be used.
                    let stopped = self.stopped().await.map_err(NotTaken::Later)?;
                    if stopped || !self.lease(LEASE).await.map_err(NotTaken::Later)? {
                        return Err(NotTaken::Changed);
                    }
                }
            }
        };
        let said = heard.map_err(|e| match e {
            Error::Invalid(reason) => NotTaken::Bad(reason),
            e => NotTaken::NotHeard(e),
        })?;
        if said.text.trim().is_empty() {
            return Err(NotTaken::Bad("nobody speaks in this recording".into()));
        }
        (raw.content, raw.lang) = (said.text, said.lang);
        Ok(raw)
    }
}

/// The files of one look at the folder.
struct Ready {
    /// Files to take: the oldest first, and recordings after all others.
    files: Vec<(OsString, Stamp)>,
    /// The error of a recording that waits because its model did not work.
    waiting: Option<String>,
    /// Files that could not be moved and that somebody else took away.
    gone: Vec<OsString>,
}

/// The ending of a name in lower case, without the dot.
fn ending(name: &OsStr) -> String {
    let ending = Path::new(name).extension().unwrap_or_default();
    ending.to_string_lossy().to_ascii_lowercase()
}

fn is_recording(name: &OsStr) -> bool {
    FileKind::of(&ending(name)) == Some(FileKind::Recording)
}

/// The time of a file. A program can set any time. `None` when it is not a
/// date that a text can hold.
fn file_time(time: SystemTime) -> Option<DateTime<Utc>> {
    let (seconds, nanos) = match time.duration_since(SystemTime::UNIX_EPOCH) {
        Ok(d) => (i64::try_from(d.as_secs()).ok()?, d.subsec_nanos()),
        // Only full seconds: the text form has no fractions either.
        Err(e) => (-i64::try_from(e.duration().as_secs()).ok()?, 0),
    };
    DateTime::from_timestamp(seconds, nanos).filter(|t| (1..=9999).contains(&t.year()))
}

/// The encoding for a character set label.
pub(crate) fn charset(label: Option<&str>) -> Result<&'static Encoding> {
    match label {
        None => Ok(UTF_8),
        Some(l) => Encoding::for_label(l.as_bytes())
            .ok_or_else(|| Error::invalid(format!("the charset {l:?} is not known"))),
    }
}

async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(Error::internal)?
}

fn io(what: &str) -> impl Fn(std::io::Error) -> Error {
    move |e| Error::external(format!("{what}: {e}"))
}

/// The plain files of a folder with their stamps. Links, subfolders and
/// files that are still written under another name are left out.
fn list(dir: &Path) -> Result<Vec<(OsString, Stamp)>> {
    let mut out = Vec::new();
    for entry in std::fs::read_dir(dir).map_err(io("cannot read the drop folder"))? {
        let entry = entry.map_err(io("cannot read the drop folder"))?;
        let name = entry.file_name();
        if is_temporary(&name.to_string_lossy()) {
            continue;
        }
        // This gives the data of a link itself, not of its target.
        match std::fs::symlink_metadata(entry.path()) {
            Ok(m) if m.is_file() => out.push((name, Stamp::of(&m))),
            Ok(_) => {}
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            Err(e) => return Err(io("cannot look at a file")(e)),
        }
    }
    Ok(out)
}

/// Delete the files in `done/` and `failed/` that came there before `limit`.
/// Gives their number. Links, subfolders and hidden files stay.
fn delete_older(dir: &Path, limit: SystemTime) -> Result<usize> {
    let mut deleted = 0;
    for sub in [DONE, FAILED] {
        let path = dir.join(sub);
        // A link could show another folder.
        if !std::fs::symlink_metadata(&path).is_ok_and(|m| m.is_dir()) {
            continue;
        }
        for (name, stamp) in list(&path)? {
            // The move into the folder counts as a change of the file.
            let since = stamp.changed.or(stamp.modified);
            if since.is_none_or(|t| t >= limit) {
                continue;
            }
            match std::fs::remove_file(path.join(name)) {
                Ok(()) => deleted += 1,
                Err(e) if e.kind() == ErrorKind::NotFound => {}
                Err(e) => return Err(io("cannot delete an old file")(e)),
            }
        }
    }
    Ok(deleted)
}

fn is_temporary(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    lower.starts_with('.')
        || [".tmp", ".part", "~"]
            .iter()
            .any(|end| lower.ends_with(end))
}

/// A real subfolder. It is made when it is not there.
fn subfolder(path: &Path) -> Result<()> {
    match std::fs::symlink_metadata(path) {
        Ok(m) if m.is_dir() => Ok(()),
        Ok(_) => Err(Error::invalid(format!(
            "{} is not a folder",
            path.display()
        ))),
        Err(e) if e.kind() == ErrorKind::NotFound => {
            std::fs::create_dir(path).map_err(io("cannot make a subfolder"))
        }
        Err(e) => Err(io("cannot look at a subfolder")(e)),
    }
}

/// Open a file for reading. The name can be a link or a named pipe by now:
/// a link is not followed, and a pipe does not wait for its writer.
#[cfg(unix)]
fn open(path: &Path) -> std::io::Result<File> {
    use std::os::unix::fs::OpenOptionsExt;
    File::options()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
}

#[cfg(not(unix))]
fn open(path: &Path) -> std::io::Result<File> {
    File::open(path)
}

#[cfg(unix)]
fn became_a_link(e: &std::io::Error) -> bool {
    e.raw_os_error() == Some(libc::ELOOP)
}

#[cfg(not(unix))]
fn became_a_link(_: &std::io::Error) -> bool {
    false
}

/// Read a file when it is still the one with this stamp.
fn read(path: &Path, stamp: Stamp, max: u64) -> std::result::Result<Vec<u8>, NotTaken> {
    if stamp.len > max {
        return Err(NotTaken::Bad(format!(
            "the file is larger than {max} bytes"
        )));
    }
    let failed = |e: std::io::Error| match e.kind() {
        ErrorKind::NotFound => NotTaken::Changed,
        ErrorKind::PermissionDenied => NotTaken::Bad("no permission to read the file".into()),
        _ => NotTaken::Unreadable(io("cannot read a file")(e)),
    };
    let mut file = match open(path) {
        Err(e) if became_a_link(&e) => return Err(NotTaken::Changed),
        file => file.map_err(failed)?,
    };
    // The open file has another number when the name became a link or
    // another file after the look.
    if Stamp::of(&file.metadata().map_err(failed)?) != stamp {
        return Err(NotTaken::Changed);
    }
    let mut bytes = Vec::with_capacity(usize::try_from(stamp.len).unwrap_or(0));
    (&mut file)
        .take(max.saturating_add(1))
        .read_to_end(&mut bytes)
        .map_err(failed)?;
    if Stamp::of(&file.metadata().map_err(failed)?) != stamp || bytes.len() as u64 != stamp.len {
        return Err(NotTaken::Changed);
    }
    Ok(bytes)
}

/// Move a file that was handled to its place, or delete it.
fn put_away(dir: &Path, name: &OsStr, stamp: Stamp, target: &Target, delete: bool) -> Result<()> {
    let from = dir.join(name);
    match std::fs::symlink_metadata(&from) {
        Ok(m) if Stamp::of(&m) == stamp => {}
        // A new file has the name now. It is taken in a later pass.
        Ok(_) => return Ok(()),
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(io("cannot look at a file")(e)),
    }
    let to = match target {
        Target::Done if delete => {
            return std::fs::remove_file(&from).map_err(io("cannot delete a file"));
        }
        Target::Done => dir.join(DONE),
        Target::Failed(_) => dir.join(FAILED),
    };
    subfolder(&to)?;
    let (free, note) = free_name(&to, name, matches!(target, Target::Failed(_)));
    std::fs::rename(&from, &free).map_err(io("cannot move a file"))?;
    if let Target::Failed(reason) = target {
        let written = File::options()
            .write(true)
            .create_new(true)
            .open(&note)
            .and_then(|mut f| writeln!(f, "{reason}"));
        if let Err(e) = written {
            // The reason is also in the audit log.
            tracing::warn!(file = ?note, error = %e, "cannot write the reason next to a failed file");
        }
    }
    Ok(())
}

/// A name in `dir` that is free, and the name for the error text next to
/// it. A second `a.txt` becomes `a-2.txt`. A name that is too long for the
/// number, or for the ending of the error text, gets shorter.
fn free_name(dir: &Path, name: &OsStr, with_note: bool) -> (PathBuf, PathBuf) {
    let free = |p: &Path| std::fs::symlink_metadata(p).is_err();
    let path = Path::new(name);
    let (stem, end) = match (path.file_stem(), path.extension()) {
        // A real ending is short.
        (Some(stem), Some(ext)) if ext.len() <= 32 => {
            let mut end = OsString::from(".");
            end.push(ext);
            (stem, end)
        }
        _ => (name, OsString::new()),
    };
    let room = MAX_NAME_BYTES - end.len() - if with_note { NOTE.len() } else { 0 };
    let mut n = 1u32;
    loop {
        let number = match n {
            1 => String::new(),
            n => format!("-{n}"),
        };
        let mut next = shorten(stem, room - number.len());
        next.push(number);
        next.push(&end);
        let mut note = next.clone();
        note.push(NOTE);
        let (file, note) = (dir.join(next), dir.join(note));
        if (free(&file) && free(&note)) || n == u32::MAX {
            return (file, note);
        }
        n += 1;
    }
}

/// The start of a name with at most `max` bytes.
fn shorten(name: &OsStr, max: usize) -> OsString {
    if name.len() <= max {
        return name.to_owned();
    }
    let text = name.to_string_lossy();
    text[..text.floor_char_boundary(max)].into()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FileKind {
    Json,
    Jsonl,
    Yaml,
    Email,
    Text,
    Recording,
}

impl FileKind {
    fn of(extension: &str) -> Option<Self> {
        Some(match extension {
            "json" => Self::Json,
            "jsonl" => Self::Jsonl,
            "yaml" | "yml" => Self::Yaml,
            "eml" => Self::Email,
            "txt" | "md" => Self::Text,
            other if Recording::media_type(other).is_some() => Self::Recording,
            _ => return None,
        })
    }
}

enum Parsed {
    /// An e-mail or a plain text.
    One(RawEvent),
    /// Events in the standard format. `lines` has their line numbers when
    /// each one is a line.
    Standard {
        items: Vec<Value>,
        lines: Vec<usize>,
    },
}

fn parse(
    file: FileKind,
    bytes: &[u8],
    charset: &'static Encoding,
    time: DateTime<Utc>,
    kind: EventKind,
    title: String,
) -> std::result::Result<Parsed, String> {
    if file == FileKind::Email {
        let raw = crate::email::read(bytes, time).map_err(|e| match e {
            Error::Invalid(reason) => reason,
            other => other.to_string(),
        })?;
        return Ok(Parsed::One(raw));
    }
    let text = decode(bytes, charset)?;
    let document = |v: Value| Parsed::Standard {
        items: standard::items(v),
        lines: Vec::new(),
    };
    match file {
        FileKind::Json => serde_json::from_str(&text)
            .map(document)
            .map_err(|e| format!("the file is not JSON: {e}")),
        FileKind::Yaml => ygg_core::yaml::from_str(&text)
            .map(document)
            .map_err(|e| match e {
                Error::Invalid(reason) => format!("the file is not YAML: {reason}"),
                other => other.to_string(),
            }),
        FileKind::Jsonl => {
            let (mut items, mut lines) = (Vec::new(), Vec::new());
            for (i, line) in text.lines().enumerate() {
                if line.trim().is_empty() {
                    continue;
                }
                let item = serde_json::from_str(line)
                    .map_err(|e| format!("line {}: this is not JSON: {e}", i + 1))?;
                items.push(item);
                lines.push(i + 1);
            }
            if items.is_empty() {
                return Err("the file is empty".into());
            }
            Ok(Parsed::Standard { items, lines })
        }
        FileKind::Text | FileKind::Email | FileKind::Recording => {
            Ok(Parsed::One(one_text(kind, bytes, time, title, text)))
        }
    }
}

/// The event of a file that is one text: a note, or the words of a recording.
fn one_text(
    kind: EventKind,
    file: &[u8],
    time: DateTime<Utc>,
    title: String,
    text: String,
) -> RawEvent {
    RawEvent {
        kind,
        id: sha256_hex(file),
        time: time.to_rfc3339_opts(SecondsFormat::Secs, true),
        people: Vec::new(),
        lang: None,
        team: None,
        title: Some(title),
        content: text,
        links: Vec::new(),
    }
}

/// Bytes as text. A byte order mark says the encoding, else it is `charset`.
/// Text that does not fit is refused: a guess would store broken words.
fn decode(bytes: &[u8], charset: &'static Encoding) -> std::result::Result<String, String> {
    let (encoding, skip) = Encoding::for_bom(bytes).unwrap_or((charset, 0));
    let (text, bad) = encoding.decode_without_bom_handling(&bytes[skip..]);
    if bad || text.contains('\0') {
        return Err(format!(
            "the file is not {} text; save it as UTF-8 or set `charset` for this folder",
            encoding.name()
        ));
    }
    Ok(text.into_owned())
}

/// A file name as a title: one line.
fn clean(name: &str) -> String {
    name.chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_that_wait() {
        for name in [".a.txt", "a.txt~", "a.txt.tmp", "a.eml.PART", ".x"] {
            assert!(is_temporary(name), "{name}");
        }
        for name in ["a.txt", "part.txt", "tmp.md", "決定.md"] {
            assert!(!is_temporary(name), "{name}");
        }
    }

    #[test]
    fn text_in_other_encodings() {
        let text = "決定: 10秒";
        let sjis = encoding_rs::SHIFT_JIS.encode(text).0;
        assert!(decode(&sjis, UTF_8).unwrap_err().contains("charset"));
        let from = charset(Some("Shift_JIS")).unwrap();
        assert_eq!(decode(&sjis, from).unwrap(), text);
        // A byte order mark wins and is not part of the text.
        let mut utf16 = vec![0xff, 0xfe];
        utf16.extend(text.encode_utf16().flat_map(u16::to_le_bytes));
        assert_eq!(decode(&utf16, UTF_8).unwrap(), text);
        assert_eq!(decode(b"\xef\xbb\xbfabc", from).unwrap(), "abc");
        assert!(decode(b"a\0b", UTF_8).is_err());
        assert!(charset(Some("klingon")).is_err());
    }

    #[test]
    fn a_second_file_with_the_same_name_gets_a_number() {
        let dir = tempfile::tempdir().unwrap();
        let next = |name: &str| {
            let (file, _) = free_name(dir.path(), OsStr::new(name), false);
            file.file_name().unwrap().to_string_lossy().into_owned()
        };
        assert_eq!(next("a.txt"), "a.txt");
        std::fs::write(dir.path().join("a.txt"), "x").unwrap();
        assert_eq!(next("a.txt"), "a-2.txt");
        std::fs::write(dir.path().join("a-2.txt.error.txt"), "x").unwrap();
        assert_eq!(next("a.txt"), "a-3.txt");
    }

    #[test]
    fn a_name_that_is_too_long_gets_shorter() {
        let dir = tempfile::tempdir().unwrap();
        let names = [
            format!("{}.txt", "決".repeat(83)),
            "a".repeat(255),
            format!("a.{}", "b".repeat(253)),
            format!(".{}", "b".repeat(254)),
        ];
        for name in names {
            for with_note in [false, true, false, true] {
                let (file, note) = free_name(dir.path(), OsStr::new(&name), with_note);
                std::fs::write(&file, "x").unwrap();
                if with_note {
                    std::fs::write(&note, "x").unwrap();
                }
                let ending = |p: &Path| p.extension().is_some_and(|e| e == "txt");
                assert_eq!(ending(&file), name.ends_with(".txt"), "{file:?}");
            }
        }
    }

    #[test]
    fn a_file_can_have_any_time() {
        let at = |seconds: u64| SystemTime::UNIX_EPOCH + Duration::from_secs(seconds);
        let text = |t| file_time(t).map(|t| t.to_rfc3339());
        assert_eq!(text(at(0)).unwrap(), "1970-01-01T00:00:00+00:00");
        let before = SystemTime::UNIX_EPOCH - Duration::from_secs(1);
        assert_eq!(text(before).unwrap(), "1969-12-31T23:59:59+00:00");
        // The year 10000, and a year that no calendar has.
        assert_eq!(text(at(253_402_300_800)), None);
        assert_eq!(text(at(1 << 55)), None);
        let long_ago = SystemTime::UNIX_EPOCH - Duration::from_secs(1 << 55);
        assert_eq!(text(long_ago), None);
    }

    /// An open of a pipe waits for a writer, and that can be for ever.
    #[cfg(unix)]
    #[test]
    fn a_name_that_became_a_pipe_does_not_block() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a.txt");
        std::fs::write(&path, "mine").unwrap();
        let stamp = Stamp::of(&std::fs::symlink_metadata(&path).unwrap());
        std::fs::remove_file(&path).unwrap();
        let made = std::process::Command::new("mkfifo").arg(&path).status();
        assert!(made.unwrap().success());
        let (tell, told) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let changed = matches!(read(&path, stamp, 100), Err(NotTaken::Changed));
            tell.send(changed).unwrap();
        });
        assert_eq!(told.recv_timeout(Duration::from_secs(10)), Ok(true));
    }

    #[cfg(unix)]
    #[test]
    fn a_name_that_became_a_link_is_not_read() {
        let dir = tempfile::tempdir().unwrap();
        let (path, other) = (dir.path().join("a.txt"), dir.path().join("other"));
        std::fs::write(&path, "mine").unwrap();
        std::fs::write(&other, "else").unwrap();
        let stamp = Stamp::of(&std::fs::symlink_metadata(&path).unwrap());
        assert_eq!(read(&path, stamp, 100).ok().unwrap(), b"mine");
        std::fs::remove_file(&path).unwrap();
        std::os::unix::fs::symlink(&other, &path).unwrap();
        assert!(matches!(read(&path, stamp, 100), Err(NotTaken::Changed)));
        // It is not moved either.
        put_away(dir.path(), OsStr::new("a.txt"), stamp, &Target::Done, false).unwrap();
        assert!(path.exists());
    }
}
