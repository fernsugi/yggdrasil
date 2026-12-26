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
//! A recording also stays while the model does not work. When the model reads
//! others but fails with this one for a day, it is a bad file.
//!
//! The files in `done/` and `failed/` hold the raw text. They are deleted
//! after `keep_days`.

use std::collections::BTreeMap;
use std::ffi::{OsStr, OsString};
use std::fs::{File, Metadata};
use std::io::{ErrorKind, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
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
use crate::runner::{no_panic, short};
use crate::sandbox::RawEvent;
use crate::standard::{self, Defaults, Fault};

/// The kind of these sources in the state.
pub(crate) const FOLDER: &str = "folder";

/// The subfolder for files that were taken.
const DONE: &str = "done";

/// The subfolder for files that were refused.
const FAILED: &str = "failed";

/// Files that stay in the folder although they were tried: `<source>/<hash of
/// the name>` and a [`Known`].
const KNOWN: &str = "connector.folder";

/// When the speech-to-text model read a recording last, by the source.
const HEARD: &str = "connector.heard";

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
const FIRST_WAIT: TimeDelta = TimeDelta::minutes(1);

/// The longest wait before the model gets the same recording again.
const LONGEST_WAIT: TimeDelta = TimeDelta::hours(1);

/// A recording that the model could not read for this time is a bad file,
/// when the model reads others.
const LONGEST_TRY: TimeDelta = TimeDelta::days(1);

/// The most of [`LONGEST_TRY`] that one failure stands for. A longer time can
/// be an outage of the model. So a bad file has failed three times at least.
const LONGEST_GAP: TimeDelta = TimeDelta::hours(8);

/// The largest difference between the clock of this machine and the clock of
/// the file system that is allowed for.
const MAX_CLOCK_ERROR: Duration = Duration::from_secs(3600);

/// The name of a file while it is deleted. It is hidden, so nobody reads it.
/// After a crash one can be left. The next deletion takes its place.
const DELETING: &str = ".yggd-deleting";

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

/// Why a file is bad.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "String", into = "String")]
struct Reason {
    /// For the log, the audit log and the admins. Nothing in it comes from
    /// inside the file.
    text: String,
    /// More, for the text next to the file only. It can repeat what is in
    /// the file.
    detail: Option<String>,
}

impl From<String> for Reason {
    fn from(text: String) -> Self {
        Self { text, detail: None }
    }
}

impl From<&str> for Reason {
    fn from(text: &str) -> Self {
        text.to_string().into()
    }
}

impl From<Reason> for String {
    fn from(reason: Reason) -> Self {
        reason.text
    }
}

/// Where a file goes after it was read.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Target {
    Done,
    Failed(Reason),
}

/// What the store knows about a file that is still in the folder. A new
/// process goes on with it.
#[derive(Debug, Serialize, Deserialize)]
struct Known {
    /// See [`mark`]. With another one it is a new file.
    mark: String,
    /// Set when the file was handled but could not be moved. Its events are
    /// not submitted again.
    #[serde(default)]
    target: Option<Target>,
    /// The sha256 of what was read. `None` when nobody read the file, for
    /// example because its name or its length was bad.
    #[serde(default)]
    read: Option<String>,
    /// Set when the speech-to-text model did not work for this recording.
    #[serde(default)]
    unheard: Option<Unheard>,
}

/// A recording that the speech-to-text model could not read. Only a failure
/// counts when the model read another recording since the one before it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Unheard {
    /// The last failure.
    failed_at: DateTime<Utc>,
    /// The error of it.
    error: String,
    /// Seconds from then until the model gets the recording again.
    wait: i64,
    /// What [`HEARD`] said at that time.
    heard: Option<DateTime<Utc>>,
    /// The last failure that counts, or the first one of all.
    counted_at: DateTime<Utc>,
    /// The time between the failures that count, in seconds.
    counted: i64,
}

impl Unheard {
    /// One more failure. `heard` is what [`HEARD`] says now.
    fn again(
        last: Option<Self>,
        now: DateTime<Utc>,
        heard: Option<DateTime<Utc>>,
        error: String,
    ) -> Self {
        let Some(last) = last else {
            return Self {
                failed_at: now,
                error,
                wait: FIRST_WAIT.num_seconds(),
                heard,
                counted_at: now,
                counted: 0,
            };
        };
        let mut next = Self {
            failed_at: now,
            error,
            wait: last.wait.saturating_mul(2).min(LONGEST_WAIT.num_seconds()),
            heard,
            ..last
        };
        if last.heard != heard {
            // The clock can move back.
            let gap = (now - last.counted_at).clamp(TimeDelta::zero(), LONGEST_GAP);
            next.counted += gap.num_seconds();
            next.counted_at = now;
        }
        next
    }

    /// How long the recording still waits.
    fn rest(&self, now: DateTime<Utc>) -> Duration {
        let rest = self.wait - (now - self.failed_at).num_seconds();
        Duration::from_secs(u64::try_from(rest.min(self.wait)).unwrap_or(0))
    }
}

/// What the folder remembers about a file between two passes.
struct Look {
    stamp: Stamp,
    /// When this stamp was seen first.
    since: Instant,
    /// Set when the file was handled but could not be moved: only the move
    /// is tried again.
    handled: Option<Target>,
    /// See [`Known::read`].
    read: Option<String>,
    /// Set when the speech-to-text model did not work for this file: it does
    /// not get it again before that time.
    wait: Option<Instant>,
    /// Why this file stands in the folder although it was tried.
    error: Option<String>,
}

/// True when nobody writes a file any more. `since` is when this process saw
/// its last change first.
fn is_settled(
    changed: Option<SystemTime>,
    clock: SystemTime,
    since: Instant,
    now: Instant,
    settle: Duration,
) -> bool {
    // The time of the file says it at the first look. But the file system can
    // be on another machine with another clock.
    let age = changed.and_then(|c| clock.duration_since(c).ok());
    now - since >= settle || age.is_some_and(|a| a >= settle.max(MAX_CLOCK_ERROR))
}

/// Why a file gave no events.
enum NotTaken {
    /// It is gone or it changed: look again in the next pass.
    Changed,
    /// It is bad.
    Bad(Reason),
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
    /// This process has tried every file that was there at some moment. Before
    /// that it does not know whether a file gives trouble.
    knows_all: AtomicBool,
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
            knows_all: AtomicBool::new(false),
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

    /// Wait until files that came in just now can be settled. The next pass
    /// takes them. A process that makes only one pass would leave them there.
    pub async fn settle(&self) {
        // An error comes again in the pass.
        if self.ready().await.is_ok_and(|r| r.unsettled) {
            let settle = Duration::from_secs(self.config.settle_seconds.into());
            tokio::time::sleep(settle).await;
        }
    }

    /// True when the folder works: no file of it gives trouble. False when
    /// this pass cannot say it, for example because another process has the
    /// folder or ingestion is stopped.
    async fn new_files(
        &self,
        cancel: &CancellationToken,
        recordings: usize,
        report: &mut FolderReport,
    ) -> Result<bool> {
        let Ready {
            mut files,
            unsettled,
            gone,
        } = self.ready().await?;
        for name in gone {
            let _ = self.engine.store.kv_delete(KNOWN, &self.row(&name)).await;
        }
        let found = files.len();
        // The recordings are at the end.
        let mut left = recordings;
        files.retain(|(name, _)| {
            let take = left > 0 || !is_recording(name);
            left -= usize::from(take && is_recording(name));
            take
        });
        let all = files.len() == found && !unsettled;
        if !files.is_empty() {
            if self.stopped().await? || !self.lease(LEASE).await? {
                return Ok(false);
            }
            let result = self.files(files, cancel, report).await;
            // Give the lease back: it ends now.
            let _ = self.lease(Duration::ZERO).await;
            if !result? {
                return Ok(false);
            }
        }
        // The folder is not well as long as a file gives trouble, also when
        // it was not its turn in this pass.
        let error = self.looks().values().find_map(|l| l.error.clone());
        if let Some(error) = error {
            return Err(Error::External(error));
        }
        if all {
            self.knows_all.store(true, Ordering::Relaxed);
        }
        Ok(self.knows_all.load(Ordering::Relaxed))
    }

    /// Take the files that are ready, one after the other. False when
    /// something came in between.
    async fn files(
        &self,
        ready: Vec<(OsString, Stamp)>,
        cancel: &CancellationToken,
        report: &mut FolderReport,
    ) -> Result<bool> {
        self.subfolders().await?;
        let mut result = Ok(true);
        for (name, stamp) in ready {
            // Another process can take over only when this one is slow.
            if cancel.is_cancelled() || self.stopped().await? || !self.lease(LEASE).await? {
                return result.and(Ok(false));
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
            let Err(Trouble { error, for_all }) = handled else {
                continue;
            };
            if for_all {
                // The emergency stop in the middle of a file is no trouble.
                if self.stopped().await? {
                    return result.and(Ok(false));
                }
                return Err(error);
            }
            if let Some(look) = self.looks().get_mut(&name) {
                look.error = Some(plain(&error));
            }
            result = Err(error);
        }
        // A shutdown ends a recording in the middle.
        result.map(|all| all && !cancel.is_cancelled())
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
        let (mut files, mut unsettled) = (Vec::new(), false);
        for (name, stamp) in found {
            let look = match old.remove(&name) {
                Some(look) if look.stamp == stamp => look,
                _ => Look {
                    stamp,
                    since: now,
                    handled: None,
                    read: None,
                    wait: None,
                    error: None,
                },
            };
            if !is_settled(stamp.changed, clock, look.since, now, settle) {
                unsettled = true;
            } else if look.wait.is_none_or(|until| now >= until) {
                files.push((name.clone(), stamp));
            }
            looks.insert(name, look);
        }
        files
            .sort_by_cached_key(|(name, stamp)| (is_recording(name), stamp.modified, name.clone()));
        let gone = old
            .into_iter()
            .filter(|(_, look)| look.handled.is_some() || look.wait.is_some());
        Ok(Ready {
            files,
            unsettled,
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
            None => match self.known(&row).await {
                Ok(saved) => saved,
                Err(e) => return trouble(e, true),
            },
        };
        // Without this process knowing it, the store can still know it.
        let is_saved = known.is_some() || saved.is_some();
        let saved = saved.filter(|k| k.mark == mark);
        let (target, unheard, read) =
            saved.map_or((None, None, None), |k| (k.target, k.unheard, k.read));
        let target = match known.or(target) {
            Some(target) => target,
            None => {
                let is_new = self.looks().get(name).is_some_and(|l| l.wait.is_none());
                if let Some(last) = unheard.as_ref().filter(|_| is_new) {
                    // Another process tried it before.
                    let rest = last.rest(self.engine.now());
                    if !rest.is_zero() {
                        self.wait(name, rest);
                        return trouble(Error::External(last.error.clone()), false);
                    }
                }
                let taken = match self.take(name, stamp, cancel).await {
                    Err(NotTaken::NotHeard(e)) => {
                        Err(self.not_heard(name, &row, &mark, unheard, e).await)
                    }
                    taken => taken,
                };
                match taken {
                    Ok(events) => {
                        report.files += 1;
                        report.events += events;
                        self.recorder.took_file(events).await;
                        Target::Done
                    }
                    Err(NotTaken::Changed) => return Ok(()),
                    Err(NotTaken::Unreadable(e)) => return trouble(e, false),
                    Err(NotTaken::NotHeard(e)) => return trouble(e, false),
                    Err(NotTaken::Later(e)) => return trouble(e, true),
                    Err(NotTaken::Bad(reason)) => {
                        report.failed += 1;
                        let text = format!("{}: {}", name.to_string_lossy(), reason.text);
                        self.recorder.bad_file(&Error::invalid(text)).await;
                        Target::Failed(reason)
                    }
                }
            }
        };
        let read = self.looks().get_mut(name).and_then(|look| {
            look.handled = Some(target.clone());
            look.read = look.read.take().or(read);
            look.read.clone()
        });
        let (dir, n, t) = (self.config.path.clone(), name.to_owned(), target.clone());
        let hash = read.clone();
        let delete = self.config.on_success == OnSuccess::Delete;
        let moved = blocking(move || put_away(&dir, &n, stamp, hash.as_deref(), &t, delete)).await;
        match moved {
            Ok(()) => {
                self.looks().remove(name);
                let store = &self.engine.store;
                if is_saved && let Err(e) = store.kv_delete(KNOWN, &row).await {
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
                    let known = Known {
                        mark,
                        target: Some(target),
                        read,
                        unheard: None,
                    };
                    if let Err(e) = self.save(&row, known).await {
                        tracing::warn!(source = %self.config.source, error = %e, "cannot save that a file was handled; a new process submits it again");
                    }
                }
                let name = name.to_string_lossy();
                let text = format!("{name} was {what}, but it cannot leave the folder: {e}");
                trouble(Error::external(text), false)
            }
        }
    }

    /// The speech-to-text model did not work for a recording. Nobody knows
    /// whether the model or the recording is the cause. So the recording
    /// waits. It is a bad file only when it fails for a long time and the
    /// model reads others meanwhile.
    async fn not_heard(
        &self,
        name: &OsStr,
        row: &str,
        mark: &str,
        last: Option<Unheard>,
        error: Error,
    ) -> NotTaken {
        let heard = match self.engine.store.kv_get(HEARD, &self.config.source).await {
            Ok(row) => row.and_then(|v| serde_json::from_value(v).ok()),
            Err(e) => return NotTaken::Later(e),
        };
        let why = plain(&error);
        let text = format!("{}: {error}", name.to_string_lossy());
        let text = short(&text);
        let unheard = Unheard::again(last, self.engine.now(), heard, text.clone());
        if unheard.counted >= LONGEST_TRY.num_seconds() {
            return NotTaken::Bad(
                format!("the speech-to-text model could not read it for a day, but it reads other recordings: {why}").into(),
            );
        }
        self.wait(name, unheard.rest(unheard.failed_at));
        let known = Known {
            mark: mark.to_string(),
            target: None,
            read: None,
            unheard: Some(unheard),
        };
        if let Err(e) = self.save(row, known).await {
            // The next failure counts as this one.
            tracing::debug!(source = %self.config.source, error = %e, "cannot save that a recording waits");
        }
        NotTaken::NotHeard(Error::External(text))
    }

    /// The model does not get this file again before this time is over.
    fn wait(&self, name: &OsStr, rest: Duration) {
        if let Some(look) = self.looks().get_mut(name) {
            look.wait = Some(Instant::now() + rest);
        }
    }

    /// The key of a file in [`KNOWN`]. A name can be any bytes and longer
    /// than a key should be.
    fn row(&self, name: &OsStr) -> String {
        let hash = sha256_hex(name.as_encoded_bytes());
        format!("{}/{hash}", self.config.source)
    }

    async fn save(&self, row: &str, known: Known) -> Result<()> {
        let known = serde_json::to_value(known)?;
        self.engine.store.kv_put(KNOWN, row, known).await
    }

    async fn known(&self, row: &str) -> Result<Option<Known>> {
        let row = self.engine.store.kv_get(KNOWN, row).await?;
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
                    NotTaken::Bad(format!("{place}{reason}{before}").into())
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
        let work = move || read(&path, stamp, max).map(|b| (sha256_hex(&b), b));
        let (id, bytes) = tokio::task::spawn_blocking(work)
            .await
            .map_err(|e| NotTaken::Later(Error::internal(e)))??;
        if let Some(look) = self.looks().get_mut(name) {
            look.read = Some(id.clone());
        }
        let time = stamp
            .modified
            .and_then(file_time)
            .unwrap_or_else(|| self.engine.now());
        let charset = self.charset;
        let default_kind = self.config.kind.unwrap_or(EventKind::Doc);
        let parsed = if kind == FileKind::Recording {
            let raw = self.hear(name, bytes, id, time, title, cancel).await?;
            Ok(Parsed::One(raw))
        } else {
            tokio::task::spawn_blocking(move || {
                parse(kind, &bytes, id, charset, time, default_kind, title)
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
                    Err(Error::Invalid(reason)) => Err(NotTaken::Bad(reason.into())),
                    Err(e) => Err(NotTaken::Later(e)),
                }
            }
            Parsed::Standard { items, lines } => {
                if items.len() > self.config.max_events {
                    let max = self.config.max_events;
                    let reason = format!("more than {max} events in one file");
                    return Err(NotTaken::Bad(reason.into()));
                }
                match standard::prepare(&self.ingest, &defaults, items).await {
                    Ok(events) => Ok(Content {
                        events,
                        lines: Some(lines),
                    }),
                    Err(Fault::Later(e)) => Err(NotTaken::Later(e)),
                    Err(Fault::Bad { index, reason }) => {
                        let place = index.map_or_else(String::new, |i| place(Some(&lines), i));
                        Err(NotTaken::Bad(format!("{place}{reason}").into()))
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
        id: String,
        time: DateTime<Utc>,
        title: String,
        cancel: &CancellationToken,
    ) -> std::result::Result<RawEvent, NotTaken> {
        let Some(transcriber) = &self.transcriber else {
            return Err(NotTaken::Bad("there is no speech-to-text model".into()));
        };
        let kind = self.config.kind.unwrap_or(EventKind::Voice);
        let mut raw = one_text(kind, id, time, title, String::new());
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
            Error::Invalid(reason) => NotTaken::Bad(reason.into()),
            e => NotTaken::NotHeard(e),
        })?;
        let now = serde_json::json!(self.engine.now());
        let saved = self.engine.store.kv_put(HEARD, &self.config.source, now);
        if let Err(e) = saved.await {
            tracing::debug!(source = %self.config.source, error = %e, "cannot save that the model works");
        }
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
    /// There are files that somebody can still write.
    unsettled: bool,
    /// Files that the store can know and that somebody else took away.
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
        let reason = format!("the file is larger than {max} bytes");
        return Err(NotTaken::Bad(reason.into()));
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
fn put_away(
    dir: &Path,
    name: &OsStr,
    stamp: Stamp,
    read: Option<&str>,
    target: &Target,
    delete: bool,
) -> Result<()> {
    let (to, note) = match target {
        Target::Done if delete => (dir.join(DELETING), None),
        Target::Done => {
            subfolder(&dir.join(DONE))?;
            (free_name(&dir.join(DONE), name, false).0, None)
        }
        Target::Failed(reason) => {
            subfolder(&dir.join(FAILED))?;
            let (to, note) = free_name(&dir.join(FAILED), name, true);
            (to, Some((note, reason)))
        }
    };
    if !move_mine(dir, name, stamp, read, &to)? {
        return Ok(());
    }
    if let Some((note, reason)) = note {
        let written = File::options()
            .write(true)
            .create_new(true)
            .open(&note)
            .and_then(|mut f| match &reason.detail {
                None => writeln!(f, "{}", reason.text),
                Some(detail) => writeln!(f, "{}: {detail}", reason.text),
            });
        if let Err(e) = written {
            // The reason is also in the audit log.
            tracing::warn!(file = ?note, error = %e, "cannot write the reason next to a failed file");
        }
    }
    if delete && *target == Target::Done {
        std::fs::remove_file(&to).map_err(io("cannot delete a file"))?;
    }
    Ok(())
}

/// Move the file with this stamp to `to`. False when it is not there any
/// more. Programs replace a file at any moment, and nobody has read the new
/// one: it stays in the folder, and a later pass takes it.
fn move_mine(
    dir: &Path,
    name: &OsStr,
    stamp: Stamp,
    read: Option<&str>,
    to: &Path,
) -> Result<bool> {
    let from = dir.join(name);
    match std::fs::symlink_metadata(&from) {
        Ok(m) if Stamp::of(&m) == stamp => {}
        Ok(_) => return Ok(false),
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(io("cannot look at a file")(e)),
    }
    move_if_same(dir, name, stamp, read, to)
}

/// Move what has the name now to `to`. When it is another file, it goes back
/// into the folder. `read` is [`Known::read`].
fn move_if_same(
    dir: &Path,
    name: &OsStr,
    stamp: Stamp,
    read: Option<&str>,
    to: &Path,
) -> Result<bool> {
    match std::fs::rename(dir.join(name), to) {
        Ok(()) => {}
        Err(e) if e.kind() == ErrorKind::NotFound && to.parent().is_some_and(Path::exists) => {
            return Ok(false);
        }
        Err(e) => return Err(io("cannot move a file")(e)),
    }
    let found = std::fs::symlink_metadata(to).map_err(io("cannot look at a file"))?;
    // The move itself is a change of the file.
    let moved = Stamp {
        changed: stamp.changed,
        ..Stamp::of(&found)
    };
    // On some file systems a rename is a copy: the same file has another
    // number then, and maybe another time.
    if moved == stamp || (found.is_file() && moved.len == stamp.len && has_content(to, read)) {
        return Ok(true);
    }
    // The name can have one more file by now. A link never takes the place of
    // a file, but some file systems have none.
    loop {
        let (back, _) = free_name(dir, name, false);
        match std::fs::hard_link(to, &back) {
            Ok(()) => std::fs::remove_file(to).map_err(io("cannot move a file"))?,
            Err(e) if e.kind() == ErrorKind::AlreadyExists => continue,
            Err(_) => std::fs::rename(to, &back).map_err(io("cannot move a file"))?,
        }
        return Ok(false);
    }
}

/// True when a file has the content with this sha256. Without one, nobody read
/// the file: its name or its length was bad, and that is still the same.
fn has_content(path: &Path, hash: Option<&str>) -> bool {
    hash.is_none_or(|hash| {
        let mut bytes = Vec::new();
        let read = open(path).and_then(|mut f| f.read_to_end(&mut bytes));
        read.is_ok() && sha256_hex(bytes) == hash
    })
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
    id: String,
    charset: &'static Encoding,
    time: DateTime<Utc>,
    kind: EventKind,
    title: String,
) -> std::result::Result<Parsed, Reason> {
    if file == FileKind::Email {
        let raw = crate::email::read(bytes, time).map_err(|e| plain(&e))?;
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
            .map_err(|e| format!("the file is not JSON: {e}").into()),
        FileKind::Yaml => ygg_core::yaml::from_str(&text)
            .map(document)
            // The parser can name a key of the file.
            .map_err(|e| Reason {
                text: "the file is not YAML that can be read".into(),
                detail: Some(plain(&e)),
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
            Ok(Parsed::One(one_text(kind, id, time, title, text)))
        }
    }
}

/// The event of a file that is one text: a note, or the words of a recording.
/// `id` is the sha256 of the file.
fn one_text(
    kind: EventKind,
    id: String,
    time: DateTime<Utc>,
    title: String,
    text: String,
) -> RawEvent {
    RawEvent {
        kind,
        id,
        time: time.to_rfc3339_opts(SecondsFormat::Secs, true),
        people: Vec::new(),
        lang: None,
        team: None,
        title: Some(title),
        content: text,
        links: Vec::new(),
    }
}

/// An error without the words that say what kind of error it is.
fn plain(e: &Error) -> String {
    match e {
        Error::Invalid(text) | Error::External(text) => text.clone(),
        other => other.to_string(),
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
    fn a_file_is_settled_after_two_looks_or_when_it_is_old() {
        let (now, clock) = (Instant::now(), SystemTime::now());
        let secs = Duration::from_secs;
        let settled = |age: Option<u64>, seen: u64, settle: u64| {
            let changed = age.map(|a| clock - secs(a));
            is_settled(changed, clock, now, now + secs(seen), secs(settle))
        };
        // The clock of the file server can be behind.
        assert!(!settled(Some(10), 0, 5));
        assert!(!settled(Some(10), 4, 5));
        assert!(settled(Some(10), 5, 5));
        assert!(settled(None, 5, 5));
        // It waited there while no process looked.
        assert!(settled(Some(24 * 3600), 0, 5));
        assert!(!settled(Some(24 * 3600), 0, 48 * 3600));
        // The clock of the file server is ahead.
        let ahead = Some(clock + secs(60));
        assert!(!is_settled(ahead, clock, now, now + secs(4), secs(5)));
        assert!(is_settled(ahead, clock, now, now + secs(5), secs(5)));
    }

    #[test]
    fn a_file_that_took_the_name_goes_back() {
        let dir = tempfile::tempdir().unwrap();
        let (path, name) = (dir.path().join("a.txt"), OsStr::new("a.txt"));
        std::fs::write(&path, "read").unwrap();
        let stamp = Stamp::of(&std::fs::symlink_metadata(&path).unwrap());
        let read = sha256_hex("read");
        // As a program does it, after the last look at the name.
        std::fs::write(dir.path().join(".a.tmp"), "new").unwrap();
        std::fs::rename(dir.path().join(".a.tmp"), &path).unwrap();
        let to = dir.path().join("moved");
        assert!(!move_if_same(dir.path(), name, stamp, Some(&read), &to).unwrap());
        assert_eq!(std::fs::read(&path).unwrap(), b"new");
        assert!(!to.exists());
        // Nothing happens to it when the old one is deleted.
        put_away(dir.path(), name, stamp, None, &Target::Done, true).unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"new");
        let stamp = Stamp::of(&std::fs::symlink_metadata(&path).unwrap());
        put_away(dir.path(), name, stamp, None, &Target::Done, true).unwrap();
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    }

    /// On some file systems a rename is a copy: the file gets another number,
    /// and maybe another time.
    #[test]
    fn a_file_that_gets_a_new_number_by_the_move_is_the_same() {
        let dir = tempfile::tempdir().unwrap();
        let (path, name) = (dir.path().join("a.txt"), OsStr::new("a.txt"));
        let to = dir.path().join("moved");
        let moved = |content: &str, read: Option<&str>| {
            std::fs::write(&path, content).unwrap();
            let before = Stamp::of(&std::fs::symlink_metadata(&path).unwrap());
            let before = Stamp {
                modified: None,
                file: (before.file.0, before.file.1 + 1),
                ..before
            };
            let read = read.map(sha256_hex);
            let moved = move_if_same(dir.path(), name, before, read.as_deref(), &to).unwrap();
            assert_eq!((to.exists(), path.exists()), (moved, !moved));
            let _ = std::fs::remove_file(&to);
            moved
        };
        assert!(moved("read", Some("read")));
        // Another file with the same length.
        assert!(!moved("anew", Some("read")));
        // Nobody read the file: its name or its length was bad.
        assert!(moved("read", None));
    }

    /// Only the time in which the model reads others counts.
    #[test]
    fn an_outage_does_not_count_for_a_recording() {
        let start = DateTime::UNIX_EPOCH;
        let at = |hours: i64| start + TimeDelta::hours(hours);
        let fail = |last: Option<Unheard>, hours: i64, heard: i64| {
            let heard = (heard >= 0).then(|| at(heard));
            Unheard::again(last, at(hours), heard, "no connection".into())
        };
        let first = fail(None, 0, -1);
        assert_eq!((first.wait, first.counted), (60, 0));
        let mut away = first.clone();
        for hours in 1..100 {
            away = fail(Some(away), hours, -1);
        }
        assert_eq!((away.wait, away.counted), (3600, 0));
        // The outage counts as 8 hours at most, so it needs two more.
        let mut last = away;
        for (hours, heard, counted) in [
            (100, 99, 8),
            (101, 99, 8),
            (102, 101, 10),
            (130, 129, 18),
            (138, 137, 26),
        ] {
            last = fail(Some(last), hours, heard);
            assert_eq!(last.counted, counted * 3600, "{hours}");
        }
        // The clock moved back.
        let back = fail(Some(last.clone()), 0, 139);
        assert_eq!(back.counted, last.counted);
        assert_eq!(last.rest(at(0)), Duration::from_secs(3600));
        assert_eq!(last.rest(at(139)), Duration::ZERO);
        assert_eq!(last.rest(at(138)), Duration::from_secs(3600));
    }

    /// Rows of an older version, and what a new one saves.
    #[test]
    fn a_file_on_record_can_be_read() {
        let read = |v| serde_json::from_value::<Known>(v).unwrap();
        let old = read(serde_json::json!({ "mark": "1", "target": { "failed": "no text" } }));
        let reason = Reason::from("no text");
        assert_eq!(old.target, Some(Target::Failed(reason.clone())));
        assert_eq!(old.unheard, None);
        let done = read(serde_json::json!({ "mark": "1", "target": "done" }));
        assert_eq!(done.target, Some(Target::Done));
        let since = "2026-12-01T08:00:00Z";
        let waits = read(serde_json::json!({ "mark": "1", "unheard_since": since }));
        assert_eq!((waits.target, waits.unheard), (None, None));
        // The detail stays out of the store.
        let detail = Some("MARK".to_string());
        let target = Target::Failed(Reason { detail, ..reason });
        let row = serde_json::to_string(&target).unwrap();
        assert_eq!(row, r#"{"failed":"no text"}"#);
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
        put_away(
            dir.path(),
            OsStr::new("a.txt"),
            stamp,
            None,
            &Target::Done,
            false,
        )
        .unwrap();
        assert!(path.exists());
    }
}
