//! GitHub and GitHub Enterprise Server over the REST API.
//!
//! Commits are made with the Git data API: blobs, a tree, a commit, and then
//! the branch. So a branch never shows a half-made change.
//!
//! The token belongs to a service account that can write to the repository.
//! It needs "contents" and "pull requests" (read and write). Yggdrasil works
//! for many people through this one account, so the id of the person goes
//! into the author of each commit.

use crate::local::{check_head, check_path};
use crate::remote::{
    self, Api, Check, Entry, MERGE_LIMIT, MERGE_PATIENCE, MOST_COMMITS, Own, Trees, author_of,
    by_path, check_branch, check_names, file_id, identity, is_commit_id, is_status, number,
    split_message,
};
use async_trait::async_trait;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use ygg_core::ports::{Forge, Merged, NewPr, PrInfo, PrState};
use ygg_core::repo::FileChange;
use ygg_core::{Error, Result};
use ygg_http::reqwest::{Method, Url};

/// Entries in one page. This is the most that GitHub gives.
const PAGE: &str = "100";
/// GitHub shows at most this many files in a comparison.
const COMPARE_FILES: usize = 300;
/// Above this number of files, one full list is cheaper than single lookups.
const MANY_FILES: usize = 24;
/// Limits for one "make a tree" request. Bigger changes use several.
const TREE_ENTRIES: usize = 500;
const TREE_BYTES: usize = 4 << 20;
/// A bigger text file is sent as a blob of its own.
const INLINE_BYTES: usize = 1 << 20;
/// GitHub refuses a longer description, comment or title.
const TEXT_LIMIT: usize = 65_536;
const TITLE_LIMIT: usize = 256;
/// How many comparisons to remember.
const MEMORY: usize = 2_000;
/// How many bytes of files to remember.
const FILE_MEMORY: usize = 32 << 20;
/// Right after a commit is made, GitHub can say that a file is not there, or
/// that there is no such commit. After this time, the answer is taken as final.
const SETTLED: Duration = Duration::from_secs(60);
/// The Git data API refuses to work in an empty repository. So the first
/// commit is made in two steps: a commit with this message and file, then the
/// real first commit in its place.
const BOOTSTRAP: &str = "yggdrasil: prepare the empty repository";
const BOOTSTRAP_FILE: &str = ".yggdrasil";

/// Where the tree repository is, on GitHub.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GitHubConfig {
    /// Address of the REST API. For GitHub Enterprise Server:
    /// `https://<host>/api/v3`.
    #[serde(default = "default_api_url")]
    pub api_url: String,
    /// User or organization that owns the repository.
    pub owner: String,
    /// Name of the repository.
    pub repo: String,
    /// Name of the environment variable that holds the access token.
    pub token_env: String,
    /// The main branch.
    #[serde(default = "default_branch")]
    pub branch: String,
}

fn default_api_url() -> String {
    "https://api.github.com".into()
}

fn default_branch() -> String {
    "main".into()
}

/// A repository on GitHub.
pub struct GitHubForge {
    api: Api,
    config: GitHubConfig,
    /// Set when the main branch is known to hold a real first commit.
    started: AtomicBool,
    /// The newest comparison for each head commit.
    compared: Mutex<HashMap<String, Arc<Comparison>>>,
    /// Files by commit and path. See [`FileMemory`].
    files: Mutex<FileMemory>,
    /// See [`Named`].
    named: Mutex<Named>,
}

/// Files that were read, by commit id and path. A commit never changes, so
/// they never get old. The merge bot reads the files of each open pull
/// request again and again, and GitHub allows about 5000 requests an hour.
#[derive(Default)]
struct FileMemory {
    files: HashMap<(String, String), Known>,
    bytes: usize,
}

struct Known {
    data: Option<Vec<u8>>,
    /// When the first answer came.
    first: Instant,
    /// False when GitHub said "no such file" and that can still be wrong.
    sure: bool,
}

impl Known {
    fn size(&self) -> usize {
        self.data.as_ref().map_or(0, Vec::len) + 200
    }
}

impl FileMemory {
    /// The outer `None`: not known, ask GitHub.
    fn get(&self, commit: &str, path: &str) -> Option<Option<Vec<u8>>> {
        let known = self.files.get(&(commit.to_string(), path.to_string()))?;
        known.sure.then(|| known.data.clone())
    }

    fn put(&mut self, commit: &str, path: &str, data: Option<Vec<u8>>, now: Instant) {
        let key = (commit.to_string(), path.to_string());
        let old = self.files.remove(&key);
        self.bytes -= old.as_ref().map_or(0, Known::size);
        let first = old.map_or(now, |k| k.first);
        let known = Known {
            sure: data.is_some() || now.duration_since(first) >= SETTLED,
            data,
            first,
        };
        let size = known.size();
        if size > FILE_MEMORY / 8 {
            return;
        }
        if self.bytes + size > FILE_MEMORY {
            *self = Self::default();
        }
        self.bytes += size;
        self.files.insert(key, known);
    }
}

/// The commits that GitHub named, and when it named them first. The parts of
/// GitHub do not learn of a new commit at the same moment.
#[derive(Default)]
struct Named {
    first: HashMap<String, Instant>,
    order: VecDeque<String>,
}

impl Named {
    fn put(&mut self, commit: &str, now: Instant) {
        if self.first.contains_key(commit) {
            return;
        }
        if self.order.len() >= MEMORY
            && let Some(oldest) = self.order.pop_front()
        {
            self.first.remove(&oldest);
        }
        self.first.insert(commit.to_string(), now);
        self.order.push_back(commit.to_string());
    }

    /// True when a part of GitHub can still not know this commit.
    fn is_new(&self, commit: &str, now: Instant) -> bool {
        let first = self.first.get(commit);
        first.is_some_and(|first| now.duration_since(*first) < SETTLED)
    }
}

/// What changed on a branch since it left the main branch.
struct Comparison {
    /// The commit of the main branch that it was compared with.
    main: String,
    merge_base: String,
    /// The changed paths. `None` when there are too many for one answer.
    paths: Option<Vec<String>>,
}

#[derive(Deserialize)]
struct Repo {
    private: Option<bool>,
    permissions: Option<Permissions>,
}

#[derive(Deserialize)]
struct Permissions {
    #[serde(default)]
    push: bool,
}

#[derive(Deserialize)]
struct Ref {
    object: Sha,
}

#[derive(Deserialize)]
struct Sha {
    sha: String,
}

#[derive(Deserialize)]
struct Commit {
    message: String,
    tree: Sha,
    parents: Vec<Sha>,
}

#[derive(Deserialize)]
struct PullCommit {
    commit: CommitText,
}

#[derive(Deserialize)]
struct CommitText {
    author: Option<Person>,
}

#[derive(Deserialize)]
struct Person {
    name: String,
    email: String,
}

#[derive(Deserialize)]
struct Content {
    #[serde(rename = "type")]
    kind: String,
    sha: String,
    encoding: Option<String>,
    content: Option<String>,
}

#[derive(Deserialize)]
struct Blob {
    content: String,
    encoding: String,
}

#[derive(Deserialize)]
struct TreeAnswer {
    tree: Vec<TreeEntry>,
    #[serde(default)]
    truncated: bool,
}

#[derive(Deserialize)]
struct TreeEntry {
    path: String,
    #[serde(default)]
    mode: String,
    #[serde(rename = "type")]
    kind: String,
    sha: String,
}

#[derive(Deserialize)]
struct Compared {
    merge_base_commit: Sha,
    #[serde(default)]
    files: Vec<ComparedFile>,
}

/// The commits in the answer of a comparison.
#[derive(Deserialize)]
struct ComparedCommits {
    total_commits: usize,
    commits: Vec<ComparedCommit>,
}

#[derive(Deserialize)]
struct ComparedCommit {
    sha: String,
    parents: Vec<Sha>,
}

#[derive(Deserialize)]
struct ComparedFile {
    filename: String,
    #[serde(default)]
    status: String,
    previous_filename: Option<String>,
}

#[derive(Deserialize)]
struct MergeAnswer {
    sha: String,
}

#[derive(Deserialize)]
struct Pull {
    number: u64,
    title: String,
    state: String,
    merged_at: Option<String>,
    merge_commit_sha: Option<String>,
    /// Missing in lists. `null` while GitHub still checks.
    mergeable: Option<bool>,
    html_url: Option<String>,
    base: Side,
    head: Side,
}

#[derive(Deserialize)]
struct Side {
    #[serde(rename = "ref")]
    branch: String,
    sha: String,
    /// `null` when a fork was deleted.
    repo: Option<SideRepo>,
}

#[derive(Deserialize)]
struct SideRepo {
    full_name: String,
}

impl Pull {
    /// True when the branch is in our own repository, not in a fork.
    fn own_branch(&self) -> bool {
        match (&self.head.repo, &self.base.repo) {
            (Some(h), Some(b)) => h.full_name == b.full_name,
            _ => false,
        }
    }

    fn state(&self) -> PrState {
        match (&self.merged_at, self.state.as_str()) {
            (Some(_), _) => PrState::Merged,
            (None, "open") => PrState::Open,
            _ => PrState::Closed,
        }
    }
}

impl GitHubForge {
    /// Read the token from the environment and make the client. `env` looks
    /// up an environment variable. This makes no request: see
    /// [`GitHubForge::check_access`].
    pub fn connect(config: GitHubConfig, env: impl Fn(&str) -> Option<String>) -> Result<Self> {
        check_names(&config.owner, &config.repo, &config.branch)?;
        let api = Api::new(
            &config.api_url,
            "Bearer",
            &config.token_env,
            env,
            vec![
                ("accept", "application/vnd.github+json"),
                // The shape of the answers belongs to this version.
                ("x-github-api-version", "2022-11-28"),
            ],
        )?;
        Ok(Self {
            api,
            config,
            started: AtomicBool::new(false),
            compared: Mutex::new(HashMap::new()),
            files: Mutex::default(),
            named: Mutex::default(),
        })
    }

    /// Check that the repository exists and that the token can write to it.
    /// Call it at the start, to show a wrong setting early.
    pub async fn check_access(&self) -> Result<()> {
        match self.repo().await?.permissions {
            Some(p) if !p.push => Err(Error::Denied(format!(
                "the forge account has no write access to {}/{}",
                self.config.owner, self.config.repo
            ))),
            _ => Ok(()),
        }
    }

    fn url(&self, parts: &[&str], query: &[(&str, &str)]) -> Url {
        let mut all = vec!["repos", &self.config.owner, &self.config.repo];
        all.extend_from_slice(parts);
        self.api.url(&all, query)
    }

    async fn repo(&self) -> Result<Repo> {
        self.get("read the repository", self.url(&[], &[])).await
    }

    async fn get<T: DeserializeOwned>(&self, what: &str, url: Url) -> Result<T> {
        ygg_http::send_json(what, || self.api.request(Method::GET, url.clone()))
            .await
            .map_err(rate_limit)
    }

    async fn write<T: DeserializeOwned>(
        &self,
        what: &str,
        method: Method,
        url: Url,
        body: &Value,
    ) -> Result<T> {
        ygg_http::send_json(what, || {
            self.api.request(method.clone(), url.clone()).json(body)
        })
        .await
        .map_err(rate_limit)
    }

    fn named(&self) -> std::sync::MutexGuard<'_, Named> {
        self.named.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// GitHub named this commit.
    fn note(&self, commit: &str) {
        self.named().put(commit, Instant::now());
    }

    /// GitHub says that it does not know one of these commits. When it named
    /// one of them itself only now, the next try can work.
    fn no_commit(&self, commits: &[&str], e: Error) -> Error {
        let now = Instant::now();
        let new = commits.iter().find(|c| self.named().is_new(c, now));
        match new {
            Some(new) if !e.to_string().contains("No common ancestor") => Error::external(format!(
                "a part of GitHub does not know the new commit {new} yet: {e}"
            )),
            _ => e,
        }
    }

    /// The newest commit of a branch.
    async fn tip(&self, branch: &str) -> Result<Option<String>> {
        let url = self.url(&["git", "ref", "heads", branch], &[]);
        match self.get::<Ref>("read a branch", url).await {
            Ok(r) => {
                self.note(&r.object.sha);
                Ok(Some(r.object.sha))
            }
            Err(Error::NotFound(_)) => Ok(None),
            // "Git Repository is empty."
            Err(e) if is_status(&e, 409) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// The commit id for a commit id or a branch name.
    async fn resolve(&self, rev: &str) -> Result<String> {
        if is_commit_id(rev) {
            return Ok(rev.to_string());
        }
        check_branch(rev)?;
        self.tip(rev)
            .await?
            .ok_or_else(|| Error::not_found(format!("revision {rev}")))
    }

    async fn commit(&self, sha: &str) -> Result<Commit> {
        let url = self.url(&["git", "commits", sha], &[]);
        match self.get("read a commit", url).await {
            Err(e @ Error::NotFound(_)) => {
                tracing::debug!(error = %e, "no such commit");
                Err(self.no_commit(&[sha], Error::not_found(format!("revision {sha}"))))
            }
            other => other,
        }
    }

    /// True for the first half of a first commit. See [`BOOTSTRAP`].
    async fn is_bootstrap(&self, sha: &str) -> Result<bool> {
        let c = self.commit(sha).await?;
        Ok(c.parents.is_empty() && c.message.trim() == BOOTSTRAP)
    }

    /// What is at a path. `None` when nothing is there, or a folder.
    async fn content(&self, commit: &str, path: &str) -> Result<Option<Content>> {
        let url = self.url(&["contents", path], &[("ref", commit)]);
        match self.get::<Value>("read a file", url).await {
            // A folder is a list.
            Ok(Value::Array(_)) => Ok(None),
            Ok(v) => Ok(Some(serde_json::from_value(v).map_err(|e| {
                Error::external(format!("read a file: the answer is not as expected: {e}"))
            })?)),
            // A part of GitHub can be a moment behind and not know a new
            // commit. That must not look like a deleted file.
            Err(Error::NotFound(m)) if m.contains("No commit found") => {
                let e = Error::not_found(format!("revision {commit}"));
                Err(self.no_commit(&[commit], e))
            }
            Err(Error::NotFound(_)) => {
                self.commit(commit).await?;
                Ok(None)
            }
            Err(e) => Err(e),
        }
    }

    /// The content of a file, from GitHub.
    async fn fetch(&self, commit: &str, path: &str) -> Result<Option<Vec<u8>>> {
        let Some(c) = self.content(commit, path).await? else {
            return Ok(None);
        };
        if c.kind != "file" {
            return Ok(None);
        }
        let text = match (c.encoding.as_deref(), c.content) {
            (Some("base64"), Some(text)) => text,
            // GitHub leaves out the content of a file above 1 MB.
            _ => {
                let url = self.url(&["git", "blobs", &c.sha], &[]);
                let blob: Blob = self.get("read a big file", url).await?;
                if blob.encoding != "base64" {
                    return Err(Error::external(format!(
                        "read a big file: unknown encoding {}",
                        blob.encoding
                    )));
                }
                blob.content
            }
        };
        // The text has line breaks.
        let text: String = text.split_ascii_whitespace().collect();
        BASE64
            .decode(text)
            .map(Some)
            .map_err(|e| Error::external(format!("read a file: {e}")))
    }

    async fn tree(&self, id: &str, recursive: bool) -> Result<TreeAnswer> {
        // Any value of `recursive` turns it on, also "false".
        let query: &[(&str, &str)] = if recursive {
            &[("recursive", "1")]
        } else {
            &[]
        };
        self.get("list files", self.url(&["git", "trees", id], query))
            .await
    }

    /// A new tree: the tree of `parent` with the changes. `None` when there
    /// is nothing to do.
    async fn make_tree(
        &self,
        parent: Option<(&str, &str)>,
        mut changes: BTreeMap<String, Option<Vec<u8>>>,
    ) -> Result<Option<String>> {
        // GitHub refuses to delete a file that is not there.
        let gone: Vec<String> = changes
            .iter()
            .filter(|(_, c)| c.is_none())
            .map(|(p, _)| p.clone())
            .collect();
        if let (Some((commit, _)), true) = (parent, gone.len() > MANY_FILES) {
            let there: HashSet<String> =
                self.files(commit).await?.into_iter().map(|f| f.0).collect();
            changes.retain(|p, c| c.is_some() || there.contains(p));
        } else {
            for path in gone {
                let there = match parent {
                    Some((commit, _)) => self.content(commit, &path).await?.is_some(),
                    None => false,
                };
                if !there {
                    changes.remove(&path);
                }
            }
        }
        let mut tree = parent.map(|(_, tree)| tree.to_string());
        let mut made = false;
        let (mut batch, mut bytes) = (Vec::new(), 0);
        let mut todo = changes.into_iter().peekable();
        while let Some((path, content)) = todo.next() {
            let mut entry = json!({ "path": path, "mode": "100644", "type": "blob" });
            match content {
                None => entry["sha"] = Value::Null,
                Some(data) => match String::from_utf8(data) {
                    Ok(text) if text.len() <= INLINE_BYTES && !text.contains('\0') => {
                        bytes += text.len();
                        entry["content"] = json!(text);
                    }
                    Ok(text) => entry["sha"] = json!(self.make_blob(text.as_bytes()).await?),
                    Err(e) => entry["sha"] = json!(self.make_blob(e.as_bytes()).await?),
                },
            }
            batch.push(entry);
            if todo.peek().is_none() || batch.len() >= TREE_ENTRIES || bytes >= TREE_BYTES {
                let mut body = json!({ "tree": std::mem::take(&mut batch) });
                if let Some(base) = &tree {
                    body["base_tree"] = json!(base);
                }
                bytes = 0;
                let url = self.url(&["git", "trees"], &[]);
                let new: Sha = self.write("make a tree", Method::POST, url, &body).await?;
                tree = Some(new.sha);
                made = true;
            }
        }
        Ok(tree.filter(|_| made))
    }

    async fn make_blob(&self, data: &[u8]) -> Result<String> {
        let body = json!({ "content": BASE64.encode(data), "encoding": "base64" });
        let url = self.url(&["git", "blobs"], &[]);
        let made: Sha = self.write("write a file", Method::POST, url, &body).await?;
        Ok(made.sha)
    }

    /// A new commit. No branch shows it yet.
    async fn make_commit(
        &self,
        tree: &str,
        parents: &[&str],
        message: &str,
        author: Option<&str>,
    ) -> Result<String> {
        let person = |who| {
            let (name, email) = identity(who);
            json!({ "name": name, "email": email })
        };
        let body = json!({
            "message": message,
            "tree": tree,
            "parents": parents,
            "author": person(author),
            "committer": person(None),
        });
        let url = self.url(&["git", "commits"], &[]);
        let made: Sha = self
            .write("make a commit", Method::POST, url, &body)
            .await?;
        self.note(&made.sha);
        Ok(made.sha)
    }

    /// Move a branch to a commit.
    async fn move_branch(&self, branch: &str, commit: &str, force: bool) -> Result<()> {
        let url = self.url(&["git", "refs", "heads", branch], &[]);
        let body = json!({ "sha": commit, "force": force });
        self.write::<Ref>("move a branch", Method::PATCH, url, &body)
            .await?;
        Ok(())
    }

    /// Delete the branch of a finished pull request. A failure only leaves
    /// an old branch behind, so it is logged and not returned.
    async fn drop_branch(&self, branch: &str) {
        if branch == self.config.branch {
            return;
        }
        let url = self.url(&["git", "refs", "heads", branch], &[]);
        let r = ygg_http::send("delete a branch", || {
            self.api.request(Method::DELETE, url.clone())
        })
        .await;
        match r {
            // GitHub can be set up to delete the branch by itself. Then the
            // answer is 422 "Reference does not exist".
            Ok(_) | Err(Error::NotFound(_) | Error::Conflict(_)) => {}
            Err(e) => tracing::warn!(branch, error = %e, "an old branch was not deleted"),
        }
    }

    async fn pull(&self, id: &str) -> Result<Pull> {
        let n = number(id)?.to_string();
        let url = self.url(&["pulls", &n], &[]);
        let pull: Pull = match self.get("read a pull request", url).await {
            Err(Error::NotFound(_)) => {
                return Err(Error::not_found(format!("pull request {id}")));
            }
            other => other?,
        };
        if pull.base.branch != self.config.branch {
            return Err(Error::invalid(format!(
                "pull request {id} does not go to the branch {}",
                self.config.branch
            )));
        }
        Ok(pull)
    }

    /// An open pull request, with its newest head commit.
    async fn open_pull(&self, id: &str) -> Result<Pull> {
        let mut pull = self.pull(id).await?;
        self.refresh(&mut pull).await?;
        if pull.state() == PrState::Open {
            Ok(pull)
        } else {
            Err(Error::Conflict(format!("pull request {id} is not open")))
        }
    }

    /// Read the head commit from the branch. GitHub copies it into the pull
    /// request a moment later, and the merge bot must not review old files.
    async fn refresh(&self, pull: &mut Pull) -> Result<()> {
        if pull.state() == PrState::Open
            && pull.own_branch()
            && let Some(tip) = self.tip(&pull.head.branch).await?
        {
            pull.head.sha = tip;
        }
        Ok(())
    }

    async fn pulls(&self, query: &[(&str, &str)]) -> Result<Vec<Pull>> {
        let mut all: BTreeMap<u64, Pull> = BTreeMap::new();
        for page in 1u64.. {
            let page = page.to_string();
            let mut query = query.to_vec();
            query.extend([("per_page", PAGE), ("page", page.as_str())]);
            let url = self.url(&["pulls"], &query);
            let pulls: Vec<Pull> = self.get("list pull requests", url).await?;
            // A page can have fewer entries than asked for: only an empty
            // page is the end.
            if pulls.is_empty() {
                break;
            }
            all.extend(pulls.into_iter().map(|p| (p.number, p)));
        }
        Ok(all.into_values().collect())
    }

    async fn edit(&self, id: &str, body: Value) -> Result<()> {
        let n = number(id)?.to_string();
        let url = self.url(&["pulls", &n], &[]);
        self.write::<Value>("change a pull request", Method::PATCH, url, &body)
            .await?;
        Ok(())
    }

    fn remembered(&self, head: &str) -> Option<Arc<Comparison>> {
        let memory = self.compared.lock().unwrap_or_else(|p| p.into_inner());
        memory.get(head).cloned()
    }

    /// Compare two commits. The answer for two commit ids never changes.
    async fn compare(&self, main: &str, head: &str) -> Result<Arc<Comparison>> {
        if let Some(c) = self.remembered(head).filter(|c| c.main == main) {
            return Ok(c);
        }
        // The files are all in the first page. We do not need the commits.
        let query = [("per_page", "1"), ("page", "1")];
        let url = self.url(&["compare", &format!("{main}...{head}")], &query);
        let got: Compared = match self.get("compare two commits", url).await {
            Err(e @ Error::NotFound(_)) => return Err(self.no_commit(&[main, head], e)),
            other => other?,
        };
        let paths = (got.files.len() < COMPARE_FILES).then(|| {
            let mut paths: Vec<String> = got
                .files
                .into_iter()
                // A renamed file is one entry. It changes two paths. The
                // source of a copy stays as it is.
                .flat_map(|f| {
                    let old = f.previous_filename.filter(|_| f.status != "copied");
                    [Some(f.filename), old]
                })
                .flatten()
                .collect();
            paths.sort();
            paths.dedup();
            paths
        });
        let c = Arc::new(Comparison {
            main: main.to_string(),
            merge_base: got.merge_base_commit.sha,
            paths,
        });
        let mut memory = self.compared.lock().unwrap_or_else(|p| p.into_inner());
        if memory.len() >= MEMORY {
            memory.clear();
        }
        memory.insert(head.to_string(), c.clone());
        Ok(c)
    }

    /// The comparison of a pull request with the main branch. After the
    /// merge: with the main branch just before the merge.
    async fn compare_pull(&self, pull: &Pull) -> Result<Arc<Comparison>> {
        self.note(&pull.head.sha);
        let main = match (&pull.merge_commit_sha, pull.state()) {
            (Some(merge), PrState::Merged) => {
                self.note(merge);
                let parents = self.commit(merge).await?.parents;
                let first = parents.into_iter().next();
                first
                    .ok_or_else(|| Error::internal("a merge commit without a parent"))?
                    .sha
            }
            _ => self
                .tip(&self.config.branch)
                .await?
                .ok_or_else(|| Error::internal("main branch vanished"))?,
        };
        self.compare(&main, &pull.head.sha).await
    }

    fn info(&self, pull: Pull, base: &str) -> PrInfo {
        let state = pull.state();
        let branch = if pull.own_branch() {
            pull.head.branch
        } else {
            // A branch of a fork can have the same name as one of ours.
            let repo = pull.head.repo.map(|r| r.full_name).unwrap_or_default();
            format!("{repo}:{}", pull.head.branch)
        };
        PrInfo {
            id: pull.number.to_string(),
            branch,
            title: pull.title,
            state,
            base_commit: base.to_string(),
            head_commit: pull.head.sha,
            // Before the merge, this field is a test merge.
            merged_commit: pull.merge_commit_sha.filter(|_| state == PrState::Merged),
            url: pull.html_url,
        }
    }

    async fn full_info(&self, mut pull: Pull) -> Result<PrInfo> {
        self.refresh(&mut pull).await?;
        let base = match self.compare_pull(&pull).await {
            Ok(c) => c.merge_base.clone(),
            // It has no commit in common with the main branch. That is an
            // error for open ones only: the end of the others must be seen.
            Err(Error::NotFound(_)) if pull.state() == PrState::Closed => pull.base.sha.clone(),
            Err(Error::NotFound(m)) => return Err(Error::Invalid(m)),
            Err(e) => return Err(e),
        };
        Ok(self.info(pull, &base))
    }

    /// The newest pull request of a branch in our repository.
    async fn pull_of(&self, branch: &str) -> Result<Option<Pull>> {
        let head = format!("{}:{branch}", self.config.owner);
        let query = [
            ("state", "all"),
            ("base", self.config.branch.as_str()),
            ("head", head.as_str()),
        ];
        let found = self.pulls(&query).await?;
        Ok(found
            .into_iter()
            .rfind(|p| p.head.branch == branch && p.own_branch()))
    }

    /// The identity that a pull request was made for: the author of its
    /// oldest commit that Yggdrasil made.
    async fn author(&self, number: u64) -> Result<Option<String>> {
        let n = number.to_string();
        for page in 1u64.. {
            let page = page.to_string();
            let query = [("per_page", PAGE), ("page", page.as_str())];
            let url = self.url(&["pulls", &n, "commits"], &query);
            // The oldest commit comes first.
            let commits: Vec<PullCommit> = self.get("list commits", url).await?;
            if commits.is_empty() {
                break;
            }
            let ours = commits
                .into_iter()
                .filter_map(|c| c.commit.author)
                .find_map(|p| author_of(&p.name, &p.email));
            if ours.is_some() {
                return Ok(ours);
            }
        }
        Ok(None)
    }
}

/// GitHub says "forbidden" when the account made too many requests. Older
/// versions of GitHub Enterprise Server call it abuse.
fn rate_limit(e: Error) -> Error {
    let limited = is_status(&e, 429)
        || is_status(&e, 403) && {
            let text = e.to_string().to_lowercase();
            text.contains("rate limit") || text.contains("abuse detection")
        };
    if limited {
        tracing::warn!(error = %e, "GitHub rate limit");
        return Error::RateLimited {
            // GitHub asks to wait at least one minute.
            retry_after: Duration::from_secs(60),
        };
    }
    e
}

/// Cut a text that GitHub would refuse, and say so in the text. The full
/// data is in the store and in the files.
fn fit(text: &str, limit: usize, note: &str) -> String {
    let size = |t: &str| t.encode_utf16().count();
    if size(text) <= limit {
        return text.to_string();
    }
    let mut left = limit - size(note);
    let kept: String = text
        .chars()
        .take_while(|c| {
            let fits = c.len_utf16() <= left;
            left = left.saturating_sub(c.len_utf16());
            fits
        })
        .collect();
    kept + note
}

fn fit_text(text: &str) -> String {
    let note = format!("\n\n[This text was cut here. GitHub allows {TEXT_LIMIT} characters.]");
    fit(text, TEXT_LIMIT, &note)
}

#[async_trait]
impl Trees for GitHubForge {
    async fn folder(&self, id: &str) -> Result<Vec<Entry>> {
        let answer = self.tree(id, false).await?;
        if answer.truncated {
            return Err(Error::external(format!(
                "list files: folder {id} has too many entries for the forge"
            )));
        }
        Ok(answer
            .tree
            .into_iter()
            .map(|e| match e.kind == "tree" {
                true => (e.path, e.sha, true),
                false => (e.path, file_id(&e.mode, e.sha), false),
            })
            .map(|(path, id, folder)| Entry { path, id, folder })
            .collect())
    }

    async fn files(&self, commit: &str) -> Result<Vec<(String, String)>> {
        let mut out = Vec::new();
        let mut stack = vec![(String::new(), commit.to_string())];
        while let Some((prefix, id)) = stack.pop() {
            let answer = self.tree(&id, true).await?;
            if !answer.truncated {
                out.extend(
                    answer
                        .tree
                        .into_iter()
                        .filter(|e| e.kind != "tree")
                        .map(|e| {
                            let id = file_id(&e.mode, e.sha);
                            (format!("{prefix}{}", e.path), id)
                        }),
                );
                continue;
            }
            // Too big for one answer: read this folder alone, then each
            // folder inside it.
            for e in self.folder(&id).await? {
                let path = format!("{prefix}{}", e.path);
                if e.folder {
                    stack.push((format!("{path}/"), e.id));
                } else {
                    out.push((path, e.id));
                }
            }
        }
        out.sort();
        Ok(out)
    }

    async fn own_commits(&self, main: &str, head: &str) -> Result<Option<Vec<Own>>> {
        let mut own = Vec::new();
        for page in 1u64.. {
            let page = page.to_string();
            let query = [("per_page", PAGE), ("page", page.as_str())];
            let url = self.url(&["compare", &format!("{main}...{head}")], &query);
            let got: ComparedCommits = match self.get("list commits", url).await {
                Err(e @ Error::NotFound(_)) => return Err(self.no_commit(&[main, head], e)),
                other => other?,
            };
            let end = got.commits.is_empty();
            own.extend(got.commits.into_iter().map(|c| {
                let parents = c.parents.into_iter().map(|p| p.sha);
                (c.sha, parents.collect())
            }));
            if got.total_commits > MOST_COMMITS || own.len() > MOST_COMMITS {
                return Ok(None);
            }
            if own.len() >= got.total_commits {
                break;
            }
            if end {
                return Err(Error::external("list commits: some of them are missing"));
            }
        }
        Ok(Some(own))
    }

    async fn is_part_of(&self, commit: &str, tip: &str) -> Result<bool> {
        let query = [("per_page", "1"), ("page", "1")];
        let url = self.url(&["compare", &format!("{tip}...{commit}")], &query);
        let got: Compared = match self.get("compare two commits", url).await {
            Err(e @ Error::NotFound(_)) => return Err(self.no_commit(&[tip, commit], e)),
            other => other?,
        };
        Ok(got.merge_base_commit.sha == commit)
    }
}

#[async_trait]
impl Forge for GitHubForge {
    async fn is_public(&self) -> Result<Option<bool>> {
        Ok(self.repo().await?.private.map(|private| !private))
    }

    async fn head(&self) -> Result<Option<String>> {
        if let Some(id) = self.tip(&self.config.branch).await? {
            if !self.started.load(Ordering::Relaxed) {
                if self.is_bootstrap(&id).await? {
                    // `init` stopped half way. It can run again.
                    return Ok(None);
                }
                self.started.store(true, Ordering::Relaxed);
            }
            return Ok(Some(id));
        }
        // Nothing there: an empty repository, or a wrong setting?
        let url = self.url(&["branches"], &[("per_page", "1")]);
        let branches: Vec<Value> = self.get("list branches", url).await?;
        if branches.is_empty() {
            return Ok(None);
        }
        Err(Error::invalid(format!(
            "the repository {}/{} is not empty and has no branch {}",
            self.config.owner, self.config.repo, self.config.branch
        )))
    }

    async fn init(&self, files: Vec<FileChange>, message: &str) -> Result<String> {
        let exists = || Error::Conflict("the repository already has a main branch".into());
        let files = by_path(files)?;
        if self.head().await?.is_some() {
            return Err(exists());
        }
        if !files.values().any(Option::is_some) {
            return Err(Error::invalid("the first commit needs a file"));
        }
        let branch = &self.config.branch;
        if self.tip(branch).await?.is_none() {
            let (name, email) = identity(None);
            let person = json!({ "name": name, "email": email });
            let body = json!({
                "message": BOOTSTRAP,
                "content": BASE64.encode("This file is removed by the first commit.\n"),
                "branch": branch,
                "author": person,
                "committer": person,
            });
            let url = self.url(&["contents", BOOTSTRAP_FILE], &[]);
            let sent = self
                .write::<Value>("make the first commit", Method::PUT, url, &body)
                .await;
            // An error is fine when the file is there: an earlier try whose
            // answer got lost.
            if let Err(e) = sent
                && self.tip(branch).await?.is_none()
            {
                return Err(e);
            }
        }
        let tree = self
            .make_tree(None, files)
            .await?
            .ok_or_else(|| Error::invalid("the first commit needs a file"))?;
        let first = self.make_commit(&tree, &[], message, None).await?;
        // Look again right before the main branch is replaced.
        match self.tip(branch).await? {
            Some(tip) if self.is_bootstrap(&tip).await? => {}
            _ => return Err(exists()),
        }
        self.move_branch(branch, &first, true).await?;
        Ok(first)
    }

    async fn read(&self, rev: &str, path: &str) -> Result<Option<Vec<u8>>> {
        let commit = self.resolve(rev).await?;
        if check_path(path).is_err() {
            return Ok(None);
        }
        let memory = || self.files.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(known) = memory().get(&commit, path) {
            return Ok(known);
        }
        let data = self.fetch(&commit, path).await?;
        memory().put(&commit, path, data.clone(), Instant::now());
        Ok(data)
    }

    async fn list(&self, rev: &str) -> Result<Vec<(String, String)>> {
        let commit = self.resolve(rev).await?;
        match self.files(&commit).await {
            Err(Error::NotFound(_)) => {
                let e = Error::not_found(format!("revision {rev}"));
                Err(self.no_commit(&[&commit], e))
            }
            other => other,
        }
    }

    async fn open_pr(&self, new: NewPr) -> Result<PrInfo> {
        check_branch(&new.branch)?;
        let changes = by_path(new.changes)?;
        let taken = || Error::Conflict(format!("branch {} already exists", new.branch));
        if new.branch == self.config.branch || self.pull_of(&new.branch).await?.is_some() {
            return Err(taken());
        }
        let base = self.resolve(&new.base).await?;
        let base_tree = self.commit(&base).await?.tree.sha;
        let tree = self
            .make_tree(Some((&base, &base_tree)), changes)
            .await?
            .ok_or_else(|| Error::invalid("the change has no effect"))?;
        let head = self
            .make_commit(&tree, &[&base], &new.message, new.author.as_deref())
            .await?;

        let body = json!({ "ref": format!("refs/heads/{}", new.branch), "sha": head });
        let url = self.url(&["git", "refs"], &[]);
        match self
            .write::<Ref>("make a branch", Method::POST, url, &body)
            .await
        {
            Ok(_) => {}
            Err(Error::Conflict(m)) => match self.tip(&new.branch).await? {
                // The answer to an earlier try got lost.
                Some(tip) if tip == head => {}
                Some(_) => return Err(taken()),
                // A part of GitHub does not know the new commit yet.
                None if m.contains("Object does not exist") => return Err(Error::external(m)),
                None => return Err(Error::Invalid(m)),
            },
            Err(e) => return Err(e),
        }

        let body = json!({
            "base": self.config.branch,
            "head": new.branch,
            "title": fit(&new.title, TITLE_LIMIT, "…"),
            "body": fit_text(&new.body),
        });
        let url = self.url(&["pulls"], &[]);
        let sent = self
            .write::<Pull>("open a pull request", Method::POST, url, &body)
            .await;
        let pull = match sent {
            Ok(pull) => pull,
            Err(e) => match self.pull_of(&new.branch).await {
                Ok(Some(p)) if p.state() == PrState::Open => p,
                _ if remote::is_refusal(&e) => {
                    self.drop_branch(&new.branch).await;
                    // The branch is new, so this is not about a parallel change.
                    return Err(match e {
                        Error::Conflict(m) => Error::Invalid(m),
                        e => e,
                    });
                }
                _ => return Err(remote::not_known(&new.branch, &e)),
            },
        };
        Ok(self.info(pull, &base))
    }

    async fn find_pr(&self, branch: &str) -> Result<Option<PrInfo>> {
        if check_branch(branch).is_err() {
            return Ok(None);
        }
        match self.pull_of(branch).await? {
            Some(pull) => self.full_info(pull).await.map(Some),
            None => Ok(None),
        }
    }

    async fn get_pr(&self, id: &str) -> Result<PrInfo> {
        let pull = self.pull(id).await?;
        self.full_info(pull).await
    }

    async fn open_prs(&self) -> Result<Vec<PrInfo>> {
        let query = [
            ("state", "open"),
            ("base", self.config.branch.as_str()),
            ("sort", "created"),
            ("direction", "asc"),
        ];
        let mut out = Vec::new();
        for pull in self.pulls(&query).await? {
            if !pull.own_branch() {
                continue;
            }
            // An older comparison is good enough for a list. It saves one
            // request for each pull request after each merge.
            let base = match self.remembered(&pull.head.sha) {
                Some(c) => c.merge_base.clone(),
                None => match self.compare_pull(&pull).await {
                    Ok(c) => c.merge_base.clone(),
                    Err(e @ Error::RateLimited { .. }) => return Err(e),
                    // For example: a person replaced the branch with another
                    // history. One such pull request must not stop the work on
                    // all others. `get_pr` gives the error.
                    Err(e) => {
                        tracing::warn!(id = pull.number, error = %e, "a pull request cannot be compared");
                        pull.base.sha.clone()
                    }
                },
            };
            out.push(self.info(pull, &base));
        }
        Ok(out)
    }

    async fn pr_paths(&self, id: &str) -> Result<Vec<String>> {
        let mut pull = self.pull(id).await?;
        self.refresh(&mut pull).await?;
        // The files of an open pull request belong to the base commit that
        // the last look at it gave.
        let c = match self.remembered(&pull.head.sha) {
            Some(c) if pull.state() == PrState::Open => c,
            _ => self.compare_pull(&pull).await?,
        };
        match &c.paths {
            Some(paths) => Ok(paths.clone()),
            None => {
                let changed = remote::diff(self, &c.merge_base, &pull.head.sha).await?;
                Ok(changed.into_keys().collect())
            }
        }
    }

    async fn commit_to_pr(
        &self,
        id: &str,
        head: &str,
        changes: Vec<FileChange>,
        message: &str,
    ) -> Result<String> {
        let changes = by_path(changes)?;
        let pull = self.open_pull(id).await?;
        if !pull.own_branch() {
            return Err(Error::Denied(format!(
                "the branch of pull request {id} is in a fork"
            )));
        }
        check_head(id, head, &pull.head.sha)?;
        let parent = pull.head.sha;
        let old = self.commit(&parent).await?.tree.sha;
        let Some(tree) = self.make_tree(Some((&parent, &old)), changes).await? else {
            // Only files to delete, and they are gone already.
            return Ok(parent);
        };
        let author = self.author(pull.number).await?;
        let head = self
            .make_commit(&tree, &[&parent], message, author.as_deref())
            .await?;
        // Without force: a commit that someone pushed now is not lost.
        self.move_branch(&pull.head.branch, &head, false).await?;
        Ok(head)
    }

    async fn set_body(&self, id: &str, body: &str) -> Result<()> {
        self.pull(id).await?;
        self.edit(id, json!({ "body": fit_text(body) })).await
    }

    async fn comment(&self, id: &str, text: &str) -> Result<()> {
        let n = self.pull(id).await?.number.to_string();
        let url = self.url(&["issues", &n, "comments"], &[]);
        let body = json!({ "body": fit_text(text) });
        self.write::<Value>("add a comment", Method::POST, url, &body)
            .await?;
        Ok(())
    }

    async fn merge(&self, seen: &PrInfo, message: &str) -> Result<Merged> {
        let id = &seen.id;
        let pull = self.open_pull(id).await?;
        check_head(id, &seen.head_commit, &pull.head.sha)?;
        let (title, text) = split_message(message);
        let body = json!({
            "merge_method": "merge",
            "commit_title": title,
            "commit_message": text,
            // Merge exactly what we looked at.
            "sha": pull.head.sha,
        });
        let url = self.url(&["pulls", &pull.number.to_string(), "merge"], &[]);
        let limit = Instant::now() + MERGE_LIMIT;
        let mut deadline = limit;
        let mut wait = Duration::from_millis(200);
        let mut checked = String::new();
        let commit = loop {
            let main = self
                .tip(&self.config.branch)
                .await?
                .ok_or_else(|| Error::internal("main branch vanished"))?;
            if main != checked {
                match remote::check_merge(self, seen, &main).await? {
                    Check::Fine => {}
                    Check::Conflict => return Ok(Merged::Conflict),
                    // The next look compares with the new main branch.
                    Check::OtherBase(_) => return Err(remote::other_base(id)),
                }
                checked = main;
                deadline = limit.min(Instant::now() + MERGE_PATIENCE);
            }
            let e = match self
                .write::<MergeAnswer>("merge a pull request", Method::PUT, url.clone(), &body)
                .await
            {
                Ok(m) => break m.sha,
                Err(e) => e,
            };
            let mut now = self.pull(id).await?;
            if now.state() == PrState::Merged {
                // The answer to an earlier try got lost.
                break now
                    .merge_commit_sha
                    .ok_or_else(|| Error::external("the forge does not show the merge commit"))?;
            }
            self.refresh(&mut now).await?;
            if now.state() != PrState::Open || now.head.sha != pull.head.sha {
                return Err(Error::Conflict(format!(
                    "pull request {id} changed during the merge"
                )));
            }
            let text = e.to_string();
            let busy = match () {
                // "Base branch was modified" and "Head branch was modified":
                // GitHub is a moment behind.
                () if (is_status(&e, 405) || is_status(&e, 409))
                    && (text.contains("was modified") || text.contains("already in progress")) =>
                {
                    true
                }
                () if is_status(&e, 409) => return Ok(Merged::Conflict),
                // `false` is only for conflicts, not for rules.
                () if is_status(&e, 405) && now.mergeable == Some(false) => {
                    return Ok(Merged::Conflict);
                }
                // `null`: GitHub still checks for conflicts.
                () if is_status(&e, 405) && text.contains("not mergeable") => true,
                // A rule of the repository, for example a missing review.
                () if is_status(&e, 405) => return Err(Error::Denied(text)),
                () => false,
            };
            if !busy {
                return Err(e);
            }
            if Instant::now() >= deadline {
                tracing::warn!(id, error = %text, "the forge does not merge: building the change again");
                return Ok(Merged::Conflict);
            }
            tokio::time::sleep(wait).await;
            wait = (wait * 2).min(Duration::from_secs(3));
        };
        if pull.own_branch() {
            self.drop_branch(&pull.head.branch).await;
        }
        self.note(&commit);
        Ok(Merged::Done(commit))
    }

    async fn close(&self, id: &str) -> Result<()> {
        let pull = self.pull(id).await?;
        if pull.state() == PrState::Open {
            self.edit(id, json!({ "state": "closed" })).await?;
            if pull.own_branch() {
                self.drop_branch(&pull.head.branch).await;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn long_texts_are_cut_with_a_note() {
        assert_eq!(fit("short", 10, "…"), "short");
        assert_eq!(fit("0123456789a", 10, "…"), "012345678…");
        // Characters outside the basic plane count twice.
        assert_eq!(fit("𝄞𝄞𝄞𝄞", 6, "…"), "𝄞𝄞…");
        let long = "決".repeat(TEXT_LIMIT + 1);
        let cut = fit_text(&long);
        assert_eq!(cut.encode_utf16().count(), TEXT_LIMIT);
        assert!(cut.ends_with("characters.]"));
        assert_eq!(
            fit_text(&"決".repeat(TEXT_LIMIT)).chars().count(),
            TEXT_LIMIT
        );
    }

    #[test]
    fn a_commit_is_new_for_a_minute() {
        let mut named = Named::default();
        let start = Instant::now();
        let later = |s| start + Duration::from_secs(s);
        assert!(!named.is_new("c", start), "never named");
        named.put("c", start);
        named.put("c", later(50));
        assert!(named.is_new("c", later(59)));
        assert!(!named.is_new("c", later(61)), "the first time counts");
        for n in 0..MEMORY {
            named.put(&n.to_string(), start);
        }
        assert_eq!((named.first.len(), named.order.len()), (MEMORY, MEMORY));
        assert!(!named.is_new("c", start), "the oldest one is forgotten");
    }

    #[test]
    fn files_are_remembered_within_a_limit() {
        let mut m = FileMemory::default();
        let start = Instant::now();
        let later = |s| start + Duration::from_secs(s);
        assert!(m.get("c1", "a").is_none());
        m.put("c1", "a", Some(b"1".to_vec()), start);
        assert_eq!(m.get("c1", "a"), Some(Some(b"1".to_vec())));
        assert!(m.get("c2", "a").is_none(), "another commit");

        // "Not there" counts when GitHub still says so a minute later.
        m.put("c1", "b", None, start);
        assert!(m.get("c1", "b").is_none());
        m.put("c1", "b", None, later(30));
        assert!(m.get("c1", "b").is_none());
        m.put("c1", "b", None, later(61));
        assert_eq!(m.get("c1", "b"), Some(None));
        // The first answer was too early: the file is there.
        m.put("c1", "c", None, start);
        m.put("c1", "c", Some(vec![]), later(1));
        assert_eq!(m.get("c1", "c"), Some(Some(vec![])));

        // Big files do not fill the memory.
        m.put("c1", "big", Some(vec![0; FILE_MEMORY]), start);
        assert!(m.get("c1", "big").is_none());
        for i in 0..100 {
            m.put("c3", &i.to_string(), Some(vec![0; 1 << 20]), start);
            assert!(m.bytes <= FILE_MEMORY);
        }
        assert_eq!(m.bytes, m.files.values().map(Known::size).sum::<usize>());
        assert!(m.get("c3", "99").is_some());
    }

    #[test]
    fn rate_limits_are_seen() {
        let e = rate_limit(Error::Denied(
            "x: HTTP 403 Forbidden: You have triggered an abuse detection mechanism.".into(),
        ));
        assert!(matches!(e, Error::RateLimited { .. }));
        let e = rate_limit(Error::External("x: HTTP 429 Too Many Requests: ".into()));
        assert!(matches!(e, Error::RateLimited { .. }));
        let e = rate_limit(Error::Denied(
            "x: HTTP 403 Forbidden: You have exceeded a secondary rate limit".into(),
        ));
        assert!(matches!(e, Error::RateLimited { .. }));
        let e = rate_limit(Error::Denied("x: HTTP 403 Forbidden: no".into()));
        assert!(matches!(e, Error::Denied(_)));
    }
}
