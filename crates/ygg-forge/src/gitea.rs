//! Gitea and Forgejo over their HTTP API (`/api/v1`).
//!
//! The token belongs to a service account that can write to the repository.
//! Yggdrasil works for many people through this one account, so the id of the
//! person goes into the author of each commit.

use crate::local::check_path;
use crate::remote::{
    self, Api, Entry, MERGE_PATIENCE, Trees, author_of, by_path, check_branch, check_names,
    identity, is_commit_id, is_status, number, split_message,
};
use async_trait::async_trait;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap};
use std::time::{Duration, Instant};
use ygg_core::ports::{Forge, Merged, NewPr, PrInfo, PrState};
use ygg_core::repo::FileChange;
use ygg_core::{Error, Result};
use ygg_http::reqwest::{Method, Url};

/// How many entries to ask for in one page. The server can give fewer.
const PAGE: &str = "50";
/// Entries in one page of a tree.
const TREE_PAGE: &str = "1000";
/// Above this number of files, one full list is cheaper than single lookups.
const MANY_FILES: usize = 24;

/// Extra time for each file of a commit. A busy server needs about 20 ms.
const TIME_PER_FILE: Duration = Duration::from_millis(100);

/// Where the tree repository is, on a Gitea or Forgejo server.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GiteaConfig {
    /// Address of the server, without `/api/v1`.
    pub url: String,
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

fn default_branch() -> String {
    "main".into()
}

/// A repository on a Gitea or Forgejo server.
pub struct GiteaForge {
    api: Api,
    config: GiteaConfig,
}

#[derive(Deserialize)]
struct Repo {
    #[serde(default)]
    empty: bool,
    permissions: Option<Permissions>,
}

#[derive(Deserialize)]
struct Permissions {
    push: bool,
}

#[derive(Deserialize)]
struct Branch {
    commit: BranchCommit,
}

#[derive(Deserialize)]
struct BranchCommit {
    id: String,
}

#[derive(Deserialize)]
struct Commit {
    sha: String,
    commit: CommitText,
    #[serde(default)]
    parents: Vec<Sha>,
}

#[derive(Deserialize)]
struct CommitText {
    message: String,
    author: Option<Person>,
}

#[derive(Deserialize)]
struct Person {
    name: String,
    email: String,
}

#[derive(Deserialize)]
struct Sha {
    sha: String,
}

#[derive(Deserialize)]
struct Changed {
    commit: Sha,
}

#[derive(Deserialize)]
struct Content {
    #[serde(rename = "type")]
    kind: String,
    sha: String,
    #[serde(default)]
    size: u64,
    content: Option<String>,
}

#[derive(Deserialize)]
struct TreePage {
    // The server sends `null` for a page without entries.
    tree: Option<Vec<TreeEntry>>,
    #[serde(default)]
    truncated: bool,
    #[serde(default)]
    total_count: usize,
}

#[derive(Deserialize)]
struct TreeEntry {
    path: String,
    #[serde(rename = "type")]
    kind: String,
    sha: String,
}

#[derive(Deserialize)]
struct Pull {
    number: u64,
    title: String,
    state: String,
    #[serde(default)]
    draft: bool,
    #[serde(default)]
    merged: bool,
    merge_commit_sha: Option<String>,
    merge_base: String,
    html_url: Option<String>,
    base: Side,
    head: Side,
}

#[derive(Deserialize)]
struct Side {
    // The branch name. `ref` changes when the branch is deleted.
    label: String,
    sha: String,
    repo_id: i64,
    repo: Option<SideRepo>,
}

#[derive(Deserialize)]
struct SideRepo {
    full_name: String,
}

impl Pull {
    /// True when the branch is in our own repository, not in a fork.
    fn own_branch(&self) -> bool {
        self.head.repo_id == self.base.repo_id
    }

    fn is_open(&self) -> bool {
        self.state == "open" && !self.merged
    }

    fn info(self) -> PrInfo {
        let branch = if self.own_branch() {
            self.head.label
        } else {
            // A branch of a fork can have the same name as one of ours.
            let repo = self.head.repo.map(|r| r.full_name).unwrap_or_default();
            format!("{repo}:{}", self.head.label)
        };
        PrInfo {
            id: self.number.to_string(),
            branch,
            title: self.title,
            state: match (self.merged, self.state.as_str()) {
                (true, _) => PrState::Merged,
                (false, "open") => PrState::Open,
                _ => PrState::Closed,
            },
            base_commit: self.merge_base,
            head_commit: self.head.sha,
            merged_commit: self
                .merge_commit_sha
                .filter(|sha| self.merged && !sha.is_empty()),
            url: self.html_url.filter(|u| !u.is_empty()),
        }
    }
}

impl GiteaForge {
    /// Read the token from the environment and make the client. `env` looks
    /// up an environment variable. This makes no request: see
    /// [`GiteaForge::check_access`].
    pub fn connect(config: GiteaConfig, env: impl Fn(&str) -> Option<String>) -> Result<Self> {
        check_names(&config.owner, &config.repo, &config.branch)?;
        let root = format!("{}/api/v1", config.url.trim_end_matches('/'));
        let api = Api::new(
            &root,
            "token",
            &config.token_env,
            env,
            vec![("accept", "application/json")],
        )?;
        Ok(Self { api, config })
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

    async fn get<T: DeserializeOwned>(&self, what: &str, url: Url) -> Result<T> {
        ygg_http::send_json(what, || self.api.request(Method::GET, url.clone())).await
    }

    async fn write(&self, what: &str, method: Method, url: Url, body: &Value) -> Result<Vec<u8>> {
        ygg_http::send(what, || {
            self.api.request(method.clone(), url.clone()).json(body)
        })
        .await
    }

    async fn repo(&self) -> Result<Repo> {
        self.get("read the repository", self.url(&[], &[])).await
    }

    async fn tip(&self, branch: &str) -> Result<Option<String>> {
        let url = self.url(&["branches", branch], &[]);
        found(self.get::<Branch>("read a branch", url).await).map(|b| b.map(|b| b.commit.id))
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

    async fn commit(&self, sha: &str) -> Result<Option<Commit>> {
        let quick = [
            ("stat", "false"),
            ("verification", "false"),
            ("files", "false"),
        ];
        let url = self.url(&["git", "commits", sha], &quick);
        found(self.get("read a commit", url).await)
    }

    async fn must_exist(&self, commit: &str) -> Result<()> {
        match self.commit(commit).await? {
            Some(_) => Ok(()),
            None => Err(Error::not_found(format!("revision {commit}"))),
        }
    }

    /// What is at a path. `None` when nothing is there, or a folder.
    async fn content(&self, commit: &str, path: &str) -> Result<Option<Content>> {
        let url = self.url(&["contents", path], &[("ref", commit)]);
        match found(self.get::<Value>("read a file", url).await)? {
            // A folder is a list.
            Some(Value::Array(_)) => Ok(None),
            Some(v) => Ok(Some(serde_json::from_value(v).map_err(|e| {
                Error::external(format!("read a file: the answer is not as expected: {e}"))
            })?)),
            None => {
                self.must_exist(commit).await?;
                Ok(None)
            }
        }
    }

    async fn tree(&self, id: &str, recursive: bool) -> Result<Vec<TreeEntry>> {
        let recursive = if recursive { "true" } else { "false" };
        let mut all = Vec::new();
        for page in 1u64.. {
            let page = page.to_string();
            let query = [
                ("recursive", recursive),
                ("page", page.as_str()),
                ("per_page", TREE_PAGE),
            ];
            let url = self.url(&["git", "trees", id], &query);
            let mut got: TreePage = match self.get("list files", url).await {
                // The server says "bad request" for an unknown commit.
                Err(Error::Invalid(m)) => {
                    self.must_exist(id).await?;
                    return Err(Error::external(m));
                }
                other => other?,
            };
            let entries = got.tree.take().unwrap_or_default();
            let none = entries.is_empty();
            all.extend(entries);
            if !got.truncated || none {
                if all.len() != got.total_count {
                    return Err(Error::external(format!(
                        "list files: the forge gave {} of {} entries",
                        all.len(),
                        got.total_count
                    )));
                }
                break;
            }
        }
        Ok(all)
    }

    async fn pull(&self, id: &str) -> Result<Pull> {
        let n = number(id)?.to_string();
        let url = self.url(&["pulls", &n], &[]);
        let pull: Pull = found(self.get("read a pull request", url).await)?
            .ok_or_else(|| Error::not_found(format!("pull request {id}")))?;
        if pull.base.label != self.config.branch {
            return Err(Error::invalid(format!(
                "pull request {id} does not go to the branch {}",
                self.config.branch
            )));
        }
        Ok(pull)
    }

    async fn open_pull(&self, id: &str) -> Result<Pull> {
        let pull = self.pull(id).await?;
        if pull.is_open() {
            Ok(pull)
        } else {
            Err(Error::Conflict(format!("pull request {id} is not open")))
        }
    }

    async fn edit(&self, id: &str, body: Value) -> Result<()> {
        let n = number(id)?.to_string();
        let url = self.url(&["pulls", &n], &[]);
        self.write("change a pull request", Method::PATCH, url, &body)
            .await?;
        Ok(())
    }

    /// Delete the branch of a finished pull request. A failure only leaves
    /// an old branch behind, so it is logged and not returned.
    async fn drop_branch(&self, branch: &str) {
        if branch == self.config.branch {
            return;
        }
        let url = self.url(&["branches", branch], &[]);
        let r = ygg_http::send("delete a branch", || {
            self.api.request(Method::DELETE, url.clone())
        })
        .await;
        match r {
            Ok(_) | Err(Error::NotFound(_)) => {}
            Err(e) => tracing::warn!(branch, error = %e, "an old branch was not deleted"),
        }
    }

    /// The file operations that turn `commit` into the wanted files.
    async fn operations(
        &self,
        commit: &str,
        changes: BTreeMap<String, Option<Vec<u8>>>,
    ) -> Result<Vec<Value>> {
        // The API needs to know if a file is new, and the blob it replaces.
        let mut known: HashMap<String, String> = HashMap::new();
        if changes.len() > MANY_FILES {
            known.extend(self.files(commit).await?);
        } else {
            for path in changes.keys() {
                if let Some(c) = self.content(commit, path).await? {
                    known.insert(path.clone(), c.sha);
                }
            }
        }
        let mut out = Vec::new();
        for (path, content) in changes {
            let old = known.get(&path);
            out.push(match (content, old) {
                (Some(bytes), None) => {
                    json!({ "operation": "create", "path": path, "content": BASE64.encode(bytes) })
                }
                (Some(bytes), Some(sha)) => {
                    json!({ "operation": "update", "path": path, "sha": sha, "content": BASE64.encode(bytes) })
                }
                (None, Some(sha)) => json!({ "operation": "delete", "path": path, "sha": sha }),
                // Already gone.
                (None, None) => continue,
            });
        }
        Ok(out)
    }

    /// Add one commit to a branch. `parent` is the newest commit of the
    /// branch now, or `None` for the first commit of the repository.
    async fn commit_files(
        &self,
        branch: &str,
        parent: Option<&str>,
        operations: Vec<Value>,
        message: &str,
        author: Option<&str>,
    ) -> Result<String> {
        let files = operations.len().try_into().unwrap_or(u32::MAX);
        let person = |who| {
            let (name, email) = identity(who);
            json!({ "name": name, "email": email })
        };
        let body = json!({
            "branch": branch,
            "message": message,
            "author": person(author),
            "committer": person(None),
            "files": operations,
        });
        let url = self.url(&["contents"], &[]);
        // The server starts a few Git programs for each file.
        let time = remote::TIMEOUT + TIME_PER_FILE * files;
        let sent = ygg_http::send("write files", || {
            let r = self.api.request(Method::POST, url.clone());
            r.timeout(time).json(&body)
        })
        .await
        .and_then(|b| Ok(serde_json::from_slice::<Changed>(&b)?.commit.sha));
        match sent {
            Err(e) if e.is_retryable() => match self.landed(branch, parent, message).await {
                Ok(Some(sha)) => Ok(sha),
                _ => Err(e),
            },
            other => other,
        }
    }

    /// After an error: did the commit arrive, and only the answer got lost?
    /// A second try then fails, because the files are already there.
    async fn landed(
        &self,
        branch: &str,
        parent: Option<&str>,
        message: &str,
    ) -> Result<Option<String>> {
        let Some(tip) = self.tip(branch).await? else {
            return Ok(None);
        };
        let Some(c) = self.commit(&tip).await? else {
            return Ok(None);
        };
        let ours = c.parents.iter().map(|p| p.sha.as_str()).eq(parent)
            && c.commit.message.trim() == message.trim();
        Ok(ours.then_some(c.sha))
    }

    /// The identity that a pull request was made for: the author of its
    /// oldest commit that Yggdrasil made.
    async fn author(&self, number: u64) -> Result<Option<String>> {
        let n = number.to_string();
        let mut author = None;
        for page in 1u64.. {
            let page = page.to_string();
            let query = [
                ("page", page.as_str()),
                ("limit", PAGE),
                ("verification", "false"),
                ("files", "false"),
            ];
            let url = self.url(&["pulls", &n, "commits"], &query);
            let commits: Vec<Commit> = self.get("list commits", url).await?;
            if commits.is_empty() {
                break;
            }
            // The newest commit comes first.
            for c in commits {
                if let Some(p) = c.commit.author
                    && let Some(id) = author_of(&p.name, &p.email)
                {
                    author = Some(id);
                }
            }
        }
        Ok(author)
    }

    async fn commit_and_open(
        &self,
        new: &NewPr,
        base: &str,
        operations: Vec<Value>,
    ) -> Result<Pull> {
        let head = self
            .commit_files(
                &new.branch,
                Some(base),
                operations,
                &new.message,
                new.author.as_deref(),
            )
            .await
            .map_err(|e| match e {
                // The branch is new, so this is not about a parallel change.
                Error::Conflict(m) => Error::Invalid(m),
                e => e,
            })?;
        let body = json!({
            "base": self.config.branch,
            "head": new.branch,
            "title": new.title,
            "body": new.body,
        });
        let url = self.url(&["pulls"], &[]);
        let sent = self
            .write("open a pull request", Method::POST, url, &body)
            .await
            .and_then(|b| Ok(serde_json::from_slice::<Pull>(&b)?));
        let mut pull = match sent {
            Ok(pull) => pull,
            Err(e @ Error::Conflict(_)) => match self.pull_of(&new.branch).await? {
                // The answer to an earlier try got lost.
                Some(p) if p.is_open() && p.head.sha == head => p,
                _ => return Err(e),
            },
            Err(e) => return Err(e),
        };
        if pull.draft {
            // The title starts with a mark such as "WIP:", which would block
            // the merge. Quotes keep the words and remove the effect.
            self.edit(
                &pull.number.to_string(),
                json!({ "title": format!("\"{}\"", new.title) }),
            )
            .await?;
            pull = self.pull(&pull.number.to_string()).await?;
        }
        Ok(pull)
    }

    /// The pull request of a branch in our repository. An open one wins.
    async fn pull_of(&self, branch: &str) -> Result<Option<Pull>> {
        let mut url = self.url(&["pulls"], &[]);
        if let Ok(mut path) = url.path_segments_mut() {
            // The main branch must be one segment, also when it has a slash.
            path.push(&self.config.branch).extend(branch.split('/'));
        }
        let Some(pull) = found(self.get::<Pull>("find a pull request", url).await)? else {
            return Ok(None);
        };
        if pull.is_open() {
            return Ok(Some(pull));
        }
        // The server gives any of them when people used the name again.
        let open = self.open_pulls().await?;
        Ok(Some(
            open.into_values()
                .find(|p| p.own_branch() && p.head.label == branch)
                .unwrap_or(pull),
        ))
    }

    async fn open_pulls(&self) -> Result<BTreeMap<u64, Pull>> {
        let mut all = BTreeMap::new();
        for page in 1u64.. {
            let page = page.to_string();
            let query = [
                ("state", "open"),
                ("sort", "oldest"),
                ("base_branch", self.config.branch.as_str()),
                ("page", page.as_str()),
                ("limit", PAGE),
            ];
            let url = self.url(&["pulls"], &query);
            let pulls: Vec<Pull> = self.get("list pull requests", url).await?;
            // The server can have a smaller page limit than we ask for: only
            // an empty page is the end.
            if pulls.is_empty() {
                break;
            }
            all.extend(
                pulls
                    .into_iter()
                    .filter(|p| p.base.label == self.config.branch)
                    .map(|p| (p.number, p)),
            );
        }
        Ok(all)
    }

    /// The merge commit. The server writes it a moment after the merge.
    async fn merged(&self, id: &str) -> Result<Merged> {
        let deadline = Instant::now() + MERGE_PATIENCE;
        loop {
            if let Some(commit) = self.pull(id).await?.info().merged_commit {
                return Ok(Merged::Done(commit));
            }
            if Instant::now() >= deadline {
                return Err(Error::external(format!(
                    "pull request {id} was merged, but the forge does not show the merge commit"
                )));
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

/// "Not found" as `None`.
fn found<T>(r: Result<T>) -> Result<Option<T>> {
    match r {
        Ok(v) => Ok(Some(v)),
        Err(Error::NotFound(_)) => Ok(None),
        Err(e) => Err(e),
    }
}

#[async_trait]
impl Trees for GiteaForge {
    async fn folder(&self, id: &str) -> Result<Vec<Entry>> {
        Ok(self
            .tree(id, false)
            .await?
            .into_iter()
            .map(|e| Entry {
                folder: e.kind == "tree",
                path: e.path,
                id: e.sha,
            })
            .collect())
    }

    async fn files(&self, commit: &str) -> Result<Vec<(String, String)>> {
        Ok(self
            .tree(commit, true)
            .await?
            .into_iter()
            .filter(|e| e.kind != "tree")
            .map(|e| (e.path, e.sha))
            .collect())
    }
}

#[async_trait]
impl Forge for GiteaForge {
    async fn head(&self) -> Result<Option<String>> {
        if let Some(id) = self.tip(&self.config.branch).await? {
            return Ok(Some(id));
        }
        // Nothing there: an empty repository, or a wrong setting?
        if self.repo().await?.empty {
            return Ok(None);
        }
        // Between the two answers, someone can have made the first commit.
        match self.tip(&self.config.branch).await? {
            Some(id) => Ok(Some(id)),
            None => Err(Error::invalid(format!(
                "the repository {}/{} is not empty and has no branch {}",
                self.config.owner, self.config.repo, self.config.branch
            ))),
        }
    }

    async fn init(&self, files: Vec<FileChange>, message: &str) -> Result<String> {
        let exists = || Error::Conflict("the repository already has a main branch".into());
        if self.head().await?.is_some() {
            return Err(exists());
        }
        let operations: Vec<Value> = by_path(files)?
            .into_iter()
            .filter_map(|(path, content)| {
                let content = BASE64.encode(content?);
                Some(json!({ "operation": "create", "path": path, "content": content }))
            })
            .collect();
        if operations.is_empty() {
            return Err(Error::invalid("the first commit needs a file"));
        }
        let made = self
            .commit_files(&self.config.branch, None, operations, message, None)
            .await;
        match made {
            Err(e) if e.is_retryable() && self.tip(&self.config.branch).await?.is_some() => {
                tracing::debug!(error = %e, "someone else made the first commit");
                Err(exists())
            }
            other => other,
        }
    }

    async fn read(&self, rev: &str, path: &str) -> Result<Option<Vec<u8>>> {
        let commit = self.resolve(rev).await?;
        if check_path(path).is_err() {
            return Ok(None);
        }
        let Some(c) = self.content(&commit, path).await? else {
            return Ok(None);
        };
        if c.kind != "file" {
            return Ok(None);
        }
        if let Some(text) = &c.content {
            let bytes = BASE64
                .decode(text)
                .map_err(|e| Error::external(format!("read a file: {e}")))?;
            if bytes.len() as u64 == c.size {
                return Ok(Some(bytes));
            }
        }
        // The server leaves out the content of a big file (10 MB by default).
        let url = self.url(&["raw", path], &[("ref", &commit)]);
        ygg_http::send("read a big file", || {
            self.api.request(Method::GET, url.clone())
        })
        .await
        .map(Some)
    }

    async fn list(&self, rev: &str) -> Result<Vec<(String, String)>> {
        let commit = self.resolve(rev).await?;
        self.files(&commit).await
    }

    async fn open_pr(&self, new: NewPr) -> Result<PrInfo> {
        check_branch(&new.branch)?;
        let changes = by_path(new.changes.clone())?;
        let taken = || Error::Conflict(format!("branch {} already exists", new.branch));
        if new.branch == self.config.branch || self.pull_of(&new.branch).await?.is_some() {
            return Err(taken());
        }
        let base = self.resolve(&new.base).await?;
        self.must_exist(&base).await?;
        let operations = self.operations(&base, changes).await?;
        if operations.is_empty() {
            return Err(Error::invalid("the change has no effect"));
        }
        let body = json!({ "new_branch_name": new.branch, "old_ref_name": base });
        let url = self.url(&["branches"], &[]);
        self.write("make a branch", Method::POST, url, &body)
            .await
            .map_err(|e| match e {
                Error::Conflict(_) => taken(),
                e => e,
            })?;
        match self.commit_and_open(&new, &base, operations).await {
            Ok(pull) => Ok(pull.info()),
            Err(e) => {
                self.drop_branch(&new.branch).await;
                Err(e)
            }
        }
    }

    async fn find_pr(&self, branch: &str) -> Result<Option<PrInfo>> {
        if check_branch(branch).is_err() {
            return Ok(None);
        }
        Ok(self.pull_of(branch).await?.map(Pull::info))
    }

    async fn get_pr(&self, id: &str) -> Result<PrInfo> {
        Ok(self.pull(id).await?.info())
    }

    async fn open_prs(&self) -> Result<Vec<PrInfo>> {
        Ok(self
            .open_pulls()
            .await?
            .into_values()
            .map(Pull::info)
            .collect())
    }

    async fn pr_paths(&self, id: &str) -> Result<Vec<String>> {
        let info = self.get_pr(id).await?;
        let changed = remote::diff(self, &info.base_commit, &info.head_commit).await?;
        Ok(changed.into_keys().collect())
    }

    async fn commit_to_pr(
        &self,
        id: &str,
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
        let operations = self.operations(&pull.head.sha, changes).await?;
        if operations.is_empty() {
            // Only files to delete, and they are gone already.
            return Ok(pull.head.sha);
        }
        let author = self.author(pull.number).await?;
        self.commit_files(
            &pull.head.label,
            Some(&pull.head.sha),
            operations,
            message,
            author.as_deref(),
        )
        .await
    }

    async fn set_body(&self, id: &str, body: &str) -> Result<()> {
        self.pull(id).await?;
        self.edit(id, json!({ "body": body })).await
    }

    async fn comment(&self, id: &str, text: &str) -> Result<()> {
        let n = self.pull(id).await?.number.to_string();
        let url = self.url(&["issues", &n, "comments"], &[]);
        self.write("add a comment", Method::POST, url, &json!({ "body": text }))
            .await?;
        Ok(())
    }

    async fn merge(&self, id: &str, message: &str) -> Result<Merged> {
        let pull = self.open_pull(id).await?;
        let (title, text) = split_message(message);
        let body = json!({
            "Do": "merge",
            "MergeTitleField": title,
            "MergeMessageField": text,
            // Merge exactly what we looked at.
            "head_commit_id": pull.head.sha,
            "delete_branch_after_merge": pull.own_branch(),
        });
        let url = self.url(&["pulls", &pull.number.to_string(), "merge"], &[]);
        let deadline = Instant::now() + MERGE_PATIENCE;
        let mut wait = Duration::from_millis(100);
        let mut checked = String::new();
        loop {
            let main = self
                .head()
                .await?
                .ok_or_else(|| Error::internal("main branch vanished"))?;
            if main != checked {
                if remote::overlaps(self, &pull.merge_base, &pull.head.sha, &main).await? {
                    return Ok(Merged::Conflict);
                }
                checked = main;
            }
            let Err(e) = self
                .write("merge a pull request", Method::POST, url.clone(), &body)
                .await
            else {
                return self.merged(id).await;
            };
            let now = self.pull(id).await?;
            if now.merged {
                // The answer to an earlier try got lost.
                return self.merged(id).await;
            }
            if !now.is_open() || now.head.sha != pull.head.sha {
                return Err(Error::Conflict(format!(
                    "pull request {id} changed during the merge"
                )));
            }
            let text = e.to_string();
            let busy = match () {
                // The main branch moved during the merge.
                () if is_status(&e, 409) && text.contains("out of date") => true,
                () if is_status(&e, 409) && text.contains("PushRejected") => {
                    return Err(Error::Denied(text));
                }
                () if is_status(&e, 409) => return Ok(Merged::Conflict),
                // The server still checks for conflicts, or found one. It
                // gives the same answer for both.
                () if is_status(&e, 405) && text.contains("try again later") => true,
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
            wait = (wait * 2).min(Duration::from_secs(2));
        }
    }

    async fn close(&self, id: &str) -> Result<()> {
        let pull = self.pull(id).await?;
        if pull.is_open() {
            self.edit(id, json!({ "state": "closed" })).await?;
            if pull.own_branch() {
                self.drop_branch(&pull.head.label).await;
            }
        }
        Ok(())
    }
}
