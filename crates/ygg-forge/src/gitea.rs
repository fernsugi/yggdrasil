//! Gitea and Forgejo over their HTTP API (`/api/v1`).
//!
//! The token belongs to a service account that can write to the repository.
//! Yggdrasil works for many people through this one account, so the id of the
//! person goes into the author of each commit.

use crate::local::{check_head, check_path};
use crate::remote::{
    self, Api, Check, Entry, MERGE_LIMIT, MERGE_PATIENCE, MOST_COMMITS, Own, Trees, author_of,
    by_path, check_branch, check_names, escape, file_id, identity, is_commit_id, is_status, number,
    object_id, split_message,
};
use async_trait::async_trait;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap};
use std::sync::Mutex;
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

/// How many corrected merge bases to remember.
const MEMORY: usize = 2_000;

/// Extra time for each file of a commit. A busy server needs about 20 ms.
const TIME_PER_FILE: Duration = Duration::from_millis(100);

/// What Git says when two pushes change one branch at the same time.
const LOCKED: &str = "cannot lock ref";
/// What Gitea and Forgejo say when Git refused a push and told the reason only
/// to them. The other push can be done already, or a hook refuses without a
/// word.
const SILENT: [&str; 2] = ["\"message\":\"push is rejected\"", "\"message\":\"\""];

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
    /// The right merge base for a head commit, where the server was wrong.
    bases: Mutex<HashMap<String, String>>,
}

#[derive(Deserialize)]
struct Repo {
    #[serde(default)]
    empty: bool,
    private: Option<bool>,
    /// Only for people who are signed in.
    #[serde(default)]
    internal: bool,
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
    commit: NewCommit,
}

#[derive(Deserialize)]
struct NewCommit {
    sha: String,
    parents: Option<Vec<Sha>>,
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
    #[serde(default)]
    mode: String,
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
    /// The branch name. `git_ref` changes when the branch is deleted.
    /// Empty when there never was a branch: see [`Pull::own_branch`].
    label: String,
    #[serde(rename = "ref", default)]
    git_ref: String,
    sha: String,
    repo_id: i64,
    repo: Option<SideRepo>,
}

#[derive(Deserialize)]
struct SideRepo {
    full_name: String,
}

impl Pull {
    /// True when the pull request has a branch in our own repository.
    /// False for a fork, and for a pull request that was made by a push to
    /// `refs/for/<main branch>`: that one has no branch. Everyone who can
    /// read the repository can make one, and a commit without a branch name
    /// would go to the main branch.
    fn own_branch(&self) -> bool {
        self.head.repo_id == self.base.repo_id && !self.head.label.is_empty()
    }

    fn is_open(&self) -> bool {
        self.state == "open" && !self.merged
    }

    /// An error when the branch has no commit in common with the main
    /// branch, because someone replaced its history.
    fn check_history(&self) -> Result<()> {
        if self.is_open() && self.merge_base.is_empty() {
            return Err(Error::invalid(format!(
                "pull request {} has no commit in common with the main branch",
                self.number
            )));
        }
        Ok(())
    }

    fn info(self) -> PrInfo {
        let branch = if self.own_branch() {
            self.head.label
        } else {
            // A branch of a fork can have the same name as one of ours.
            let repo = self.head.repo.map(|r| r.full_name).unwrap_or_default();
            let name = if self.head.label.is_empty() {
                self.head.git_ref
            } else {
                self.head.label
            };
            format!("{repo}:{name}")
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
        Ok(Self {
            api,
            config,
            bases: Mutex::default(),
        })
    }

    /// Check that the repository exists and that the token can write to it.
    /// Call it at the start, to show a wrong setting early.
    pub async fn check_access(&self) -> Result<()> {
        if let Some(p) = self.repo().await?.permissions
            && !p.push
        {
            return Err(Error::Denied(format!(
                "the forge account has no write access to {}/{}",
                self.config.owner, self.config.repo
            )));
        }
        // These are the rights of the account. A token can have fewer. The
        // server looks at the token first and at the request after that, so
        // an empty request shows it and changes nothing.
        for (what, parts) in [
            ("write to the repository", &["branches"][..]),
            (
                "comment on a pull request",
                &["issues", "0", "comments"][..],
            ),
        ] {
            let what = format!("check that the token can {what}");
            let (url, nothing) = (self.url(parts, &[]), json!({}));
            let sent = self.write(&what, Method::POST, url, &nothing).await;
            // Another error, such as "the name of the branch is missing", says
            // that the token is good.
            if let Err(e @ (Error::Denied(_) | Error::External(_))) = sent {
                return Err(e);
            }
        }
        Ok(())
    }

    fn url(&self, parts: &[&str], query: &[(&str, &str)]) -> Url {
        let mut all = vec!["repos", &self.config.owner, &self.config.repo];
        all.extend_from_slice(parts);
        self.api.url(&all, query)
    }

    async fn get<T: DeserializeOwned>(&self, what: &str, url: Url) -> Result<T> {
        ygg_http::send_json(what, || self.api.request(Method::GET, url.clone())).await
    }

    async fn post<T: DeserializeOwned>(&self, what: &str, url: Url, body: &Value) -> Result<T> {
        ygg_http::send_json(what, || {
            self.api.request(Method::POST, url.clone()).json(body)
        })
        .await
    }

    /// Send something. The answer is not needed.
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

    /// True when Git has the main branch, whatever the server shows.
    async fn has_ref(&self) -> Result<bool> {
        let url = self.url(&["git", "refs", "heads", &self.config.branch], &[]);
        found(self.get::<Value>("read a reference", url).await).map(|r| r.is_some())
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
        if !pull.is_open() {
            return Err(Error::Conflict(format!("pull request {id} is not open")));
        }
        pull.check_history()?;
        Ok(pull)
    }

    async fn edit(&self, id: &str, body: Value) -> Result<()> {
        let n = number(id)?.to_string();
        let url = self.url(&["pulls", &n], &[]);
        self.write("change a pull request", Method::PATCH, url, &body)
            .await?;
        Ok(())
    }

    /// Delete a branch that [`GiteaForge::open_pr`] made and that did not
    /// become a pull request. When it holds a commit that is not ours,
    /// someone else uses it, and it stays.
    async fn undo_branch(&self, branch: &str, ours: &[&str]) {
        match self.tip(branch).await {
            Ok(Some(tip)) if ours.contains(&tip.as_str()) => self.drop_branch(branch).await,
            Ok(_) => {}
            Err(e) => tracing::warn!(branch, error = %e, "an unused branch was not deleted"),
        }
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
            let files = self.files(commit).await?.into_iter();
            known.extend(files.map(|(path, id)| (path, object_id(&id).to_string())));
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
        let sent = ygg_http::send_json::<Changed>("write files", || {
            let r = self.api.request(Method::POST, url.clone());
            r.timeout(time).json(&body)
        })
        .await
        .and_then(|c| match c.commit.parents {
            // The server adds the commit to what is there now.
            Some(p) if !p.iter().map(|p| p.sha.as_str()).eq(parent) => Err(Error::Conflict(
                format!("write files: someone else changed the branch {branch} at the same time"),
            )),
            _ => Ok(c.commit.sha),
        })
        // The server calls it "forbidden" when another push was faster.
        .map_err(|e| match e {
            Error::Denied(m) if m.contains(LOCKED) => Error::Conflict(m),
            e => e,
        });
        let sent = match sent {
            Err(Error::Denied(m))
                if SILENT.iter().any(|s| m.contains(s))
                    && (parent.is_none() || self.tip(branch).await?.as_deref() != parent) =>
            {
                Err(Error::Conflict(m))
            }
            sent => sent,
        };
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

    /// Make a pull request from a branch with the newest commit `head`.
    async fn open_from(&self, new: &NewPr, head: &str) -> Result<Pull> {
        let body = json!({
            "base": self.config.branch,
            "head": new.branch,
            "title": new.title,
            "body": new.body,
        });
        let url = self.url(&["pulls"], &[]);
        let sent = self.post::<Pull>("open a pull request", url, &body).await;
        let mut pull = match sent {
            Ok(pull) => pull,
            Err(e) => match self.pull_of(&new.branch).await {
                // The answer got lost.
                Ok(Some(p)) if p.is_open() && p.head.sha == head => p,
                _ => return Err(e),
            },
        };
        if pull.draft {
            // The title starts with a mark such as "WIP:", which would block
            // the merge. Quotes keep the words and remove the effect.
            self.edit(
                &pull.number.to_string(),
                json!({ "title": format!("\"{}\"", new.title) }),
            )
            .await
            .map_err(Error::external)?;
            pull = self.pull(&pull.number.to_string()).await?;
        }
        Ok(pull)
    }

    /// The pull request of a branch in our repository. An open one wins.
    async fn pull_of(&self, branch: &str) -> Result<Option<Pull>> {
        let mut url = self.url(&["pulls"], &[]);
        // The main branch must be one segment, also when it has a slash.
        let mut path = format!("{}/{}", url.path(), escape(&self.config.branch));
        for segment in branch.split('/') {
            path.push('/');
            path.push_str(&escape(segment));
        }
        url.set_path(&path);
        let ours = |p: &Pull| p.own_branch() && p.head.label == branch;
        let Some(pull) = found(self.get::<Pull>("find a pull request", url).await)? else {
            return Ok(None);
        };
        if ours(&pull) && pull.is_open() {
            return Ok(Some(pull));
        }
        // The server gives any of them when people used the name again.
        match self.open_pulls().await?.into_values().find(ours) {
            // In a list, the head commit can be a moment behind.
            Some(open) => self.pull(&open.number.to_string()).await.map(Some),
            None => Ok(Some(pull).filter(ours)),
        }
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

    /// The facts about a pull request. The server copies the head commit of a
    /// branch in the background. When the branch is gone after a merge, an
    /// old copy can stay for ever. The merge commit knows the right one.
    async fn info(&self, mut pull: Pull) -> Result<PrInfo> {
        pull.check_history()?;
        if pull.merged
            && let Some(merge) = pull.merge_commit_sha.as_deref()
            && merge != pull.head.sha
            && let Some(commit) = self.commit(merge).await?
            && let [main, head] = &commit.parents[..]
        {
            pull.head.sha = head.sha.clone();
            pull.merge_base = self
                .merge_base(pull.merge_base, &main.sha, &head.sha)
                .await?;
        }
        if pull.is_open()
            && let Some(base) = self.right_base(&pull.head.sha)
        {
            pull.merge_base = base;
        }
        Ok(pull.info())
    }

    /// The commit where a merged pull request began. `main` is the main
    /// branch right before the merge.
    ///
    /// The server looks for this commit in the background. When it looks
    /// during the merge, the main branch has the commits of the pull request
    /// already. So it finds one of them, and changed files would be missing.
    async fn merge_base(&self, shown: String, main: &str, head: &str) -> Result<String> {
        if !shown.is_empty() && self.is_part_of(&shown, main).await? {
            return Ok(shown);
        }
        let base = remote::base_of(self, main, head).await?;
        // Compared with the main branch, no file is missing in any case.
        Ok(base.map_or_else(|| main.to_string(), |b| b.commit))
    }

    /// For open pull requests, the server looks for the merge base in the
    /// background too. When a merge finds out that it was wrong, the next look
    /// starts at the right one.
    fn right_base(&self, head: &str) -> Option<String> {
        let bases = self.bases.lock().unwrap_or_else(|p| p.into_inner());
        bases.get(head).cloned()
    }

    fn note_base(&self, head: &str, base: String) {
        let mut bases = self.bases.lock().unwrap_or_else(|p| p.into_inner());
        if bases.len() >= MEMORY {
            bases.clear();
        }
        bases.insert(head.to_string(), base);
    }

    /// Commits in the history of `tip` that are not in the history of `base`.
    async fn commits_without(
        &self,
        tip: &str,
        base: &str,
        page: u64,
        limit: &str,
    ) -> Result<Vec<Commit>> {
        let page = page.to_string();
        let query = [
            ("sha", tip),
            ("not", base),
            ("page", page.as_str()),
            ("limit", limit),
            ("stat", "false"),
            ("verification", "false"),
            ("files", "false"),
        ];
        self.get("list commits", self.url(&["commits"], &query))
            .await
    }

    /// The merge commit. The server writes it a moment after the merge.
    async fn merged(&self, id: &str) -> Result<Merged> {
        let deadline = Instant::now() + MERGE_PATIENCE;
        loop {
            let info = self.pull(id).await?.info();
            if let Some(commit) = info.merged_commit {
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
            .map(|e| match e.kind == "tree" {
                true => (e.path, e.sha, true),
                false => (e.path, file_id(&e.mode, e.sha), false),
            })
            .map(|(path, id, folder)| Entry { path, id, folder })
            .collect())
    }

    async fn files(&self, commit: &str) -> Result<Vec<(String, String)>> {
        Ok(self
            .tree(commit, true)
            .await?
            .into_iter()
            .filter(|e| e.kind != "tree")
            .map(|e| (e.path, file_id(&e.mode, e.sha)))
            .collect())
    }

    async fn own_commits(&self, main: &str, head: &str) -> Result<Option<Vec<Own>>> {
        let mut own = Vec::new();
        for page in 1u64.. {
            let commits = self.commits_without(head, main, page, PAGE).await?;
            if commits.is_empty() {
                break;
            }
            own.extend(commits.into_iter().map(|c| {
                let parents = c.parents.into_iter().map(|p| p.sha);
                (c.sha, parents.collect())
            }));
            if own.len() > MOST_COMMITS {
                return Ok(None);
            }
        }
        Ok(Some(own))
    }

    async fn is_part_of(&self, commit: &str, tip: &str) -> Result<bool> {
        let more = self.commits_without(commit, tip, 1, "1").await?;
        Ok(more.is_empty())
    }
}

#[async_trait]
impl Forge for GiteaForge {
    async fn is_public(&self) -> Result<Option<bool>> {
        let repo = self.repo().await?;
        Ok(repo.private.map(|private| !private && !repo.internal))
    }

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
            // The server makes the commit, and only later notes that the
            // repository is not empty. When the request is cut off in between,
            // it stays like that.
            Err(Error::Conflict(_)) if self.head().await?.is_none() && self.has_ref().await? => {
                Err(Error::Conflict(format!(
                    "the first commit of {}/{} was cut off: the server shows the repository as empty, but it has a commit. Delete the repository, make it again and try again",
                    self.config.owner, self.config.repo
                )))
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
        // Only one process can make the branch. The others stop here. When
        // the answer to our own first try got lost, we stop too: an empty
        // branch does not show who made it, and two processes on one branch
        // would open two pull requests.
        match self.write("make a branch", Method::POST, url, &body).await {
            Ok(_) => {}
            Err(e) if is_status(&e, 409) => return Err(taken()),
            // Not a name that Git can use.
            Err(Error::Conflict(m)) => return Err(Error::Invalid(m)),
            Err(e) => return Err(e),
        }
        // The branch is new, so a conflict is not about a parallel change.
        let clear = |e| match e {
            Error::Conflict(m) => Error::Invalid(m),
            e => e,
        };
        let author = new.author.as_deref();
        let head = match self
            .commit_files(&new.branch, Some(&base), operations, &new.message, author)
            .await
        {
            Ok(head) => head,
            Err(e) => {
                self.undo_branch(&new.branch, &[&base]).await;
                return Err(clear(e));
            }
        };
        match self.open_from(&new, &head).await {
            Ok(pull) => Ok(pull.info()),
            Err(e) if remote::is_refusal(&e) => {
                self.undo_branch(&new.branch, &[&head]).await;
                Err(clear(e))
            }
            Err(e) => Err(remote::not_known(&new.branch, &e)),
        }
    }

    async fn find_pr(&self, branch: &str) -> Result<Option<PrInfo>> {
        if check_branch(branch).is_err() {
            return Ok(None);
        }
        match self.pull_of(branch).await? {
            Some(pull) => Ok(Some(self.info(pull).await?)),
            None => Ok(None),
        }
    }

    async fn get_pr(&self, id: &str) -> Result<PrInfo> {
        let pull = self.pull(id).await?;
        self.info(pull).await
    }

    async fn open_prs(&self) -> Result<Vec<PrInfo>> {
        Ok(self
            .open_pulls()
            .await?
            .into_values()
            .filter(Pull::own_branch)
            .map(Pull::info)
            .collect())
    }

    async fn pr_paths(&self, id: &str) -> Result<Vec<String>> {
        let pull = self.pull(id).await?;
        let info = self.info(pull).await?;
        let changed = remote::diff(self, &info.base_commit, &info.head_commit).await?;
        Ok(changed.into_keys().collect())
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
                "pull request {id} has no branch in this repository"
            )));
        }
        check_head(id, head, &pull.head.sha)?;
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

    async fn merge(&self, seen: &PrInfo, message: &str) -> Result<Merged> {
        let id = &seen.id;
        let pull = self.open_pull(id).await?;
        check_head(id, &seen.head_commit, &pull.head.sha)?;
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
        let limit = Instant::now() + MERGE_LIMIT;
        let mut deadline = limit;
        let mut wait = Duration::from_millis(100);
        let mut checked = String::new();
        loop {
            let main = self
                .head()
                .await?
                .ok_or_else(|| Error::internal("main branch vanished"))?;
            if main != checked {
                match remote::check_merge(self, seen, &main).await? {
                    Check::Fine => {}
                    Check::Conflict => return Ok(Merged::Conflict),
                    Check::OtherBase(base) => {
                        self.note_base(&pull.head.sha, base);
                        return Err(remote::other_base(id));
                    }
                }
                checked = main;
                deadline = limit.min(Instant::now() + MERGE_PATIENCE);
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
            // Forgejo says no more than this when another push was faster. A
            // hook that refuses the push without a word looks the same.
            let silent = is_status(&e, 409) && text.contains("PushRejected without");
            let busy = match () {
                // The main branch moved during the merge.
                () if is_status(&e, 409) && text.contains("out of date") => true,
                // Another push to the main branch was a little faster, or is
                // still at work.
                () if is_status(&e, 409) && text.contains(LOCKED) => true,
                () if silent => true,
                // A rule or a hook of the repository.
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
                if silent {
                    return Err(Error::Denied(text));
                }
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
