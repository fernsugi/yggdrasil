//! A mock of the GitHub REST API (version 2022-11-28).
//!
//! It holds a real bare Git repository and runs the `git` program, so
//! objects, merge bases and merge conflicts are real. Status codes, messages
//! and limits follow the public documentation of the API and what is known
//! of its behavior. It cannot prove that GitHub behaves the same.

use axum::body::{Body, to_bytes};
use axum::extract::Request;
use axum::http::{HeaderMap, Method};
use axum::response::Response;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::io::Write as _;
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex, MutexGuard};
use ygg_http::reqwest::Url;

/// The repository that the mock serves.
pub const REPO: &str = "acme/tree";
/// What a test does right before a request: see [`Hub::before`].
type Hook = Box<dyn FnOnce(&mut Repo) + Send>;

/// The mock server.
pub struct Hub {
    pub url: String,
    pub token: String,
    state: Mutex<State>,
    _dir: tempfile::TempDir,
}

struct State {
    repo: Repo,
    /// Requests to disturb: method, end of the path, what to do.
    faults: Vec<(Method, String, Fault)>,
    log: Vec<String>,
}

enum Fault {
    /// Do the work, but answer 502.
    Lose,
    /// Do not do the work. Answer this.
    Answer(u16, &'static str),
    /// Run this first.
    Before(Hook),
}

/// The repository, for what a person would do in the web pages.
pub struct Repo {
    dir: std::path::PathBuf,
    pub default_branch: String,
    pub push: bool,
    pub private: bool,
    pub pulls: Vec<PullRequest>,
    /// Entries in one answer of the tree API. The real limit is 100 000.
    pub tree_limit: usize,
    /// So many answers still say "GitHub checks if this can merge".
    pub checking: usize,
    /// So many answers still show the old head commit of a pull request.
    pub stale_heads: usize,
    /// Every open pull request has a conflict.
    pub unmergeable: bool,
    /// The list of pull requests is not there.
    pub hide_pulls: bool,
}

/// A pull request in the mock.
pub struct PullRequest {
    pub title: String,
    pub body: String,
    pub comments: Vec<String>,
    /// The repository of the branch. A fork has another name.
    pub head_repo: String,
    pub head_ref: String,
    pub open: bool,
    head: String,
    old_head: String,
    base: String,
    base_sha: String,
    merged: Option<String>,
}

type Answer = Result<(u16, Value), (u16, String)>;

fn fail<T>(status: u16, message: impl Into<String>) -> Result<T, (u16, String)> {
    Err((status, message.into()))
}

impl Repo {
    /// Run `git`. `Err` holds the exit code and both outputs.
    fn try_git(&self, args: &[&str], input: &[u8]) -> Result<Vec<u8>, String> {
        let mut child = Command::new("git")
            .arg("--git-dir")
            .arg(&self.dir)
            .arg("--literal-pathspecs")
            .args(args)
            .env("GIT_INDEX_FILE", self.dir.join("mock-index"))
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut stdin = child.stdin.take().unwrap();
        let input = input.to_vec();
        // A program that does not read its input closes it early.
        let writer = std::thread::spawn(move || drop(stdin.write_all(&input)));
        let out = child.wait_with_output().unwrap();
        writer.join().unwrap();
        if out.status.success() {
            Ok(out.stdout)
        } else {
            Err(format!(
                "{} {}",
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr)
            ))
        }
    }

    fn git(&self, args: &[&str], input: &[u8]) -> String {
        let out = self
            .try_git(args, input)
            .unwrap_or_else(|e| panic!("git {args:?}: {e}"));
        String::from_utf8(out).unwrap().trim_end().to_string()
    }

    fn is(&self, id: &str, kind: &str) -> bool {
        id.len() == 40
            && self
                .try_git(&["cat-file", "-t", id], b"")
                .is_ok_and(|t| t.trim_ascii_end() == kind.as_bytes())
    }

    /// The newest commit of a branch.
    pub fn tip(&self, branch: &str) -> Option<String> {
        let name = format!("refs/heads/{branch}");
        let id = self
            .try_git(&["rev-parse", "--verify", "-q", &name], b"")
            .ok()?;
        Some(String::from_utf8(id).unwrap().trim().to_string())
    }

    pub fn branches(&self) -> Vec<String> {
        let list = self.git(
            &["for-each-ref", "--format=%(refname:strip=2)", "refs/heads"],
            b"",
        );
        list.lines().map(str::to_string).collect()
    }

    fn set_tip(&mut self, branch: &str, id: Option<&str>) {
        let name = format!("refs/heads/{branch}");
        match id {
            Some(id) => self.git(&["update-ref", &name, id], b""),
            None => self.git(&["update-ref", "-d", &name], b""),
        };
        for p in &mut self.pulls {
            if p.open && p.head_repo == REPO && p.head_ref == branch {
                match id {
                    Some(id) => {
                        p.old_head = std::mem::replace(&mut p.head, id.to_string());
                    }
                    // GitHub closes a pull request whose branch is gone.
                    None => p.open = false,
                }
            }
        }
    }

    /// `git ls-tree`: mode, kind, id, path.
    fn ls(&self, id: &str, extra: &[&str], path: Option<&str>) -> Vec<[String; 4]> {
        let mut args = vec!["ls-tree", "-z"];
        args.extend_from_slice(extra);
        args.push(id);
        args.extend(path);
        let Ok(out) = self.try_git(&args, b"") else {
            return vec![];
        };
        String::from_utf8(out)
            .unwrap()
            .split_terminator('\0')
            .map(|line| {
                let (info, path) = line.split_once('\t').unwrap();
                let mut info = info.split(' ').map(str::to_string);
                let mut next = || info.next().unwrap();
                [next(), next(), next(), path.to_string()]
            })
            .collect()
    }

    fn write_tree(
        &self,
        base: Option<&str>,
        entries: &[(String, Option<String>)],
    ) -> Result<String, String> {
        match base {
            Some(base) => self.git(&["read-tree", base], b""),
            None => self.git(&["read-tree", "--empty"], b""),
        };
        let mut input = String::new();
        for (path, id) in entries {
            match id {
                Some(id) => input += &format!("100644 {id}\t{path}\0"),
                None => input += &format!("0 {}\t{path}\0", "0".repeat(40)),
            }
        }
        self.try_git(&["update-index", "-z", "--index-info"], input.as_bytes())?;
        Ok(self.git(&["write-tree"], b""))
    }

    fn write_commit(&self, tree: &str, parents: &[&str], message: &str, who: [&str; 4]) -> String {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        self.write_commit_at(now, tree, parents, message, who)
    }

    fn write_commit_at(
        &self,
        now: u64,
        tree: &str,
        parents: &[&str],
        message: &str,
        who: [&str; 4],
    ) -> String {
        let mut raw = format!("tree {tree}\n");
        for p in parents {
            raw += &format!("parent {p}\n");
        }
        let [an, ae, cn, ce] = who;
        raw += &format!(
            "author {an} <{ae}> {now} +0000\ncommitter {cn} <{ce}> {now} +0000\n\n{message}"
        );
        self.git(
            &["hash-object", "-t", "commit", "-w", "--stdin"],
            raw.as_bytes(),
        )
    }

    /// A person commits one file to a branch.
    pub fn person_commits(&mut self, branch: &str, path: &str, text: &str) -> String {
        let parent = self.tip(branch).unwrap();
        let id = self.commit_on(&parent, path, text);
        self.set_tip(branch, Some(&id));
        id
    }

    fn commit_on(&self, parent: &str, path: &str, text: &str) -> String {
        let blob = self.git(&["hash-object", "-w", "--stdin"], text.as_bytes());
        let tree = self
            .write_tree(Some(parent), &[(path.into(), Some(blob))])
            .unwrap();
        let person = ["A Person", "person@example.com"];
        self.write_commit(
            &tree,
            &[parent],
            "by hand",
            [person[0], person[1], person[0], person[1]],
        )
    }

    /// A person makes a commit with the files of its first parent and one
    /// change. No branch has it yet. From several places where two branches
    /// parted, Git shows the one with the latest `time`.
    pub fn person_makes(&self, time: u64, parents: &[&str], path: &str, text: &str) -> String {
        let blob = self.git(&["hash-object", "-w", "--stdin"], text.as_bytes());
        let change = [(path.to_string(), Some(blob))];
        let tree = self.write_tree(Some(parents[0]), &change).unwrap();
        let who = [
            "A Person",
            "person@example.com",
            "A Person",
            "person@example.com",
        ];
        self.write_commit_at(1_700_000_000 + time, &tree, parents, "by hand", who)
    }

    /// A person makes a branch and opens a pull request.
    pub fn person_opens(&mut self, branch: &str, head: &str) -> usize {
        self.set_tip(branch, Some(head));
        self.add_pull(REPO, branch, head.into(), "main", "by hand", "")
    }

    /// A person replaces a file by a link. The id stays the same.
    pub fn person_links(&mut self, branch: &str, path: &str) {
        let parent = self.tip(branch).unwrap();
        let blob = self.ls(&parent, &[], Some(path))[0][2].clone();
        self.git(&["read-tree", &parent], b"");
        let input = format!("120000 {blob}\t{path}\0");
        self.git(&["update-index", "-z", "--index-info"], input.as_bytes());
        let tree = self.git(&["write-tree"], b"");
        let who = [
            "A Person",
            "person@example.com",
            "A Person",
            "person@example.com",
        ];
        let id = self.write_commit(&tree, &[&parent], "link", who);
        self.set_tip(branch, Some(&id));
    }

    /// A person moves a file on a branch, without a change of its text.
    pub fn person_moves(&mut self, branch: &str, from: &str, to: &str) {
        let parent = self.tip(branch).unwrap();
        let blob = self.ls(&parent, &[], Some(from))[0][2].clone();
        let tree = self
            .write_tree(
                Some(&parent),
                &[(from.into(), None), (to.into(), Some(blob))],
            )
            .unwrap();
        let who = [
            "A Person",
            "person@example.com",
            "A Person",
            "person@example.com",
        ];
        let id = self.write_commit(&tree, &[&parent], "move", who);
        self.set_tip(branch, Some(&id));
    }

    /// A person merges the main branch into a branch.
    pub fn person_updates(&mut self, branch: &str) {
        let (main, tip) = (self.tip("main").unwrap(), self.tip(branch).unwrap());
        let tree = self.git(&["merge-tree", "--write-tree", &tip, &main], b"");
        let who = [
            "A Person",
            "person@example.com",
            "A Person",
            "person@example.com",
        ];
        let id = self.write_commit(&tree, &[&tip, &main], "update", who);
        self.set_tip(branch, Some(&id));
    }

    /// Someone opens a pull request from a fork. It adds one file.
    pub fn fork_pull(&mut self, branch: &str, path: &str) -> usize {
        let main = self.tip("main").unwrap();
        let head = self.commit_on(&main, path, "from a fork");
        self.add_pull("someone/tree", branch, head, "main", "from a fork", "")
    }

    /// A pull request that a person opens by hand, from a branch of ours.
    pub fn person_pull(&mut self, branch: &str, path: &str) -> usize {
        let main = self.tip("main").unwrap();
        let head = self.commit_on(&main, path, "by hand");
        self.set_tip(branch, Some(&head));
        self.add_pull(REPO, branch, head, "main", "by hand", "")
    }

    /// A branch of ours gets a history that has nothing in common with the
    /// main branch.
    pub fn replace_history(&mut self, branch: &str) {
        let tree = self.write_tree(None, &[]).unwrap();
        let who = [
            "A Person",
            "person@example.com",
            "A Person",
            "person@example.com",
        ];
        let id = self.write_commit(&tree, &[], "other", who);
        self.set_tip(branch, Some(&id));
    }

    fn add_pull(
        &mut self,
        repo: &str,
        branch: &str,
        head: String,
        base: &str,
        title: &str,
        body: &str,
    ) -> usize {
        self.pulls.push(PullRequest {
            title: title.into(),
            body: body.into(),
            comments: vec![],
            head_repo: repo.into(),
            head_ref: branch.into(),
            open: true,
            old_head: head.clone(),
            head,
            base: base.into(),
            base_sha: self.tip(base).unwrap(),
            merged: None,
        });
        self.pulls.len()
    }

    fn mergeable(&self, p: &PullRequest) -> Option<String> {
        if self.unmergeable {
            return None;
        }
        let main = self.tip(&p.base)?;
        let out = self
            .try_git(&["merge-tree", "--write-tree", &main, &p.head], b"")
            .ok()?;
        Some(String::from_utf8(out).unwrap().trim().to_string())
    }

    fn pull_json(&mut self, n: usize, list: bool) -> Value {
        let p = &self.pulls[n - 1];
        let mut head = p.head.clone();
        if self.stale_heads > 0 && p.old_head != p.head {
            head = p.old_head.clone();
            self.stale_heads -= 1;
        }
        let test_merge = "1".repeat(40);
        let mut v = json!({
            "number": n,
            "state": if p.open { "open" } else { "closed" },
            "title": p.title,
            "body": p.body,
            "html_url": format!("https://github.example.com/{REPO}/pull/{n}"),
            "merged_at": p.merged.as_ref().map(|_| "2026-01-01T00:00:00Z"),
            "merge_commit_sha": p.merged.clone().unwrap_or(test_merge),
            "head": { "ref": p.head_ref, "sha": head, "repo": { "full_name": p.head_repo } },
            "base": { "ref": p.base, "sha": p.base_sha, "repo": { "full_name": REPO } },
        });
        if !list {
            v["merged"] = json!(p.merged.is_some());
            v["mergeable"] = if p.merged.is_some() || self.checking > 0 {
                Value::Null
            } else {
                json!(self.mergeable(p).is_some())
            };
        }
        v
    }

    /// A commit, as the API shows it.
    pub fn commit(&self, id: &str) -> Value {
        self.commit_json(id)
    }

    fn commit_json(&self, id: &str) -> Value {
        let raw = self.git(
            &["show", "-s", "--format=%T%n%P%n%an%n%ae%n%cn%n%ce%n%B", id],
            b"",
        );
        let mut lines = raw.splitn(7, '\n');
        let mut next = || lines.next().unwrap_or_default().to_string();
        let (tree, parents) = (next(), next());
        let parents: Vec<Value> = parents
            .split_whitespace()
            .map(|p| json!({ "sha": p }))
            .collect();
        json!({
            "sha": id,
            "tree": { "sha": tree },
            "parents": parents,
            "author": { "name": next(), "email": next(), "date": "2026-01-01T00:00:00Z" },
            "committer": { "name": next(), "email": next(), "date": "2026-01-01T00:00:00Z" },
            "message": next(),
        })
    }

    /// The answer to one request. `path` is the part after `/repos/acme/tree`.
    fn answer(
        &mut self,
        method: &Method,
        path: &[&str],
        query: &HashMap<String, String>,
        body: &Value,
    ) -> Answer {
        let empty = self.branches().is_empty();
        let text = |key: &str| body[key].as_str().unwrap_or_default().to_string();
        let page = |all: Vec<Value>| {
            let number = |key: &str| query.get(key).and_then(|v| v.parse::<usize>().ok());
            let size = number("per_page").unwrap_or(30).clamp(1, 100);
            let skip = (number("page").unwrap_or(1).max(1) - 1) * size;
            json!(all.into_iter().skip(skip).take(size).collect::<Vec<_>>())
        };
        if path.first() == Some(&"git") && empty {
            return fail(409, "Git Repository is empty.");
        }
        match (method.as_str(), path) {
            ("GET", []) => Ok((
                200,
                json!({
                    "full_name": REPO, "default_branch": self.default_branch, "private": self.private,
                    "permissions": { "admin": false, "push": self.push, "pull": true },
                }),
            )),
            ("GET", ["branches"]) => {
                let all = self.branches().into_iter().map(|b| json!({ "name": b }));
                Ok((200, page(all.collect())))
            }

            // ------------------------------------------------- Git data
            ("GET", ["git", "ref", "heads", rest @ ..]) => match self.tip(&rest.join("/")) {
                Some(id) => Ok((
                    200,
                    json!({ "ref": path[1..].join("/"), "object": { "type": "commit", "sha": id } }),
                )),
                None => fail(404, "Not Found"),
            },
            ("POST", ["git", "refs"]) => {
                let (name, id) = (text("ref"), text("sha"));
                let Some(branch) = name.strip_prefix("refs/heads/") else {
                    return fail(422, "Reference name must start with 'refs/'.");
                };
                if self.tip(branch).is_some() {
                    return fail(422, "Reference already exists");
                }
                if !self.is(&id, "commit") {
                    return fail(422, "Object does not exist");
                }
                if self.try_git(&["check-ref-format", &name], b"").is_err() {
                    return fail(422, format!("{name} is not a valid ref name."));
                }
                self.set_tip(branch, Some(&id));
                Ok((
                    201,
                    json!({ "ref": name, "object": { "type": "commit", "sha": id } }),
                ))
            }
            ("PATCH", ["git", "refs", "heads", rest @ ..]) => {
                let (branch, id) = (rest.join("/"), text("sha"));
                let Some(old) = self.tip(&branch) else {
                    return fail(422, "Reference does not exist");
                };
                if !self.is(&id, "commit") {
                    return fail(422, "Object does not exist");
                }
                let forward = self
                    .try_git(&["merge-base", "--is-ancestor", &old, &id], b"")
                    .is_ok();
                if !forward && body["force"] != true {
                    return fail(422, "Update is not a fast forward");
                }
                self.set_tip(&branch, Some(&id));
                Ok((
                    200,
                    json!({ "ref": format!("refs/heads/{branch}"), "object": { "type": "commit", "sha": id } }),
                ))
            }
            ("DELETE", ["git", "refs", "heads", rest @ ..]) => {
                let branch = rest.join("/");
                if self.tip(&branch).is_none() {
                    return fail(422, "Reference does not exist");
                }
                self.set_tip(&branch, None);
                Ok((204, Value::Null))
            }
            ("POST", ["git", "blobs"]) => {
                let data = match body["encoding"].as_str() {
                    Some("base64") => BASE64.decode(text("content")).unwrap(),
                    _ => text("content").into_bytes(),
                };
                let id = self.git(&["hash-object", "-w", "--stdin"], &data);
                Ok((201, json!({ "sha": id })))
            }
            ("GET", ["git", "blobs", id]) => {
                if !self.is(id, "blob") {
                    return fail(404, "Not Found");
                }
                let data = self.try_git(&["cat-file", "blob", id], b"").unwrap();
                Ok((
                    200,
                    json!({ "sha": id, "encoding": "base64", "content": lines(&data) }),
                ))
            }
            ("POST", ["git", "trees"]) => {
                let base = body["base_tree"].as_str();
                if base.is_some_and(|b| !self.is(b, "tree")) {
                    return fail(422, "base_tree is not a valid tree oid");
                }
                let mut entries = Vec::new();
                for e in body["tree"].as_array().unwrap() {
                    let path = e["path"].as_str().unwrap().to_string();
                    if path
                        .split('/')
                        .any(|p| matches!(p, "" | "." | ".." | ".git"))
                    {
                        return fail(422, "tree.path contains a malformed path component");
                    }
                    let id = match (&e["content"], &e["sha"]) {
                        (Value::String(text), Value::Null) => {
                            Some(self.git(&["hash-object", "-w", "--stdin"], text.as_bytes()))
                        }
                        (Value::Null, Value::String(id)) if self.is(id, "blob") => Some(id.clone()),
                        (Value::Null, Value::Null) if e.get("sha").is_some() => {
                            if base.is_none_or(|b| self.ls(b, &[], Some(&path)).is_empty()) {
                                return fail(422, "GitRPC::BadObjectState");
                            }
                            None
                        }
                        _ => return fail(422, "Must supply either tree.sha or tree.content"),
                    };
                    entries.push((path, id));
                }
                match self.write_tree(base, &entries) {
                    Ok(id) => Ok((201, json!({ "sha": id, "truncated": false }))),
                    Err(_) => fail(422, "GitRPC::BadObjectState"),
                }
            }
            ("GET", ["git", "trees", id]) => {
                if !self.is(id, "tree") && !self.is(id, "commit") {
                    return fail(404, "Not Found");
                }
                // Any value turns it on, also "false" and "0".
                let deep: &[&str] = if query.contains_key("recursive") {
                    &["-r", "-t"]
                } else {
                    &[]
                };
                let mut all = self.ls(id, deep, None);
                let truncated = all.len() > self.tree_limit;
                all.truncate(self.tree_limit);
                let tree: Vec<Value> = all
                    .iter()
                    .map(|[mode, kind, id, path]| json!({ "path": path, "mode": mode, "type": kind, "sha": id }))
                    .collect();
                Ok((
                    200,
                    json!({ "sha": id, "tree": tree, "truncated": truncated }),
                ))
            }
            ("POST", ["git", "commits"]) => {
                let tree = text("tree");
                if !self.is(&tree, "tree") {
                    return fail(422, "Tree SHA does not exist");
                }
                let parents: Vec<&str> = body["parents"]
                    .as_array()
                    .map(|a| a.iter().filter_map(Value::as_str).collect())
                    .unwrap_or_default();
                if parents.iter().any(|p| !self.is(p, "commit")) {
                    return fail(422, "Parent SHA does not exist or is not a commit object");
                }
                let get =
                    |who: &str, key: &str| body[who][key].as_str().unwrap_or("bot").to_string();
                let who = [
                    get("author", "name"),
                    get("author", "email"),
                    get("committer", "name"),
                    get("committer", "email"),
                ];
                let id = self.write_commit(
                    &tree,
                    &parents,
                    &text("message"),
                    who.each_ref().map(|s| s.as_str()),
                );
                Ok((201, self.commit_json(&id)))
            }
            ("GET", ["git", "commits", id]) => {
                if self.is(id, "commit") {
                    Ok((200, self.commit_json(id)))
                } else {
                    fail(404, "Not Found")
                }
            }

            // ------------------------------------------------- contents
            ("PUT", ["contents", rest @ ..]) => {
                let branch = body["branch"]
                    .as_str()
                    .unwrap_or(&self.default_branch)
                    .to_string();
                let parent = self.tip(&branch);
                if parent.is_none() && !(empty && branch == self.default_branch) {
                    return fail(404, format!("Branch {branch} not found"));
                }
                let path = rest.join("/");
                if parent
                    .as_ref()
                    .is_some_and(|p| !self.ls(p, &[], Some(&path)).is_empty())
                {
                    return fail(422, "Invalid request.\n\n\"sha\" wasn't supplied.");
                }
                let blob = self.git(
                    &["hash-object", "-w", "--stdin"],
                    &BASE64.decode(text("content")).unwrap(),
                );
                let tree = self
                    .write_tree(parent.as_deref(), &[(path, Some(blob))])
                    .unwrap();
                let who = ["bot", "bot@example.com", "bot", "bot@example.com"];
                let parents: Vec<&str> = parent.as_deref().into_iter().collect();
                let id = self.write_commit(&tree, &parents, &text("message"), who);
                self.set_tip(&branch, Some(&id));
                Ok((
                    201,
                    json!({ "content": {}, "commit": self.commit_json(&id) }),
                ))
            }
            ("GET", ["contents", rest @ ..]) => {
                if empty {
                    return fail(404, "This repository is empty.");
                }
                let rev = &query["ref"];
                if !self.is(rev, "commit") {
                    return fail(404, format!("No commit found for the ref {rev}"));
                }
                let path = rest.join("/");
                let found = self.ls(rev, &[], Some(&path));
                let Some([mode, kind, id, _]) = found.first() else {
                    return fail(404, "Not Found");
                };
                if kind == "tree" {
                    let all = self.ls(id, &[], None).into_iter();
                    return Ok((
                        200,
                        all.map(|e| json!({ "type": "file", "name": e[3] }))
                            .collect(),
                    ));
                }
                let data = self.try_git(&["cat-file", "blob", id], b"").unwrap();
                let mut v = json!({ "type": "file", "path": path, "sha": id, "size": data.len() });
                if mode == "120000" {
                    v["type"] = json!("symlink");
                } else if data.len() > 1 << 20 {
                    v["encoding"] = json!("none");
                    v["content"] = json!("");
                } else {
                    v["encoding"] = json!("base64");
                    v["content"] = json!(lines(&data));
                }
                Ok((200, v))
            }
            ("GET", ["compare", range]) => {
                let Some((a, b)) = range.split_once("...") else {
                    return fail(404, "Not Found");
                };
                if !self.is(a, "commit") || !self.is(b, "commit") {
                    return fail(404, "Not Found");
                }
                let Ok(base) = self.try_git(&["merge-base", a, b], b"") else {
                    return fail(404, "No common ancestor");
                };
                let base = String::from_utf8(base).unwrap().trim().to_string();
                let raw = self.git(
                    &["diff-tree", "-r", "-z", "-M", "--name-status", &base, b],
                    b"",
                );
                let mut words = raw.split_terminator('\0');
                let mut files = Vec::new();
                while let Some(status) = words.next() {
                    let first = words.next().unwrap();
                    files.push(if status.starts_with('R') {
                        json!({ "status": "renamed", "previous_filename": first, "filename": words.next().unwrap() })
                    } else {
                        json!({ "status": status, "filename": first })
                    });
                }
                files.truncate(300);
                let range = format!("{a}..{b}");
                let ids = self.git(&["rev-list", "--reverse", "--topo-order", &range], b"");
                let commits: Vec<Value> = ids.lines().map(|id| self.commit_json(id)).collect();
                let mut v = json!({
                    "merge_base_commit": { "sha": base },
                    "total_commits": commits.len(),
                    "commits": page(commits),
                });
                // The files are in the first page only.
                if query.get("page").is_none_or(|n| n == "1") {
                    v["files"] = json!(files);
                }
                Ok((200, v))
            }

            // ------------------------------------------------- pull requests
            ("GET", ["pulls"]) if self.hide_pulls => fail(403, "Try again later."),
            ("GET", ["pulls"]) => {
                let is = |key: &str, value: &str| query.get(key).is_none_or(|v| v == value);
                let state = query.get("state").map_or("open", |s| s.as_str());
                let mut found: Vec<usize> = (1..=self.pulls.len())
                    .filter(|n| {
                        let p = &self.pulls[n - 1];
                        let owner = p.head_repo.split('/').next().unwrap();
                        (state == "all" || p.open == (state == "open"))
                            && is("base", &p.base)
                            && is("head", &format!("{owner}:{}", p.head_ref))
                    })
                    .collect();
                // The newest first, if not asked for in another way.
                if query.get("direction").is_none_or(|d| d != "asc") {
                    found.reverse();
                }
                let all = found.into_iter().map(|n| self.pull_json(n, true)).collect();
                Ok((200, page(all)))
            }
            ("POST", ["pulls"]) => {
                let (head, base, title) = (text("head"), text("base"), text("title"));
                let Some(tip) = self.tip(&head) else {
                    return fail(422, "Validation Failed: head is invalid");
                };
                let Some(main) = self.tip(&base) else {
                    return fail(422, "Validation Failed: base is invalid");
                };
                if title.encode_utf16().count() > 256 {
                    return fail(
                        422,
                        "Validation Failed: title is too long (maximum is 256 characters)",
                    );
                }
                too_long(&text("body"))?;
                if self
                    .pulls
                    .iter()
                    .any(|p| p.open && p.head_repo == REPO && p.head_ref == head)
                {
                    return fail(
                        422,
                        format!(
                            "Validation Failed: A pull request already exists for acme:{head}."
                        ),
                    );
                }
                if self
                    .try_git(&["merge-base", "--is-ancestor", &tip, &main], b"")
                    .is_ok()
                {
                    return fail(
                        422,
                        format!("Validation Failed: No commits between {base} and {head}"),
                    );
                }
                let n = self.add_pull(REPO, &head, tip, &base, &title, &text("body"));
                Ok((201, self.pull_json(n, false)))
            }
            ("PUT", ["pulls", n, "merge"]) => {
                let n = self.number(n)?;
                let p = &self.pulls[n - 1];
                if !p.open {
                    return fail(405, "Pull Request is not mergeable");
                }
                if self.checking > 0 {
                    self.checking -= 1;
                    return fail(405, "Pull Request is not mergeable");
                }
                if body["sha"].as_str().is_some_and(|sha| sha != p.head) {
                    return fail(
                        409,
                        "Head branch was modified. Review and try the merge again.",
                    );
                }
                let Some(tree) = self.mergeable(p) else {
                    return fail(405, "Pull Request is not mergeable");
                };
                let (main, head, base) =
                    (self.tip(&p.base).unwrap(), p.head.clone(), p.base.clone());
                let message = format!("{}\n\n{}", text("commit_title"), text("commit_message"));
                let who = ["bot", "bot@example.com", "GitHub", "noreply@example.com"];
                let id = self.write_commit(&tree, &[&main, &head], message.trim_end(), who);
                self.set_tip(&base, Some(&id));
                let p = &mut self.pulls[n - 1];
                (p.open, p.merged) = (false, Some(id.clone()));
                Ok((
                    200,
                    json!({ "sha": id, "merged": true, "message": "Pull Request successfully merged" }),
                ))
            }
            ("GET", ["pulls", n]) => {
                let n = self.number(n)?;
                Ok((200, self.pull_json(n, false)))
            }
            ("PATCH", ["pulls", n]) => {
                let n = self.number(n)?;
                too_long(&text("body"))?;
                let p = &mut self.pulls[n - 1];
                if let Some(v) = body["body"].as_str() {
                    p.body = v.into();
                }
                if body["state"] == "closed" {
                    p.open = false;
                }
                Ok((200, self.pull_json(n, false)))
            }
            ("GET", ["pulls", n, "commits"]) => {
                let n = self.number(n)?;
                let p = &self.pulls[n - 1];
                let range = format!("{}..{}", p.base_sha, p.head);
                let ids = self.git(&["rev-list", "--reverse", "--topo-order", &range], b"");
                let all = ids
                    .lines()
                    .map(|id| json!({ "sha": id, "commit": self.commit_json(id) }));
                Ok((200, page(all.collect())))
            }
            ("POST", ["issues", n, "comments"]) => {
                let n = self.number(n)?;
                too_long(&text("body"))?;
                self.pulls[n - 1].comments.push(text("body"));
                Ok((201, json!({ "id": 1, "body": text("body") })))
            }
            _ => panic!("the mock has no {method} {path:?}"),
        }
    }

    fn number(&self, n: &str) -> Result<usize, (u16, String)> {
        match n.parse::<usize>() {
            Ok(n) if (1..=self.pulls.len()).contains(&n) => Ok(n),
            _ => fail(404, "Not Found"),
        }
    }
}

fn too_long(body: &str) -> Result<(), (u16, String)> {
    if body.encode_utf16().count() > 65_536 {
        return fail(
            422,
            "Validation Failed: body is too long (maximum is 65536 characters)",
        );
    }
    Ok(())
}

/// Base64 with line breaks, as GitHub sends it.
fn lines(data: &[u8]) -> String {
    let mut out = String::new();
    for (i, c) in BASE64.encode(data).chars().enumerate() {
        if i > 0 && i % 60 == 0 {
            out.push('\n');
        }
        out.push(c);
    }
    out + "\n"
}

fn unescape(segment: &str) -> String {
    let mut out = Vec::new();
    let mut bytes = segment.bytes();
    while let Some(b) = bytes.next() {
        out.push(if b == b'%' {
            let hex = [bytes.next().unwrap(), bytes.next().unwrap()];
            u8::from_str_radix(std::str::from_utf8(&hex).unwrap(), 16).unwrap()
        } else {
            b
        });
    }
    String::from_utf8(out).unwrap()
}

impl Hub {
    /// Start a server with an empty repository.
    pub async fn start() -> Arc<Self> {
        let dir = tempfile::tempdir().unwrap();
        let repo = Repo {
            dir: dir.path().join("tree.git"),
            default_branch: "main".into(),
            push: true,
            private: true,
            pulls: vec![],
            tree_limit: 100_000,
            checking: 0,
            stale_heads: 0,
            unmergeable: false,
            hide_pulls: false,
        };
        let made = Command::new("git")
            .args(["init", "-q", "--bare", "-b", "main"])
            .arg(Path::new(&repo.dir))
            .status()
            .unwrap();
        assert!(made.success());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let hub = Arc::new(Self {
            url: format!("http://{}", listener.local_addr().unwrap()),
            token: ["test", "token"].join("-"),
            state: Mutex::new(State {
                repo,
                faults: vec![],
                log: vec![],
            }),
            _dir: dir,
        });
        let h = hub.clone();
        let app = axum::Router::new().fallback(move |r: Request| {
            let h = h.clone();
            async move { h.serve(r).await }
        });
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        hub
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap()
    }

    /// Look at the repository, or change it.
    pub fn with<T>(&self, f: impl FnOnce(&mut Repo) -> T) -> T {
        f(&mut self.lock().repo)
    }

    fn fault(&self, method: Method, end: &str, fault: Fault) {
        self.lock().faults.push((method, end.into(), fault));
    }

    /// Lose the answer to the next request with this method and path end.
    pub fn lose(&self, method: Method, end: &str) {
        self.fault(method, end, Fault::Lose);
    }

    /// Answer the next such request with an error.
    pub fn refuse(&self, method: Method, end: &str, status: u16, message: &'static str) {
        self.fault(method, end, Fault::Answer(status, message));
    }

    /// Change the repository right before the next such request.
    pub fn before(&self, method: Method, end: &str, f: impl FnOnce(&mut Repo) + Send + 'static) {
        self.fault(method, end, Fault::Before(Box::new(f)));
    }

    /// The requests since the last call.
    pub fn take_log(&self) -> Vec<String> {
        std::mem::take(&mut self.lock().log)
    }

    async fn serve(&self, request: Request) -> Response {
        let (parts, body) = request.into_parts();
        let body = to_bytes(body, usize::MAX).await.unwrap();
        let url = Url::parse(&format!("http://mock{}", parts.uri)).unwrap();
        let (status, answer) = self.handle(&parts.method, &url, &parts.headers, &body);
        let body = if status == 204 {
            Body::empty()
        } else {
            Body::from(answer.to_string())
        };
        Response::builder().status(status).body(body).unwrap()
    }

    fn handle(&self, method: &Method, url: &Url, headers: &HeaderMap, body: &[u8]) -> (u16, Value) {
        let error = |status: u16, m: String| {
            (
                status,
                json!({ "message": m, "documentation_url": "https://docs.example.com" }),
            )
        };
        let header = |name: &str| {
            headers
                .get(name)
                .and_then(|v| v.to_str().ok())
                .unwrap_or_default()
        };
        if header("user-agent").is_empty() {
            return error(403, "Request forbidden by administrative rules.".into());
        }
        assert_eq!(header("accept"), "application/vnd.github+json");
        assert_eq!(header("x-github-api-version"), "2022-11-28");
        if header("authorization") != format!("Bearer {}", self.token) {
            return error(401, "Bad credentials".into());
        }
        let path: Vec<String> = url.path()[1..].split('/').map(unescape).collect();
        let path: Vec<&str> = path.iter().map(String::as_str).collect();
        let ["repos", "acme", "tree", rest @ ..] = &path[..] else {
            return error(404, "Not Found".into());
        };
        let query: HashMap<String, String> = url.query_pairs().into_owned().collect();
        let body: Value = if body.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(body).unwrap()
        };

        let mut state = self.lock();
        state.log.push(format!("{method} {}", rest.join("/")));
        let hit = state
            .faults
            .iter()
            .position(|(m, end, _)| m == method && url.path().ends_with(end.as_str()));
        let mut lose = false;
        match hit.map(|i| state.faults.remove(i).2) {
            Some(Fault::Lose) => lose = true,
            Some(Fault::Answer(status, message)) => return error(status, message.into()),
            Some(Fault::Before(f)) => f(&mut state.repo),
            None => {}
        }
        match state.repo.answer(method, rest, &query, &body) {
            Ok(_) if lose => error(502, "Bad Gateway".into()),
            Ok(ok) => ok,
            Err((status, message)) => {
                assert!(
                    !lose,
                    "the request must work before its answer is lost: {message}"
                );
                error(status, message)
            }
        }
    }
}
