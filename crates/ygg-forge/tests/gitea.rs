//! [`GiteaForge`] against a real server.
//!
//! Set `YGG_TEST_GITEA_URL` and `YGG_TEST_GITEA_TOKEN` (and
//! `YGG_TEST_GITEA_OWNER`, if the owner is not the user of the token). Each
//! test makes its own repository and deletes it at the end. A Forgejo server
//! works too.

use axum::body::{Body, to_bytes};
use axum::extract::Request;
use axum::http::StatusCode;
use axum::response::Response;
use serde_json::{Value, json};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use ygg_core::Error;
use ygg_core::ports::{Forge, Merged, NewPr, PrInfo, PrState};
use ygg_core::repo::{FileChange, is_file};
use ygg_forge::{GiteaConfig, GiteaForge, testkit};
use ygg_http::reqwest::{self, Method};

/// The API of the test server, for what a person would do in the web pages.
#[derive(Clone)]
struct Server {
    url: String,
    token: String,
    owner: String,
    http: reqwest::Client,
}

fn var(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.is_empty())
}

async fn server() -> Option<Server> {
    let (url, token) = match (var("YGG_TEST_GITEA_URL"), var("YGG_TEST_GITEA_TOKEN")) {
        (Some(url), Some(token)) => (url.trim_end_matches('/').to_string(), token),
        (url, _) => {
            let missing = if url.is_none() {
                "YGG_TEST_GITEA_URL"
            } else {
                "YGG_TEST_GITEA_TOKEN"
            };
            assert!(
                var("YGG_REQUIRE_INTEGRATION").as_deref() != Some("1"),
                "{missing} is not set"
            );
            println!("skipped: {missing} is not set");
            return None;
        }
    };
    let mut s = Server {
        url,
        token,
        owner: String::new(),
        http: ygg_http::client(Duration::from_secs(60)),
    };
    s.owner = match var("YGG_TEST_GITEA_OWNER") {
        Some(owner) => owner,
        None => s.login().await,
    };
    Some(s)
}

impl Server {
    async fn call(&self, method: Method, path: &str, body: Value) -> (u16, Value) {
        let mut r = self
            .http
            .request(method, format!("{}/api/v1/{path}", self.url))
            .header("authorization", format!("token {}", self.token));
        if !body.is_null() {
            r = r.json(&body);
        }
        let r = r.send().await.unwrap();
        let status = r.status().as_u16();
        let bytes = r.bytes().await.unwrap();
        (
            status,
            serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        )
    }

    async fn ok(&self, method: Method, path: &str, body: Value) -> Value {
        let (status, v) = self.call(method.clone(), path, body).await;
        assert!(
            (200..300).contains(&status),
            "{method} {path}: {status} {v}"
        );
        v
    }

    async fn login(&self) -> String {
        let me = self.ok(Method::GET, "user", Value::Null).await;
        me["login"].as_str().unwrap().to_string()
    }

    fn config(&self, repo: &str) -> GiteaConfig {
        GiteaConfig {
            url: self.url.clone(),
            owner: self.owner.clone(),
            repo: repo.into(),
            token_env: "FORGE_TOKEN".into(),
            branch: "main".into(),
        }
    }

    fn forge(&self, config: GiteaConfig) -> GiteaForge {
        let env = |name: &str| (name == "FORGE_TOKEN").then(|| self.token.clone());
        GiteaForge::connect(config, env).unwrap()
    }
}

/// An empty repository for one test.
#[derive(Clone)]
struct World {
    server: Server,
    repo: String,
}

impl World {
    fn path(&self, rest: &str) -> String {
        format!("repos/{}/{}{rest}", self.server.owner, self.repo)
    }

    async fn get(&self, rest: &str) -> Value {
        self.server
            .ok(Method::GET, &self.path(rest), Value::Null)
            .await
    }

    fn forge(&self) -> Arc<GiteaForge> {
        Arc::new(self.server.forge(self.server.config(&self.repo)))
    }

    /// A person commits to a branch in the web editor.
    async fn person_commits(&self, branch: &str, path: &str, text: &str) {
        use base64::Engine;
        let content = base64::engine::general_purpose::STANDARD.encode(text);
        self.server
            .ok(
                Method::POST,
                &self.path(&format!("/contents/{path}")),
                json!({
                    "branch": branch, "content": content, "message": "by hand",
                    "author": { "name": "A Person", "email": "person@example.com" },
                }),
            )
            .await;
    }

    async fn branches(&self) -> Vec<String> {
        let list = self.get("/branches").await;
        let mut names: Vec<String> = list
            .as_array()
            .unwrap()
            .iter()
            .map(|b| b["name"].as_str().unwrap().to_string())
            .collect();
        names.sort();
        names
    }
}

/// A person with a copy of the repository and the `git` program.
struct Person {
    dir: tempfile::TempDir,
    url: String,
}

impl Person {
    async fn start(w: &World) -> Self {
        let s = &w.server;
        let (scheme, host) = s.url.split_once("://").unwrap();
        let (login, token, owner, repo) = (s.login().await, &s.token, &s.owner, &w.repo);
        let p = Self {
            dir: tempfile::tempdir().unwrap(),
            url: format!("{scheme}://{login}:{token}@{host}/{owner}/{repo}.git"),
        };
        p.run(&["init", "-q"]);
        p
    }

    fn run(&self, args: &[&str]) -> String {
        self.run_at(None, args)
    }

    /// `time` is the time of a new commit.
    fn run_at(&self, time: Option<u64>, args: &[&str]) -> String {
        let time = time.map(|t| ("GIT_COMMITTER_DATE", format!("{} +0000", 1_700_000_000 + t)));
        let out = std::process::Command::new("git")
            .arg("-C")
            .arg(self.dir.path())
            .args(["-c", "user.name=A Person"])
            .args(["-c", "user.email=person@example.com"])
            .args(["-c", "credential.helper="])
            .args(args)
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .envs(time)
            .output()
            .unwrap();
        // The arguments and the output can show the token.
        assert!(out.status.success(), "git {} failed", args[0]);
        String::from_utf8(out.stdout).unwrap().trim().to_string()
    }

    /// Add a commit with one new file.
    fn commit(&self, path: &str) {
        std::fs::write(self.dir.path().join(path), "1\n").unwrap();
        self.run(&["add", "-A"]);
        self.run(&["commit", "-q", "-m", "by hand"]);
    }

    fn fetch(&self) {
        self.run(&["fetch", "-q", &self.url, "+refs/heads/*:refs/remotes/all/*"]);
    }

    /// Make a commit with the files of its first parent and one change. No
    /// branch has it yet. From several places where two branches parted, Git
    /// shows the one with the latest `time`.
    fn makes(&self, time: u64, parents: &[&str], path: &str, text: &str) -> String {
        std::fs::write(self.dir.path().join("text"), text).unwrap();
        let blob = self.run(&["hash-object", "-w", "text"]);
        self.makes_entry(time, parents, "100644", &blob, path)
    }

    fn makes_entry(
        &self,
        time: u64,
        parents: &[&str],
        mode: &str,
        blob: &str,
        path: &str,
    ) -> String {
        self.run(&["read-tree", parents[0]]);
        let entry = format!("{mode},{blob},{path}");
        self.run(&["update-index", "--add", "--cacheinfo", &entry]);
        let tree = self.run(&["write-tree"]);
        let mut args = vec!["commit-tree", &tree, "-m", "by hand"];
        args.extend(parents.iter().flat_map(|p| ["-p", *p]));
        self.run_at(Some(time), &args)
    }

    fn push(&self, commit: &str, branch: &str) {
        let to = format!("{commit}:refs/heads/{branch}");
        self.run(&["push", "-q", "-f", &self.url, &to]);
    }

    /// Push a branch and open a pull request.
    async fn opens(&self, w: &World, branch: &str, commit: &str) -> String {
        self.push(commit, branch);
        let body = json!({ "head": branch, "base": "main", "title": branch });
        let made = w.server.ok(Method::POST, &w.path("/pulls"), body).await;
        made["number"].to_string()
    }
}

/// What a caller knows who has looked at another commit of the branch.
fn at(p: &PrInfo, head: &str) -> PrInfo {
    PrInfo {
        head_commit: head.into(),
        ..p.clone()
    }
}

fn unique(what: &str) -> String {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap();
    format!(
        "ygg-test-{what}-{}-{}-{}",
        now.as_millis(),
        std::process::id(),
        NEXT.fetch_add(1, Ordering::SeqCst)
    )
}

/// Run a test in a new empty repository. Deletes it also after a failure.
async fn in_repo<F, Fut>(name: &str, test: F)
where
    F: FnOnce(World) -> Fut,
    Fut: Future<Output = ()> + Send + 'static,
{
    let Some(server) = server().await else { return };
    let repo = unique(name);
    let place = if server.login().await == server.owner {
        "user/repos".to_string()
    } else {
        format!("orgs/{}/repos", server.owner)
    };
    server
        .ok(
            Method::POST,
            &place,
            json!({ "name": repo, "auto_init": false, "private": true, "default_branch": "main" }),
        )
        .await;
    let w = World {
        server: server.clone(),
        repo,
    };
    let path = w.path("");
    let result = tokio::spawn(test(w)).await;
    let (status, _) = server.call(Method::DELETE, &path, Value::Null).await;
    if let Err(e) = result {
        std::panic::resume_unwind(e.into_panic());
    }
    assert_eq!(status, 204, "the test repository must be deleted");
}

fn put(path: &str, text: impl AsRef<[u8]>) -> FileChange {
    FileChange {
        path: path.into(),
        content: Some(text.as_ref().to_vec()),
    }
}

fn del(path: &str) -> FileChange {
    FileChange {
        path: path.into(),
        content: None,
    }
}

fn pr(base: &str, name: &str, changes: Vec<FileChange>) -> NewPr {
    NewPr {
        branch: format!("ygg/{name}"),
        base: base.into(),
        title: name.into(),
        body: format!("body of {name}"),
        message: format!("{name}\n\nthe reason"),
        author: Some("emp-123".into()),
        changes,
    }
}

async fn start(f: &GiteaForge) -> String {
    f.init(vec![put("ygg.yaml", "format: 1\n")], "init")
        .await
        .unwrap()
}

fn done(m: Merged) -> String {
    match m {
        Merged::Done(commit) => commit,
        Merged::Conflict => panic!("the merge must work"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn gitea_passes_the_forge_suite() {
    in_repo("suite", |w| async move {
        let f = w.forge();
        testkit::run_all(f, "t1").await;
        assert_eq!(
            w.branches().await,
            ["main"],
            "finished branches are deleted"
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_main_branch_can_have_another_name() {
    in_repo("trunk", |w| async move {
        let mut config = w.server.config(&w.repo);
        config.branch = "release/1".into();
        testkit::run_all(Arc::new(w.server.forge(config)), "t1").await;
        assert_eq!(w.branches().await, ["release/1"]);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn commits_carry_the_identity_and_the_message() {
    in_repo("identity", |w| async move {
        let f = w.forge();
        let base = start(&f).await;
        let p = f
            .open_pr(pr(&base, "who", vec![put("a.txt", "1\n")]))
            .await
            .unwrap();
        assert_eq!(
            (p.title.as_str(), p.branch.as_str(), p.state),
            ("who", "ygg/who", PrState::Open)
        );
        let url = p.url.clone().unwrap();
        assert!(url.ends_with(&format!("/pulls/{}", p.id)), "{url}");

        // A person adds a commit. The next one of ours is again for emp-123.
        w.person_commits("ygg/who", "b.txt", "by hand\n").await;
        let theirs = f.get_pr(&p.id).await.unwrap().head_commit;
        let head = f
            .commit_to_pr(&p.id, &theirs, vec![put("a.txt", "2\n")], "fix it")
            .await
            .unwrap();
        for (sha, message) in [(&p.head_commit, "who\n\nthe reason"), (&head, "fix it")] {
            let c = w.get(&format!("/git/commits/{sha}")).await;
            let c = &c["commit"];
            assert_eq!(c["author"]["name"], "emp-123");
            assert_eq!(c["author"]["email"], "emp-123@yggdrasil.invalid");
            assert_eq!(c["committer"]["name"], "yggdrasil");
            assert_eq!(c["message"].as_str().unwrap().trim(), message);
        }

        f.set_body(&p.id, "the new text").await.unwrap();
        f.comment(&p.id, "looks good").await.unwrap();
        let v = w.get(&format!("/pulls/{}", p.id)).await;
        assert_eq!(v["body"], "the new text");
        assert_eq!(v["title"], "who", "the title stays");
        let v = w.get(&format!("/issues/{}/comments", p.id)).await;
        assert_eq!(v[0]["body"], "looks good");

        let merged = done(
            f.merge(
                &at(&p, &head),
                "Merge 1: who\n\nLevel low.\n\nApproved by: x.",
            )
            .await
            .unwrap(),
        );
        let c = w.get(&format!("/git/commits/{merged}")).await;
        assert_eq!(
            c["commit"]["message"].as_str().unwrap().trim(),
            "Merge 1: who\n\nLevel low.\n\nApproved by: x."
        );
        let parents: Vec<&str> = c["parents"]
            .as_array()
            .unwrap()
            .iter()
            .map(|p| p["sha"].as_str().unwrap())
            .collect();
        assert_eq!(
            parents,
            [base.as_str(), head.as_str()],
            "a real merge commit"
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_merged_pull_request_keeps_its_base_and_paths() {
    in_repo("base", |w| async move {
        let f = w.forge();
        let base = start(&f).await;
        let one = f
            .open_pr(pr(&base, "one", vec![put("one.txt", "1")]))
            .await
            .unwrap();
        let two = f
            .open_pr(pr(
                &base,
                "two",
                vec![put("two.txt", "2"), del("no-such-file")],
            ))
            .await
            .unwrap();
        done(f.merge(&one, "one").await.unwrap());
        done(f.merge(&two, "two").await.unwrap());
        let info = f.get_pr(&two.id).await.unwrap();
        assert_eq!(info.base_commit, base);
        assert_eq!(info.head_commit, two.head_commit);
        assert_eq!(f.pr_paths(&two.id).await.unwrap(), ["two.txt"]);
        // The name is used up, although the branch is gone.
        assert!(matches!(
            f.open_pr(pr(&base, "two", vec![put("x", "y")])).await,
            Err(Error::Conflict(_))
        ));
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_branch_that_took_in_the_main_branch_shows_only_its_own_files() {
    in_repo("update", |w| async move {
        let f = w.forge();
        let base = start(&f).await;
        let one = f
            .open_pr(pr(&base, "one", vec![put("one.txt", "1")]))
            .await
            .unwrap();
        let two = f
            .open_pr(pr(&base, "two", vec![put("two.txt", "2")]))
            .await
            .unwrap();
        let main = done(f.merge(&one, "one").await.unwrap());
        // The "update branch" button.
        let path = w.path(&format!("/pulls/{}/update", two.id));
        w.server.ok(Method::POST, &path, Value::Null).await;
        // The server finds the new merge base in the background. Until then
        // the list is longer, never shorter.
        let deadline = std::time::Instant::now() + Duration::from_secs(60);
        loop {
            let paths = f.pr_paths(&two.id).await.unwrap();
            assert!(paths.contains(&"two.txt".to_string()));
            if paths == ["two.txt"] {
                break;
            }
            assert!(std::time::Instant::now() < deadline, "{paths:?}");
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        let info = f.get_pr(&two.id).await.unwrap();
        assert_eq!(info.base_commit, main);
        done(f.merge(&info, "two").await.unwrap());
    })
    .await;
}

/// A person can merge other branches into their own one. Then the two can have
/// several commits where they parted, and Git uses all of them for the merge.
/// The list of changed files starts at one of them.
#[tokio::test(flavor = "multi_thread")]
async fn a_branch_with_a_crossed_history_brings_in_nothing_unseen() {
    const RULES: &str = "config/levels.yaml";
    in_repo("crossed", |w| async move {
        let f = w.forge();
        let files = vec![put(RULES, "good\n"), put("a", "1\n")];
        let base = f.init(files, "init").await.unwrap();
        let git = Person::start(&w).await;
        git.fetch();
        let bad = git.makes(1, &[&base], RULES, "bad\n");
        let good = git.makes(2, &[&bad], RULES, "good\n");
        let text = git.makes(3, &[&bad], "a", "2\n");
        let first = git.makes(4, &[&text, &good], RULES, "good\n");
        let first = git.opens(&w, "first", &first).await;
        let seen = f.get_pr(&first).await.unwrap();
        assert_eq!(f.pr_paths(&first).await.unwrap(), ["a"]);
        let main = done(f.merge(&seen, "first").await.unwrap());

        // The files of one parent, where the bad rules still are.
        let second = git.makes(5, &[&text, &good], "b", "1\n");
        let second = git.opens(&w, "second", &second).await;
        let seen = f.get_pr(&second).await.unwrap();
        assert_eq!(seen.base_commit, text);
        assert_eq!(f.pr_paths(&second).await.unwrap(), ["b"]);
        // Git would merge it, and the rules would be bad.
        assert_eq!(f.merge(&seen, "second").await.unwrap(), Merged::Conflict);
        assert_eq!(f.head().await.unwrap(), Some(main));
    })
    .await;
}

/// A branch can set back what the branch below it changed. Before that one is
/// merged, nobody sees it.
#[tokio::test(flavor = "multi_thread")]
async fn a_file_that_a_branch_sets_back_is_seen_before_the_merge() {
    in_repo("back", |w| async move {
        let f = w.forge();
        let files = vec![put("f", "old\n"), put("g", "old\n")];
        let base = f.init(files, "init").await.unwrap();
        let one = pr(&base, "one", vec![put("f", "new\n")]);
        let one = f.open_pr(one).await.unwrap();
        let git = Person::start(&w).await;
        git.fetch();
        let back = git.makes(1, &[&one.head_commit], "f", "old\n");
        let more = git.makes(2, &[&back], "g", "new\n");
        let two = git.opens(&w, "two", &more).await;
        let seen = f.get_pr(&two).await.unwrap();
        assert_eq!(seen.base_commit, base);
        assert_eq!(f.pr_paths(&two).await.unwrap(), ["g"]);
        let main = done(f.merge(&one, "one").await.unwrap());
        let late = f.merge(&seen, "two").await;
        assert!(matches!(late, Err(Error::Conflict(_))), "{late:?}");
        assert_eq!(f.head().await.unwrap(), Some(main));

        // The server finds the new place in the background, but we know it.
        let seen = f.get_pr(&two).await.unwrap();
        assert_eq!(seen.base_commit, one.head_commit);
        assert_eq!(f.pr_paths(&two).await.unwrap(), ["f", "g"]);
        let main = done(f.merge(&seen, "two").await.unwrap());
        let read = f.read(&main, "f").await.unwrap();
        assert_eq!(read.as_deref(), Some(b"old\n".as_slice()));
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_that_becomes_a_link_is_a_change() {
    in_repo("link", |w| async move {
        let f = w.forge();
        let base = start(&f).await;
        let one = f.open_pr(pr(&base, "one", vec![put("a", "1")])).await;
        let one = one.unwrap();
        let id = |files: Vec<(String, String)>| {
            let file = files.into_iter().find(|f| f.0 == "ygg.yaml");
            file.unwrap().1
        };
        let old = id(f.list(&base).await.unwrap());
        assert!(is_file(&old));
        let git = Person::start(&w).await;
        git.fetch();
        // The text of the link is the text of the file, so the id stays.
        let link = git.makes_entry(1, &[&one.head_commit], "120000", &old, "ygg.yaml");
        git.push(&link, "ygg/one");
        let deadline = std::time::Instant::now() + Duration::from_secs(60);
        while f.get_pr(&one.id).await.unwrap().head_commit != link {
            assert!(std::time::Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert_eq!(f.pr_paths(&one.id).await.unwrap(), ["a", "ygg.yaml"]);
        assert!(f.read(&link, "ygg.yaml").await.unwrap().is_none());
        assert_eq!(id(f.list(&link).await.unwrap()), format!("120000:{old}"));
        // Our own next commit makes it a file again.
        let fix = vec![put("ygg.yaml", "format: 1\n")];
        let head = f.commit_to_pr(&one.id, &link, fix, "fix").await;
        if let Ok(head) = head {
            println!("after a fix: {}", id(f.list(&head).await.unwrap()));
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn both_sides_with_the_same_change_merge() {
    in_repo("same", |w| async move {
        let f = w.forge();
        let base = f
            .init(vec![put("a", "0\n"), put("gone", "x")], "init")
            .await
            .unwrap();
        let change = || vec![put("a", "1\n"), del("gone")];
        let one = f.open_pr(pr(&base, "one", change())).await.unwrap();
        let two = f.open_pr(pr(&base, "two", change())).await.unwrap();
        done(f.merge(&one, "one").await.unwrap());
        done(f.merge(&two, "two").await.unwrap());
        assert_eq!(f.list("main").await.unwrap().len(), 1);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn lines_that_git_could_mix_are_a_conflict() {
    in_repo("mix", |w| async move {
        let f = w.forge();
        let text = |first: &str, last: &str| {
            let middle = "same\n".repeat(20);
            format!("{first}\n{middle}{last}\n")
        };
        let base = f
            .init(vec![put("f", text("a", "z"))], "init")
            .await
            .unwrap();
        let one = f
            .open_pr(pr(&base, "one", vec![put("f", text("b", "z"))]))
            .await
            .unwrap();
        let two = f
            .open_pr(pr(&base, "two", vec![put("f", text("a", "y"))]))
            .await
            .unwrap();
        done(f.merge(&one, "one").await.unwrap());
        assert_eq!(f.merge(&two, "two").await.unwrap(), Merged::Conflict);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_conflict_that_only_the_server_sees() {
    in_repo("folder", |w| async move {
        let f = w.forge();
        let old = |i: usize| format!("old/{i}");
        let text = |i: usize| format!("the text of file {i}\n");
        let base = f
            .init((0..4).map(|i| put(&old(i), text(i))).collect(), "init")
            .await
            .unwrap();
        // Main moves a whole folder. The other side adds a file to the old
        // one. No path is in both, but Git does not decide where it belongs.
        let moved = (0..4)
            .flat_map(|i| [del(&old(i)), put(&format!("new/{i}"), text(i))])
            .collect();
        let one = f.open_pr(pr(&base, "one", moved)).await.unwrap();
        let two = f
            .open_pr(pr(&base, "two", vec![put("old/x", "added")]))
            .await
            .unwrap();
        let main = done(f.merge(&one, "one").await.unwrap());
        assert_eq!(f.merge(&two, "two").await.unwrap(), Merged::Conflict);
        assert_eq!(f.head().await.unwrap().as_ref(), Some(&main));
        assert_eq!(f.get_pr(&two.id).await.unwrap().state, PrState::Open);

        // A file where the other side needs a folder.
        let three = f
            .open_pr(pr(&main, "three", vec![put("x", "file")]))
            .await
            .unwrap();
        let four = f
            .open_pr(pr(&main, "four", vec![put("x/y", "in a folder")]))
            .await
            .unwrap();
        done(f.merge(&three, "three").await.unwrap());
        assert_eq!(f.merge(&four, "four").await.unwrap(), Merged::Conflict);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn every_path_and_every_byte_survives() {
    in_repo("bytes", |w| async move {
        let f = w.forge();
        let base = start(&f).await;
        let all: Vec<u8> = (0..=255).collect();
        let big = vec![7u8; 11 << 20];
        let files: Vec<(&str, Vec<u8>)> = vec![
            ("tree/決定/カード.jsonl", "テキスト\n".into()),
            ("tree/a b/100% #1 ?&+=.txt", b"odd".to_vec()),
            ("tree/%2e%2e/%41.txt", b"escaped".to_vec()),
            ("tree/بيانات.txt", "نص".into()),
            ("empty", vec![]),
            ("no-line-end\\back", b"a\r\nb".to_vec()),
            ("ab", b"plain".to_vec()),
            ("a\tb", b"with a tab".to_vec()),
            ("a\nb", b"with a line break".to_vec()),
            ("bytes.bin", all),
            ("big.bin", big),
        ];
        let p = f
            .open_pr(pr(
                &base,
                "odd",
                files.iter().map(|(p, b)| put(p, b)).collect(),
            ))
            .await
            .unwrap();
        for (path, bytes) in &files {
            let got = f.read(&p.head_commit, path).await.unwrap();
            assert!(got.as_ref() == Some(bytes), "{path}");
        }
        let mut names: Vec<&str> = files.iter().map(|(p, _)| *p).collect();
        names.sort();
        assert_eq!(f.pr_paths(&p.id).await.unwrap(), names);
        let listed = f.list("ygg/odd").await.unwrap();
        assert_eq!(listed.len(), files.len() + 1);
        assert!(names.iter().all(|n| listed.iter().any(|(p, _)| p == n)));

        // Change and delete them.
        let changes = files
            .iter()
            .map(|(p, b)| if b.len() < 5 { del(p) } else { put(p, "new") })
            .collect();
        let head = f
            .commit_to_pr(&p.id, &p.head_commit, changes, "again")
            .await
            .unwrap();
        for (path, bytes) in &files {
            let expected = (bytes.len() >= 5).then(|| b"new".to_vec());
            assert_eq!(f.read(&head, path).await.unwrap(), expected, "{path}");
        }
        for bad in ["../x", "/abs", "a//b", "a/.git/config", "", "a/./b", "a\0b"] {
            assert!(f.read(&head, bad).await.unwrap().is_none(), "{bad:?}");
            assert!(matches!(
                f.commit_to_pr(&p.id, &head, vec![put(bad, "x")], "bad")
                    .await,
                Err(Error::Invalid(_))
            ));
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn long_lists_are_complete() {
    in_repo("long", |w| async move {
        // The proxy makes the pages small: 100 tree entries, 2 of all else.
        let f = proxy(&w, "", "", false, None).await;
        let mut files: Vec<FileChange> = (0..250)
            .map(|i| {
                put(
                    &format!("tree/t/{:02x}/n-{i}/node.yaml", i % 256),
                    format!("id: {i}\n"),
                )
            })
            .collect();
        files.push(put("ygg.yaml", "format: 1\n"));
        let count = files.len();
        let base = f.init(files, "init").await.unwrap();
        let listed = f.list(&base).await.unwrap();
        assert_eq!(listed.len(), count);

        // A change of many folders.
        let changes: Vec<FileChange> = (0..60)
            .map(|i| {
                let path = format!("tree/t/{:02x}/n-{i}/node.yaml", i % 256);
                if i % 3 == 0 {
                    del(&path)
                } else {
                    put(&path, "new\n")
                }
            })
            .collect();
        let mut paths: Vec<String> = changes.iter().map(|c| c.path.clone()).collect();
        paths.sort();
        let p = f.open_pr(pr(&base, "many", changes)).await.unwrap();
        assert_eq!(f.pr_paths(&p.id).await.unwrap(), paths);
        done(f.merge(&p, "many").await.unwrap());
        assert_eq!(f.list("main").await.unwrap().len(), count - 20);

        // More open pull requests than one page.
        let main = f.head().await.unwrap().unwrap();
        let mut ids = Vec::new();
        for i in 0..5 {
            let change = vec![put(&format!("f-{i}"), "x")];
            let p = f.open_pr(pr(&main, &format!("p-{i}"), change)).await;
            ids.push(p.unwrap().id);
        }
        // More commits than one page: the first one names the author.
        for i in 0..3 {
            w.person_commits("ygg/p-0", &format!("g-{i}"), "x").await;
        }
        let theirs = f.get_pr(&ids[0]).await.unwrap().head_commit;
        let head = f
            .commit_to_pr(&ids[0], &theirs, vec![put("f-0", "y")], "fix")
            .await
            .unwrap();
        let c = w.get(&format!("/git/commits/{head}")).await;
        assert_eq!(c["commit"]["author"]["name"], "emp-123");
        let open: Vec<String> = f
            .open_prs()
            .await
            .unwrap()
            .into_iter()
            .map(|p| p.id)
            .collect();

        assert_eq!(open, ids);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn work_in_progress_titles_do_not_block_the_merge() {
    in_repo("wip", |w| async move {
        let f = w.forge();
        let base = start(&f).await;
        let mut new = pr(&base, "wip", vec![put("a", "1")]);
        new.title = "WIP: limits are only a draft".into();
        let p = f.open_pr(new).await.unwrap();
        assert_eq!(p.title, "\"WIP: limits are only a draft\"");
        done(f.merge(&p, "m").await.unwrap());
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pull_request_from_a_fork_never_touches_our_branches() {
    in_repo("fork", |w| async move {
        let f = w.forge();
        let base = start(&f).await;
        let ours = f
            .open_pr(pr(&base, "ours", vec![put("a", "1")]))
            .await
            .unwrap();
        let org = unique("org");
        let s = &w.server;
        s.ok(Method::POST, "orgs", json!({ "username": org })).await;
        s.ok(
            Method::POST,
            &w.path("/forks"),
            json!({ "organization": org }),
        )
        .await;
        // The branches of the fork are called like ours.
        let fork = World {
            server: Server {
                owner: org.clone(),
                ..s.clone()
            },
            repo: w.repo.clone(),
        };
        fork.person_commits("main", "b", "2").await;
        let v = s
            .ok(
                Method::POST,
                &w.path("/pulls"),
                json!({ "base": "main", "head": format!("{org}:main"), "title": "from a fork" }),
            )
            .await;
        let id = v["number"].to_string();
        let result = tokio::spawn(async move {
            let info = f.get_pr(&id).await.unwrap();
            assert_eq!(info.branch, format!("{org}/{}:main", w.repo));
            assert_eq!(info.base_commit, base);
            assert_eq!(f.pr_paths(&id).await.unwrap(), ["b"]);
            assert_eq!(
                f.read(&info.head_commit, "b").await.unwrap().as_deref(),
                Some(b"2".as_slice())
            );
            assert!(f.find_pr("main").await.unwrap().is_none());
            // Everyone who can read the repository can make a fork. The
            // merge bot must not work for them.
            let open = f.open_prs().await.unwrap();
            assert_eq!(open.len(), 1);
            assert_eq!(open[0].id, ours.id);
            assert!(matches!(
                f.commit_to_pr(&id, &info.head_commit, vec![put("c", "3")], "no")
                    .await,
                Err(Error::Denied(_))
            ));
            f.close(&id).await.unwrap();
            assert_eq!(f.get_pr(&id).await.unwrap().state, PrState::Closed);
            assert_eq!(w.branches().await, ["main", "ygg/ours"]);
            assert_eq!(f.get_pr(&ours.id).await.unwrap().state, PrState::Open);
        })
        .await;
        fork.server
            .ok(Method::DELETE, &fork.path(""), Value::Null)
            .await;
        fork.server
            .ok(
                Method::DELETE,
                &format!("orgs/{}", fork.server.owner),
                Value::Null,
            )
            .await;
        result.unwrap();
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pull_request_without_a_branch_never_touches_main() {
    in_repo("agit", |w| async move {
        let f = w.forge();
        let base = start(&f).await;
        // Everyone who can read the repository can push to `refs/for/main`.
        // The server makes a pull request from it, without a branch.
        let git = Person::start(&w).await;
        git.run(&["fetch", "-q", &git.url, "main"]);
        git.run(&["checkout", "-q", "FETCH_HEAD"]);
        git.commit("theirs");
        git.run(&["push", "-q", &git.url, "HEAD:refs/for/main/topic"]);

        assert!(f.open_prs().await.unwrap().is_empty());
        let open = w.get("/pulls?state=open").await;
        assert_eq!(open.as_array().unwrap().len(), 1);
        let id = open[0]["number"].to_string();
        let info = f.get_pr(&id).await.unwrap();
        assert_eq!(
            info.branch,
            format!("{}/{}:refs/pull/{id}/head", w.server.owner, w.repo)
        );
        assert_eq!(info.base_commit, base);
        assert_eq!(f.pr_paths(&id).await.unwrap(), ["theirs"]);
        let named = format!("{}/topic", w.server.login().await.to_lowercase());
        assert!(f.find_pr(&named).await.unwrap().is_none());
        // There is no branch to add a commit to. It must not go to main.
        assert!(matches!(
            f.commit_to_pr(&id, &info.head_commit, vec![put("ours", "2")], "fix")
                .await,
            Err(Error::Denied(_))
        ));
        assert_eq!(f.head().await.unwrap(), Some(base));
        let merged = f.merge(&info, "no branch").await;
        let merged = done(merged.unwrap());
        assert!(f.read(&merged, "theirs").await.unwrap().is_some());
        assert_eq!(w.branches().await, ["main"]);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn work_at_the_same_time_loses_nothing() {
    in_repo("parallel", |w| async move {
        let f = w.forge();
        // Several processes make the first commit.
        let work: Vec<_> = (0..4)
            .map(|i| {
                let f = w.forge();
                let files = vec![put("ygg.yaml", "format: 1\n")];
                tokio::spawn(async move { f.init(files, &format!("init {}", i % 2)).await })
            })
            .collect();
        let mut made = Vec::new();
        for r in work {
            match r.await.unwrap() {
                Ok(commit) => made.push(commit),
                Err(Error::Conflict(_)) => {}
                Err(e) => panic!("{e:?}"),
            }
        }
        let base = f.head().await.unwrap().unwrap();
        assert!(!made.is_empty());
        assert!(made.iter().all(|c| c == &base), "{made:?} {base}");
        // Two processes open the same change: one wins.
        let same = || {
            let (f, new) = (w.forge(), pr(&base, "same", vec![put("same", "1")]));
            async move { f.open_pr(new).await }
        };
        let (a, b) = tokio::join!(tokio::spawn(same()), tokio::spawn(same()));
        let (a, b) = (a.unwrap(), b.unwrap());
        let (won, lost) = if a.is_ok() { (a, b) } else { (b, a) };
        let first = won.unwrap().id;
        assert!(matches!(lost, Err(Error::Conflict(_))), "{lost:?}");
        assert_eq!(f.open_prs().await.unwrap().len(), 1);
        assert_eq!(f.pr_paths(&first).await.unwrap(), ["same"]);

        // Several processes merge at the same time.
        let mut all = vec![first];
        for i in 0..2 {
            let change = vec![put(&format!("f{i}"), "x")];
            let p = f.open_pr(pr(&base, &format!("p{i}"), change)).await;
            all.push(p.unwrap().id);
        }
        let work: Vec<_> = all
            .into_iter()
            .map(|id| {
                let f = w.forge();
                tokio::spawn(async move { f.merge(&f.get_pr(&id).await?, "together").await })
            })
            .collect();
        let mut commits = Vec::new();
        for r in work {
            commits.push(done(r.await.unwrap().unwrap()));
        }
        commits.sort();
        commits.dedup();
        assert_eq!(commits.len(), 3, "each merge is a commit of its own");
        assert_eq!(f.list("main").await.unwrap().len(), 4);
        assert_eq!(w.branches().await, ["main"]);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn one_strange_pull_request_does_not_hide_the_others() {
    in_repo("history", |w| async move {
        let f = w.forge();
        let base = start(&f).await;
        let odd = f
            .open_pr(pr(&base, "odd", vec![put("a", "1")]))
            .await
            .unwrap();
        let two = f
            .open_pr(pr(&base, "two", vec![put("b", "1")]))
            .await
            .unwrap();
        // A person replaces the branch with another history. The server
        // finds out in the background. Then there is no merge base.
        let git = Person::start(&w).await;
        git.commit("other");
        git.run(&["push", "-q", "-f", &git.url, "HEAD:refs/heads/ygg/odd"]);
        let deadline = std::time::Instant::now() + Duration::from_secs(60);
        let new_head = loop {
            match f.get_pr(&odd.id).await {
                Ok(now) if now.head_commit == odd.head_commit => {}
                Ok(now) => break now.head_commit,
                Err(_) => break git.run(&["rev-parse", "HEAD"]),
            }
            assert!(std::time::Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(200)).await;
        };
        // Gitea then has no merge base: an error. Forgejo keeps the old one:
        // the whole difference. Never an empty change, and never a merge.
        match f.pr_paths(&odd.id).await {
            Err(Error::Invalid(_)) => {}
            Ok(paths) => assert!(paths.contains(&"other".to_string()), "{paths:?}"),
            Err(e) => panic!("{e:?}"),
        }
        let old = f.merge(&odd, "odd").await;
        assert!(
            matches!(old, Err(Error::Invalid(_) | Error::Conflict(_))),
            "{old:?}"
        );
        let new = f.merge(&at(&odd, &new_head), "odd").await;
        assert!(
            matches!(new, Err(Error::Invalid(_)) | Ok(Merged::Conflict)),
            "{new:?}"
        );
        assert_eq!(f.head().await.unwrap().unwrap(), base);
        let ids: Vec<String> = f
            .open_prs()
            .await
            .unwrap()
            .into_iter()
            .map(|p| p.id)
            .collect();
        assert_eq!(ids, [odd.id.clone(), two.id]);
        f.close(&odd.id).await.unwrap();
        assert_eq!(f.get_pr(&odd.id).await.unwrap().state, PrState::Closed);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_branch_with_the_work_of_someone_else_stays() {
    in_repo("taken", |w| async move {
        let f = w.forge();
        let base = start(&f).await;
        let make = |name: &str| {
            let (w, body) = (
                w.clone(),
                json!({ "new_branch_name": name, "old_ref_name": base }),
            );
            async move { w.server.ok(Method::POST, &w.path("/branches"), body).await }
        };
        // Also a branch without a commit of its own: someone may work on it.
        make("ygg/new").await;
        make("ygg/theirs").await;
        w.person_commits("ygg/theirs", "b", "2").await;
        for name in ["new", "theirs", "theirs/more"] {
            assert!(matches!(
                f.open_pr(pr(&base, name, vec![put("a", "1")])).await,
                Err(Error::Conflict(_))
            ));
        }
        // Not possible names, and an empty title: trying again cannot help.
        for name in ["a..b", "a b", "x.lock"] {
            let r = f.open_pr(pr(&base, name, vec![put("a", "1")])).await;
            assert!(matches!(r, Err(Error::Invalid(_))), "{name}: {r:?}");
        }
        let mut new = pr(&base, "untitled", vec![put("a", "1")]);
        new.title = String::new();
        assert!(matches!(f.open_pr(new).await, Err(Error::Invalid(_))));

        // Someone else commits to the new branch before we do.
        let w2 = w.clone();
        let push: Hook = Arc::new(move || {
            let w = w2.clone();
            Box::pin(async move { w.person_commits("ygg/race", "a", "theirs").await })
        });
        let f = proxy(&w, "POST", "/contents", false, Some(push)).await;
        let r = f.open_pr(pr(&base, "race", vec![put("a", "ours")])).await;
        assert!(matches!(r, Err(Error::Invalid(_))), "{r:?}");
        assert_eq!(
            f.read("ygg/race", "a").await.unwrap().as_deref(),
            Some(b"theirs".as_slice())
        );
        assert_eq!(
            w.branches().await,
            ["main", "ygg/new", "ygg/race", "ygg/theirs"]
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_old_head_commit_after_the_merge_hides_no_file() {
    in_repo("old", |w| async move {
        let f = w.forge();
        let base = start(&f).await;
        let p = f
            .open_pr(pr(&base, "one", vec![put("a", "1")]))
            .await
            .unwrap();
        let head = f
            .commit_to_pr(&p.id, &p.head_commit, vec![put("b", "2")], "more")
            .await
            .unwrap();
        done(f.merge(&at(&p, &head), "one").await.unwrap());
        // The server copies the head commit in the background. When the
        // branch is gone before that, it shows the old one.
        let (new, old) = (head.clone(), p.head_commit.clone());
        let edit: Edit = Arc::new(move |path, body| {
            if path.contains("/pulls/") {
                String::from_utf8(body).unwrap().replace(&new, &old).into()
            } else {
                body
            }
        });
        let f = proxy_with(&w, "", "", false, None, Some(edit)).await;
        assert_eq!(f.get_pr(&p.id).await.unwrap().head_commit, head);
        assert_eq!(f.pr_paths(&p.id).await.unwrap(), ["a", "b"]);
        let found = f.find_pr("ygg/one").await.unwrap().unwrap();
        assert_eq!((found.head_commit, found.state), (head, PrState::Merged));
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_wrong_merge_base_hides_no_file() {
    in_repo("late", |w| async move {
        let f = w.forge();
        let base = start(&f).await;
        let p = f
            .open_pr(pr(&base, "one", vec![put("a", "1")]))
            .await
            .unwrap();
        let q = f
            .open_pr(pr(&base, "two", vec![put("z", "1")]))
            .await
            .unwrap();
        let mut heads = vec![p.head_commit.clone()];
        for (path, text) in [("b", "2"), ("c", "3")] {
            let last = heads.last().unwrap();
            let next = f.commit_to_pr(&p.id, last, vec![put(path, text)], "more");
            heads.push(next.await.unwrap());
        }
        let main = done(f.merge(&q, "two").await.unwrap());
        // The "update branch" button brings the main branch in.
        let path = w.path(&format!("/pulls/{}/update", p.id));
        w.server.ok(Method::POST, &path, Value::Null).await;
        heads.push(f.get_pr(&p.id).await.unwrap().head_commit);
        let next = f.commit_to_pr(&p.id, &heads[3], vec![put("d", "4")], "last");
        heads.push(next.await.unwrap());
        let seen = f.get_pr(&p.id).await.unwrap();
        done(f.merge(&seen, "one").await.unwrap());

        // The server looked for the merge base when the main branch had the
        // commits of the pull request already, or it has none.
        let says = |merge_base: &str| {
            let merge_base = json!(merge_base);
            let edit: Edit = Arc::new(move |path, body| {
                let Ok(mut v) = serde_json::from_slice::<Value>(&body) else {
                    return body;
                };
                if path.contains("/pulls/") {
                    v["merge_base"] = merge_base.clone();
                }
                serde_json::to_vec(&v).unwrap()
            });
            edit
        };
        for wrong in heads.iter().map(String::as_str).chain([""]) {
            let f = proxy_with(&w, "", "", false, None, Some(says(wrong))).await;
            let info = f.get_pr(&p.id).await.unwrap();
            assert_eq!(
                (info.base_commit, info.head_commit),
                (main.clone(), heads[4].clone())
            );
            assert_eq!(f.pr_paths(&p.id).await.unwrap(), ["a", "b", "c", "d"]);
        }
        // An older one is not wrong: the list can only get longer.
        let f = proxy_with(&w, "", "", false, None, Some(says(&base))).await;
        assert_eq!(f.pr_paths(&p.id).await.unwrap(), ["a", "b", "c", "d", "z"]);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_answer_that_is_not_from_the_forge_is_a_remote_error() {
    in_repo("strange", |w| async move {
        let f = w.forge();
        let base = start(&f).await;
        let page: Edit = Arc::new(|_, _| b"<html>Please log in</html>".to_vec());
        let strange = proxy_with(&w, "", "", false, None, Some(page)).await;
        assert!(matches!(strange.head().await, Err(Error::External(_))));
        // Only the answer to the commit is strange. The work is done.
        let page: Edit = Arc::new(|path, body| {
            if path.ends_with("/contents") {
                b"<html></html>".to_vec()
            } else {
                body
            }
        });
        let strange = proxy_with(&w, "", "", false, None, Some(page)).await;
        let p = strange
            .open_pr(pr(&base, "one", vec![put("a", "1")]))
            .await
            .unwrap();
        assert_eq!(f.pr_paths(&p.id).await.unwrap(), ["a"]);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn wrong_settings_and_unknown_things_give_clear_errors() {
    in_repo("errors", |w| async move {
        let f = w.forge();
        f.check_access().await.unwrap();
        assert_eq!(f.is_public().await.unwrap(), Some(false));
        w.server
            .ok(Method::PATCH, &w.path(""), json!({ "private": false }))
            .await;
        assert_eq!(f.is_public().await.unwrap(), Some(true));
        assert!(f.head().await.unwrap().is_none(), "an empty repository");
        let base = start(&f).await;
        let nowhere = "0123456789".repeat(4);

        assert!(matches!(
            f.read(&nowhere, "a").await,
            Err(Error::NotFound(_))
        ));
        assert!(matches!(
            f.read("no/branch", "a").await,
            Err(Error::NotFound(_))
        ));
        assert!(matches!(f.list(&nowhere).await, Err(Error::NotFound(_))));
        assert!(matches!(f.list("no/branch").await, Err(Error::NotFound(_))));
        assert!(matches!(
            f.open_pr(pr(&nowhere, "x", vec![put("a", "1")])).await,
            Err(Error::NotFound(_))
        ));
        assert!(matches!(
            f.open_pr(pr(&base, "x", vec![del("not-there")])).await,
            Err(Error::Invalid(_))
        ));
        // A file where a folder is needed: refused, and no branch stays.
        assert!(matches!(
            f.open_pr(pr(&base, "x", vec![put("ygg.yaml/a", "1")]))
                .await,
            Err(Error::Invalid(_))
        ));
        assert_eq!(w.branches().await, ["main"]);
        for id in ["77", "abc", "-1", "", "1/merge"] {
            assert!(
                matches!(f.get_pr(id).await, Err(Error::NotFound(_))),
                "{id:?}"
            );
            assert!(matches!(f.close(id).await, Err(Error::NotFound(_))));
            assert!(matches!(f.comment(id, "x").await, Err(Error::NotFound(_))));
            assert!(matches!(f.set_body(id, "x").await, Err(Error::NotFound(_))));
        }

        let mut c = w.server.config(&w.repo);
        c.branch = "trunk".into();
        assert!(matches!(
            w.server.forge(c).head().await,
            Err(Error::Invalid(_))
        ));
        let f = w.server.forge(w.server.config("no-such-repository"));
        assert!(matches!(f.head().await, Err(Error::NotFound(_))));
        assert!(matches!(f.check_access().await, Err(Error::NotFound(_))));
        let f = GiteaForge::connect(w.server.config(&w.repo), |_| Some("wrong".into())).unwrap();
        assert!(matches!(f.head().await, Err(Error::Denied(_))));
    })
    .await;
}

/// The account can write, but its token cannot. The repository shows only the
/// rights of the account.
#[tokio::test(flavor = "multi_thread")]
async fn a_token_with_too_few_rights_is_found_at_the_start() {
    let Some(server) = server().await else { return };
    let user = unique("user");
    let password = format!("{}-{}", unique("word"), std::process::id());
    let account = json!({
        "username": user, "password": password, "must_change_password": false,
        "email": format!("{user}@example.com"),
    });
    let (status, _) = server.call(Method::POST, "admin/users", account).await;
    if status == 403 && var("YGG_REQUIRE_INTEGRATION").as_deref() != Some("1") {
        println!("skipped: the token of the tests is not from an admin");
        return;
    }
    assert_eq!(status, 201);
    let s = server.clone();
    let name = user.clone();
    let result = tokio::spawn(async move {
        // Only the user can make tokens, with the password.
        let own = async |path: String, body: Value| -> Value {
            let r = s
                .http
                .post(format!("{}/api/v1/{path}", s.url))
                .basic_auth(&name, Some(&password))
                .json(&body);
            let r = r.send().await.unwrap();
            assert_eq!(r.status().as_u16(), 201, "{path}");
            serde_json::from_slice(&r.bytes().await.unwrap()).unwrap()
        };
        own("user/repos".into(), json!({ "name": "memory" })).await;
        for (scopes, missing) in [
            (&["read:repository"][..], Some("write:repository")),
            (&["read:user"], Some("read:repository")),
            (&["write:repository"], Some("write:issue")),
            (&["write:repository", "write:issue"], None),
            (&["all"], None),
        ] {
            let body = json!({ "name": scopes.join(" "), "scopes": scopes });
            let token = own(format!("users/{name}/tokens"), body).await;
            let limited = Server {
                token: token["sha1"].as_str().unwrap().into(),
                owner: name.clone(),
                ..s.clone()
            };
            let f = limited.forge(limited.config("memory"));
            match (f.check_access().await, missing) {
                (Ok(()), None) => {}
                (Err(Error::Denied(why)), Some(scope)) => {
                    assert!(why.contains(scope), "{scopes:?}: {why}")
                }
                (other, _) => panic!("{scopes:?}: {other:?}"),
            }
            // The check changes nothing.
            assert!(!scopes.contains(&"all") || f.head().await.unwrap().is_none());
        }
    })
    .await;
    let path = format!("admin/users/{user}?purge=true");
    let (status, _) = server.call(Method::DELETE, &path, Value::Null).await;
    result.unwrap();
    assert_eq!(status, 204, "the test user must be deleted");
}

/// A made-up server. `answer` gets the method and the path in the repository.
async fn made_up(
    answer: impl Fn(&str, &str) -> (u16, Value) + Clone + Send + Sync + 'static,
) -> GiteaForge {
    let app = axum::Router::new().fallback(move |request: Request| {
        let path = request.uri().path();
        let path = path.strip_prefix("/api/v1/repos/acme/memory").unwrap();
        let (status, body) = answer(request.method().as_str(), path);
        let answer = Response::builder().status(status);
        std::future::ready(answer.body(Body::from(body.to_string())).unwrap())
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = GiteaConfig {
        url: format!("http://{}", listener.local_addr().unwrap()),
        owner: "acme".into(),
        repo: "memory".into(),
        token_env: "T".into(),
        branch: "main".into(),
    };
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    GiteaForge::connect(config, |_| Some("x".into())).unwrap()
}

/// A real server gets into this state when a request ends between its commit
/// and its own notes about it (seen with Gitea 1.27 and `kill -9`).
#[tokio::test]
async fn a_first_commit_that_was_cut_off_is_explained() {
    let f = made_up(|method, path| match (method, path) {
        ("GET", "") => (200, json!({ "empty": true })),
        ("GET", "/git/refs/heads/main") => (200, json!([{ "ref": "refs/heads/main" }])),
        ("POST", "/contents") => (422, json!({ "message": "repository file already exists" })),
        _ => (404, json!({ "message": "not found" })),
    })
    .await;
    let e = f.init(vec![put("a", "1")], "first").await.unwrap_err();
    assert!(matches!(e, Error::Conflict(_)), "{e}");
    let e = e.to_string();
    assert!(
        e.contains("acme/memory was cut off") && e.contains("Delete the repository"),
        "{e}"
    );
}

/// Under load Gitea 1.27 says only this when another push was faster.
#[tokio::test]
async fn a_push_that_is_refused_without_a_reason_was_too_late_or_is_forbidden() {
    let (old, new) = ("a".repeat(40), "b".repeat(40));
    let silent = "push is rejected";
    // What the server says, what the branch has then, and what that means.
    let table = [
        (silent, &new, "conflict"),
        ("", &new, "conflict"),
        (silent, &old, "denied"),
        ("", &old, "denied"),
        ("no permission to write", &new, "denied"),
    ];
    for (why, tip, expected) in table {
        let (head, now) = (old.clone(), tip.clone());
        let f = made_up(move |method, path| match (method, path) {
            ("GET", "/pulls/1") => {
                let side =
                    |name: &str| json!({ "label": name, "ref": name, "sha": head, "repo_id": 1 });
                let pull = json!({ "number": 1, "title": "One", "state": "open", "merge_base": head, "base": side("main"), "head": side("ygg/one") });
                (200, pull)
            }
            ("GET", "/pulls/1/commits") => (200, json!([])),
            ("GET", "/branches/ygg/one") => (200, json!({ "commit": { "id": now } })),
            ("GET", path) if path.starts_with("/git/commits/") => {
                let text = json!({ "message": "theirs", "author": null });
                (200, json!({ "sha": now, "commit": text, "parents": [] }))
            }
            ("POST", "/contents") => (403, json!({ "message": why })),
            _ => (404, json!({ "message": "not found" })),
        })
        .await;
        let sent = f.commit_to_pr("1", &old, vec![put("a", "1")], "ours").await;
        let got = match sent {
            Err(Error::Conflict(_)) => "conflict",
            Err(Error::Denied(_)) => "denied",
            other => panic!("{why:?}: {other:?}"),
        };
        assert_eq!(got, expected, "{why:?}, the branch has {tip}");
    }
}

type Hook = Arc<dyn Fn() -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;

/// Changes an answer: gets the path of the request and the body.
type Edit = Arc<dyn Fn(&str, Vec<u8>) -> Vec<u8> + Send + Sync>;

async fn proxy(w: &World, method: &str, end: &str, lose: bool, before: Option<Hook>) -> GiteaForge {
    proxy_with(w, method, end, lose, before, None).await
}

/// A proxy in front of the server. For the first request that matches
/// `method` and the end of the path it runs `before`, and when `lose` is
/// set, it forwards the request but answers "bad gateway". It also makes the
/// pages of all lists small. `edit` changes all answers.
async fn proxy_with(
    w: &World,
    method: &str,
    end: &str,
    lose: bool,
    before: Option<Hook>,
    edit: Option<Edit>,
) -> GiteaForge {
    let (server, method, end) = (w.server.clone(), method.to_string(), end.to_string());
    let hits = Arc::new(AtomicUsize::new(0));
    let app = axum::Router::new().fallback(move |request: Request| {
        let (server, before, hits) = (server.clone(), before.clone(), hits.clone());
        let edit = edit.clone();
        let hit = request.method().as_str() == method && request.uri().path().ends_with(&end);
        async move {
            let first = hit && hits.fetch_add(1, Ordering::SeqCst) == 0;
            if let (true, Some(hook)) = (first, before) {
                hook().await;
            }
            let (parts, body) = request.into_parts();
            // A server can have smaller pages than we ask for.
            let uri = parts
                .uri
                .to_string()
                .replace("limit=50", "limit=2")
                .replace("per_page=1000", "per_page=100");
            let answer = server
                .http
                .request(parts.method, format!("{}{uri}", server.url))
                .headers(parts.headers)
                .body(to_bytes(body, usize::MAX).await.unwrap())
                .send()
                .await
                .unwrap();
            let status = if first && lose {
                assert!(answer.status().is_success(), "{}", answer.status());
                StatusCode::BAD_GATEWAY
            } else {
                answer.status()
            };
            let mut body = answer.bytes().await.unwrap().to_vec();
            if let Some(edit) = edit {
                body = edit(parts.uri.path(), body);
            }
            Response::builder()
                .status(status)
                .body(Body::from(body))
                .unwrap()
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let mut config = w.server.config(&w.repo);
    config.url = format!("http://{addr}");
    w.server.forge(config)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lost_answer_does_not_break_or_repeat_the_work() {
    in_repo("lost", |w| async move {
        let f = proxy(&w, "POST", "/contents", true, None).await;
        let base = start(&f).await;
        assert_eq!(f.head().await.unwrap().as_ref(), Some(&base));

        // An empty branch does not show who made it: another name is needed.
        let f = proxy(&w, "POST", "/branches", true, None).await;
        let r = f.open_pr(pr(&base, "zero", vec![put("z", "0")])).await;
        assert!(matches!(r, Err(Error::Conflict(_))), "{r:?}");
        assert!(f.find_pr("ygg/zero").await.unwrap().is_none());

        let f = proxy(&w, "POST", "/contents", true, None).await;
        let p: PrInfo = f
            .open_pr(pr(&base, "one", vec![put("a", "1")]))
            .await
            .unwrap();
        let f = proxy(&w, "POST", "/contents", true, None).await;
        let head = f
            .commit_to_pr(&p.id, &p.head_commit, vec![put("b", "2")], "second")
            .await
            .unwrap();
        // The list of the pull request follows a push with a delay.
        let commits = w.get(&format!("/commits?sha={head}&not={base}")).await;
        assert_eq!(commits.as_array().unwrap().len(), 2);
        assert_eq!(commits[0]["sha"], head.as_str());

        let f = proxy(&w, "POST", "/pulls", true, None).await;
        let q = f
            .open_pr(pr(&base, "two", vec![put("c", "3")]))
            .await
            .unwrap();
        assert_eq!(f.open_prs().await.unwrap().len(), 2);

        let f = proxy(&w, "POST", "/merge", true, None).await;
        let merged = done(f.merge(&at(&p, &head), "one").await.unwrap());
        assert_eq!(f.head().await.unwrap(), Some(merged));
        done(f.merge(&q, "two").await.unwrap());
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pull_request_that_may_be_there_keeps_its_branch() {
    in_repo("maybe", |w| async move {
        let base = start(&w.forge()).await;
        // The server makes the pull request, but no answer comes back, and then
        // nobody can look for it. The server closes a pull request whose branch
        // is deleted.
        let sent = Arc::new(AtomicUsize::new(0));
        let (s, t) = (sent.clone(), sent.clone());
        let before: Hook = Arc::new(move || {
            s.fetch_add(1, Ordering::SeqCst);
            Box::pin(async {})
        });
        let edit: Edit = Arc::new(move |path, body| {
            let hide = path.contains("/pulls/main/") && t.load(Ordering::SeqCst) > 0;
            if hide { b"away".to_vec() } else { body }
        });
        let f = proxy_with(&w, "POST", "/pulls", true, Some(before), Some(edit)).await;
        let failed = f.open_pr(pr(&base, "one", vec![put("a", "1")])).await;
        assert!(failed.is_err_and(|e| e.is_retryable()));
        assert_eq!(w.branches().await, ["main", "ygg/one"]);
        let found = w.forge().find_pr("ygg/one").await.unwrap().unwrap();
        assert_eq!(found.state, PrState::Open);
        assert_eq!(w.forge().pr_paths(&found.id).await.unwrap(), ["a"]);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_commit_that_the_caller_has_not_seen_does_not_merge() {
    in_repo("unseen", |w| async move {
        let f = w.forge();
        let base = start(&f).await;
        let p = f
            .open_pr(pr(&base, "one", vec![put("a", "1")]))
            .await
            .unwrap();
        // Someone pushes while the change is in review.
        w.person_commits("ygg/one", "sneaky", "x").await;
        assert_eq!(f.pr_paths(&p.id).await.unwrap(), ["a", "sneaky"]);
        assert!(matches!(f.merge(&p, "one").await, Err(Error::Conflict(_))));
        let fix = || vec![put("b", "2")];
        assert!(matches!(
            f.commit_to_pr(&p.id, &p.head_commit, fix(), "fix").await,
            Err(Error::Conflict(_))
        ));
        assert_eq!(f.head().await.unwrap().as_ref(), Some(&base));
        // The answer is the same when the caller has seen the new commit, but
        // has reviewed the old one.
        let theirs = f.get_pr(&p.id).await.unwrap().head_commit;
        assert_ne!(theirs, p.head_commit);
        assert!(matches!(f.merge(&p, "one").await, Err(Error::Conflict(_))));
        let ours = f.commit_to_pr(&p.id, &theirs, fix(), "fix").await.unwrap();

        // Someone pushes right before our commit. Both commits are there,
        // but the caller must look again.
        let w2 = w.clone();
        let push: Hook = Arc::new(move || {
            let w = w2.clone();
            Box::pin(async move { w.person_commits("ygg/one", "late", "x").await })
        });
        let f = proxy(&w, "POST", "/contents", false, Some(push)).await;
        assert!(matches!(
            f.commit_to_pr(&p.id, &ours, vec![put("c", "3")], "more")
                .await,
            Err(Error::Conflict(_))
        ));
        assert!(matches!(
            f.merge(&at(&p, &ours), "one").await,
            Err(Error::Conflict(_))
        ));
        let now = f.get_pr(&p.id).await.unwrap().head_commit;
        let paths = f.pr_paths(&p.id).await.unwrap();
        assert_eq!(paths, ["a", "b", "c", "late", "sneaky"]);
        done(f.merge(&at(&p, &now), "one").await.unwrap());
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn changes_during_a_merge_are_seen() {
    in_repo("race", |w| async move {
        let f = w.forge();
        let base = start(&f).await;
        let open = |name: &'static str, path: &'static str| {
            let (f, base) = (f.clone(), base.clone());
            async move {
                f.open_pr(pr(&base, name, vec![put(path, name)]))
                    .await
                    .unwrap()
            }
        };

        // Someone pushes to the branch after our last look at it.
        let one = open("one", "a").await;
        let w2 = w.clone();
        let push: Hook = Arc::new(move || {
            let w = w2.clone();
            Box::pin(async move { w.person_commits("ygg/one", "sneaky", "x").await })
        });
        let p = proxy(&w, "POST", "/merge", false, Some(push)).await;
        assert!(matches!(
            p.merge(&one, "one").await,
            Err(Error::Conflict(_))
        ));
        assert_eq!(
            f.head().await.unwrap().as_ref(),
            Some(&base),
            "nothing is merged"
        );

        // The main branch moves at the last moment: another file.
        let two = open("two", "b").await;
        let w2 = w.clone();
        let push: Hook = Arc::new(move || {
            let w = w2.clone();
            Box::pin(async move { w.person_commits("main", "other", "x").await })
        });
        let p = proxy(&w, "POST", "/merge", false, Some(push)).await;
        let main = done(p.merge(&two, "two").await.unwrap());
        assert!(f.read(&main, "other").await.unwrap().is_some());
        assert!(f.read(&main, "b").await.unwrap().is_some());

        // And the same file.
        let three = open("three", "c").await;
        let w2 = w.clone();
        let push: Hook = Arc::new(move || {
            let w = w2.clone();
            Box::pin(async move { w.person_commits("main", "c", "x").await })
        });
        let p = proxy(&w, "POST", "/merge", false, Some(push)).await;
        assert_eq!(p.merge(&three, "three").await.unwrap(), Merged::Conflict);
        assert_eq!(
            f.read("main", "c").await.unwrap().as_deref(),
            Some(b"x".as_slice())
        );
    })
    .await;
}

#[test]
fn the_config_is_strict() {
    let parse = serde_json::from_value::<GiteaConfig>;
    let good = json!({
        "url": "https://git.example.com", "owner": "acme", "repo": "tree", "token_env": "FORGE_TOKEN",
    });
    let c = parse(good.clone()).unwrap();
    assert_eq!(c.branch, "main");
    let mut extra = good.clone();
    extra["token"] = json!("never in a file");
    assert!(parse(extra).is_err());
    let Err(e) = GiteaForge::connect(c, |_| None) else {
        panic!("a token is needed")
    };
    assert!(e.to_string().contains("FORGE_TOKEN"), "{e}");
}
