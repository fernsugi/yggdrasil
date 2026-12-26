//! [`GitHubForge`] against a mock server. See `mock.rs` for what that proves.

mod mock;

use mock::Hub;
use serde_json::json;
use std::sync::Arc;
use ygg_core::Error;
use ygg_core::ports::{Forge, Merged, NewPr, PrInfo, PrState};
use ygg_core::repo::{FileChange, is_file};
use ygg_forge::{GitHubConfig, GitHubForge, testkit};
use ygg_http::reqwest::Method;

fn config(hub: &Hub) -> GitHubConfig {
    GitHubConfig {
        api_url: hub.url.clone(),
        owner: "acme".into(),
        repo: "tree".into(),
        token_env: "FORGE_TOKEN".into(),
        branch: "main".into(),
    }
}

fn connect(hub: &Hub, config: GitHubConfig) -> Arc<GitHubForge> {
    let env = |name: &str| (name == "FORGE_TOKEN").then(|| hub.token.clone());
    Arc::new(GitHubForge::connect(config, env).unwrap())
}

async fn empty() -> (Arc<Hub>, Arc<GitHubForge>) {
    let hub = Hub::start().await;
    let forge = connect(&hub, config(&hub));
    (hub, forge)
}

/// A repository with a first commit.
async fn started() -> (Arc<Hub>, Arc<GitHubForge>, String) {
    let (hub, f) = empty().await;
    let base = f
        .init(vec![put("ygg.yaml", "format: 1\n")], "init")
        .await
        .unwrap();
    (hub, f, base)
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

async fn open(f: &GitHubForge, base: &str, name: &str, changes: Vec<FileChange>) -> PrInfo {
    f.open_pr(pr(base, name, changes)).await.unwrap()
}

/// What a caller knows who has looked at another commit of the branch.
fn at(p: &PrInfo, head: &str) -> PrInfo {
    PrInfo {
        head_commit: head.into(),
        ..p.clone()
    }
}

fn done(m: Merged) -> String {
    match m {
        Merged::Done(commit) => commit,
        Merged::Conflict => panic!("the merge must work"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn github_passes_the_forge_suite() {
    let (hub, f) = empty().await;
    testkit::run_all(f.clone(), "t1").await;
    // Again, in a repository that is not empty.
    testkit::run_all(f, "t2").await;
    assert_eq!(
        hub.with(|r| r.branches()),
        ["main"],
        "finished branches are deleted"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_suite_passes_when_github_is_slow_and_trees_are_cut() {
    let (hub, f) = empty().await;
    hub.with(|r| {
        r.tree_limit = 6;
        r.checking = 2;
        r.stale_heads = 20;
    });
    testkit::run_all(f, "t1").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_first_commit_has_no_trace_of_its_preparation() {
    let (hub, f, first) = started().await;
    assert_eq!(f.head().await.unwrap().as_ref(), Some(&first));
    let files: Vec<String> = f
        .list("main")
        .await
        .unwrap()
        .into_iter()
        .map(|p| p.0)
        .collect();
    assert_eq!(files, ["ygg.yaml"]);
    hub.with(|r| r.person_commits("main", "x", "y"));
    assert_ne!(f.head().await.unwrap(), Some(first));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_first_commit_that_stopped_half_way_can_run_again() {
    let (hub, f) = empty().await;
    let files = || vec![put("ygg.yaml", "format: 1\n"), put("b", "2")];
    hub.refuse(Method::POST, "/git/commits", 403, "no");
    assert!(matches!(
        f.init(files(), "init").await,
        Err(Error::Denied(_))
    ));
    assert!(hub.with(|r| r.tip("main")).is_some());
    // A new process: the repository still counts as empty.
    let f = connect(&hub, config(&hub));
    assert!(f.head().await.unwrap().is_none());
    let first = f.init(files(), "init").await.unwrap();
    assert_eq!(f.head().await.unwrap(), Some(first));
    assert_eq!(f.list("main").await.unwrap().len(), 2);
    assert!(matches!(
        f.init(files(), "again").await,
        Err(Error::Conflict(_))
    ));

    // Someone else is faster: their commit stays.
    let (hub, f) = empty().await;
    hub.before(Method::POST, "/git/commits", |r| {
        r.person_commits("main", "theirs", "x");
    });
    assert!(matches!(
        f.init(files(), "init").await,
        Err(Error::Conflict(_))
    ));
    assert!(f.read("main", "theirs").await.unwrap().is_some());
}

#[tokio::test(flavor = "multi_thread")]
async fn commits_carry_the_identity_and_the_message() {
    let (hub, f, base) = started().await;
    let p = open(&f, &base, "who", vec![put("a.txt", "1\n")]).await;
    assert_eq!(
        p.url.as_deref(),
        Some("https://github.example.com/acme/tree/pull/1")
    );
    hub.with(|r| r.person_commits("ygg/who", "b.txt", "by hand\n"));
    let theirs = f.get_pr(&p.id).await.unwrap().head_commit;
    let head = f
        .commit_to_pr(&p.id, &theirs, vec![put("a.txt", "2\n")], "fix it")
        .await
        .unwrap();
    f.set_body(&p.id, "the new text").await.unwrap();
    f.comment(&p.id, "looks good").await.unwrap();
    let merged = done(
        f.merge(&at(&p, &head), "Merge 1: who\n\nLevel low.\n\nBy: x.")
            .await
            .unwrap(),
    );

    let show = |id: &str| hub.with(|r| r.commit(id));
    for (id, message) in [(&p.head_commit, "who\n\nthe reason"), (&head, "fix it")] {
        let c = show(id);
        assert_eq!(c["author"]["name"], "emp-123");
        assert_eq!(c["author"]["email"], "emp-123@yggdrasil.invalid");
        assert_eq!(c["committer"]["name"], "yggdrasil");
        assert_eq!(c["message"], message);
    }
    let c = show(&merged);
    assert_eq!(c["message"], "Merge 1: who\n\nLevel low.\n\nBy: x.");
    assert_eq!(c["parents"], json!([{ "sha": base }, { "sha": head }]));
    hub.with(|r| {
        assert_eq!(r.pulls[0].body, "the new text");
        assert_eq!(r.pulls[0].comments, ["looks good"]);
    });
}

#[tokio::test(flavor = "multi_thread")]
async fn a_finished_pull_request_keeps_its_base_and_paths() {
    let (hub, f, base) = started().await;
    let one = open(&f, &base, "one", vec![put("one.txt", "1")]).await;
    let two = open(
        &f,
        &base,
        "two",
        vec![put("two.txt", "2"), del("no-such-file")],
    )
    .await;
    let three = open(&f, &base, "three", vec![put("three.txt", "3")]).await;
    done(f.merge(&one, "one").await.unwrap());
    done(f.merge(&two, "two").await.unwrap());
    f.close(&three.id).await.unwrap();
    hub.with(|r| r.person_commits("main", "later", "x"));
    // Also for a process that did not see the merge.
    for f in [f, connect(&hub, config(&hub))] {
        for (p, path) in [(&one, "one.txt"), (&two, "two.txt"), (&three, "three.txt")] {
            let info = f.get_pr(&p.id).await.unwrap();
            assert_eq!(
                (info.base_commit, info.head_commit),
                (base.clone(), p.head_commit.clone())
            );
            assert_eq!(f.pr_paths(&p.id).await.unwrap(), [path]);
        }
        // The name is used up, although the branch is gone.
        assert!(matches!(
            f.open_pr(pr(&base, "two", vec![put("x", "y")])).await,
            Err(Error::Conflict(_))
        ));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_branch_that_took_in_the_main_branch_shows_only_its_own_files() {
    let (hub, f, base) = started().await;
    let one = open(&f, &base, "one", vec![put("one.txt", "1")]).await;
    let two = open(&f, &base, "two", vec![put("two.txt", "2")]).await;
    let main = done(f.merge(&one, "one").await.unwrap());
    hub.with(|r| r.person_updates("ygg/two"));
    let info = f.get_pr(&two.id).await.unwrap();
    assert_eq!(info.base_commit, main);
    assert_eq!(f.pr_paths(&two.id).await.unwrap(), ["two.txt"]);
    done(f.merge(&info, "two").await.unwrap());
}

/// A person can merge other branches into their own one. Then the two can have
/// several commits where they parted, and Git uses all of them for the merge.
/// The list of changed files starts at one of them.
#[tokio::test(flavor = "multi_thread")]
async fn a_branch_with_a_crossed_history_brings_in_nothing_unseen() {
    const RULES: &str = "config/levels.yaml";
    let (hub, f) = empty().await;
    let files = vec![put(RULES, "good\n"), put("a", "1\n")];
    let base = f.init(files, "init").await.unwrap();
    let (text, good, first) = hub.with(|r| {
        let bad = r.person_makes(1, &[&base], RULES, "bad\n");
        let good = r.person_makes(2, &[&bad], RULES, "good\n");
        let text = r.person_makes(3, &[&bad], "a", "2\n");
        let first = r.person_makes(4, &[&text, &good], RULES, "good\n");
        let first = r.person_opens("first", &first).to_string();
        (text, good, first)
    });
    let seen = f.get_pr(&first).await.unwrap();
    assert_eq!(f.pr_paths(&first).await.unwrap(), ["a"]);
    let main = done(f.merge(&seen, "first").await.unwrap());

    // The files of one parent, where the bad rules still are.
    let second = hub.with(|r| {
        let second = r.person_makes(5, &[&text, &good], "b", "1\n");
        r.person_opens("second", &second).to_string()
    });
    let seen = f.get_pr(&second).await.unwrap();
    assert_eq!(seen.base_commit, text);
    assert_eq!(f.pr_paths(&second).await.unwrap(), ["b"]);
    // Git would merge it, and the rules would be bad.
    assert_eq!(f.merge(&seen, "second").await.unwrap(), Merged::Conflict);
    assert_eq!(f.head().await.unwrap(), Some(main));
}

/// A branch can set back what the branch below it changed. Before that one is
/// merged, nobody sees it.
#[tokio::test(flavor = "multi_thread")]
async fn a_file_that_a_branch_sets_back_is_seen_before_the_merge() {
    let (hub, f) = empty().await;
    let files = vec![put("f", "old\n"), put("g", "old\n")];
    let base = f.init(files, "init").await.unwrap();
    let one = open(&f, &base, "one", vec![put("f", "new\n")]).await;
    let two = hub.with(|r| {
        let back = r.person_makes(1, &[&one.head_commit], "f", "old\n");
        let more = r.person_makes(2, &[&back], "g", "new\n");
        r.person_opens("two", &more).to_string()
    });
    let seen = f.get_pr(&two).await.unwrap();
    assert_eq!(seen.base_commit, base);
    assert_eq!(f.pr_paths(&two).await.unwrap(), ["g"]);
    let main = done(f.merge(&one, "one").await.unwrap());
    let late = f.merge(&seen, "two").await;
    assert!(matches!(late, Err(Error::Conflict(_))), "{late:?}");
    assert_eq!(f.head().await.unwrap(), Some(main));

    let seen = f.get_pr(&two).await.unwrap();
    assert_eq!(seen.base_commit, one.head_commit);
    assert_eq!(f.pr_paths(&two).await.unwrap(), ["f", "g"]);
    let main = done(f.merge(&seen, "two").await.unwrap());
    let read = f.read(&main, "f").await.unwrap();
    assert_eq!(read.as_deref(), Some(b"old\n".as_slice()));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_long_branch_merges_as_it_is() {
    let (hub, f, base) = started().await;
    let long = hub.with(|r| {
        let mut tip = base.clone();
        for n in 0..230 {
            tip = r.person_makes(n, &[&tip], "a", &format!("{n}\n"));
        }
        r.person_opens("long", &tip).to_string()
    });
    let one = open(&f, &base, "one", vec![put("b", "1")]).await;
    done(f.merge(&one, "one").await.unwrap());
    let seen = f.get_pr(&long).await.unwrap();
    assert_eq!(seen.base_commit, base);
    done(f.merge(&seen, "long").await.unwrap());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_that_becomes_a_link_is_a_change() {
    let (hub, f, base) = started().await;
    let p = open(&f, &base, "one", vec![put("a", "1")]).await;
    hub.with(|r| r.person_links("ygg/one", "ygg.yaml"));
    assert_eq!(f.pr_paths(&p.id).await.unwrap(), ["a", "ygg.yaml"]);
    let head = f.get_pr(&p.id).await.unwrap().head_commit;
    let id = |files: Vec<(String, String)>| files.into_iter().find(|f| f.0 == "ygg.yaml");
    let id = |files| id(files).unwrap().1;
    let (old, new) = (
        id(f.list(&base).await.unwrap()),
        id(f.list(&head).await.unwrap()),
    );
    assert!(is_file(&old) && !is_file(&new));
    assert_eq!(new, format!("120000:{old}"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_moved_file_shows_both_paths() {
    let (hub, f, base) = started().await;
    let p = open(&f, &base, "move", vec![put("a", "some text\n")]).await;
    hub.with(|r| r.person_moves("ygg/move", "ygg.yaml", "other.yaml"));
    assert_eq!(
        f.pr_paths(&p.id).await.unwrap(),
        ["a", "other.yaml", "ygg.yaml"]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn only_new_files_on_both_sides_merge() {
    let (_hub, f) = empty().await;
    let text = |first: &str, last: &str| format!("{first}\n{}{last}\n", "same\n".repeat(20));
    let base = f
        .init(vec![put("f", text("a", "z")), put("gone", "x")], "init")
        .await
        .unwrap();
    // The same change on both sides.
    let same = || vec![put("new", "1\n"), del("gone")];
    let one = open(&f, &base, "one", same()).await;
    let two = open(&f, &base, "two", same()).await;
    done(f.merge(&one, "one").await.unwrap());
    done(f.merge(&two, "two").await.unwrap());
    // Git could mix these lines, but nobody has reviewed the result.
    let three = open(&f, &base, "three", vec![put("f", text("b", "z"))]).await;
    let four = open(&f, &base, "four", vec![put("f", text("a", "y"))]).await;
    done(f.merge(&three, "three").await.unwrap());
    assert_eq!(f.merge(&four, "four").await.unwrap(), Merged::Conflict);
    // A file where the other side needs a folder.
    let five = open(&f, &base, "five", vec![put("x", "file")]).await;
    let six = open(&f, &base, "six", vec![put("x/y", "in a folder")]).await;
    let main = done(f.merge(&five, "five").await.unwrap());
    assert_eq!(f.merge(&six, "six").await.unwrap(), Merged::Conflict);
    assert_eq!(f.head().await.unwrap(), Some(main));
    assert_eq!(f.get_pr(&six.id).await.unwrap().state, PrState::Open);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_conflict_that_only_the_server_sees() {
    let (hub, f) = empty().await;
    let old = |i: usize| format!("old/{i}");
    let text = |i: usize| format!("the text of file {i}\n");
    let base = f
        .init((0..4).map(|i| put(&old(i), text(i))).collect(), "init")
        .await
        .unwrap();
    // Main moves a whole folder. The other side adds a file to the old one.
    let moved = (0..4)
        .flat_map(|i| [del(&old(i)), put(&format!("new/{i}"), text(i))])
        .collect();
    let one = open(&f, &base, "one", moved).await;
    let two = open(&f, &base, "two", vec![put("old/x", "added")]).await;
    done(f.merge(&one, "one").await.unwrap());
    // GitHub needs a moment to find out.
    hub.with(|r| r.checking = 1);
    assert_eq!(f.merge(&two, "two").await.unwrap(), Merged::Conflict);
    assert_eq!(f.get_pr(&two.id).await.unwrap().state, PrState::Open);
}

#[tokio::test(flavor = "multi_thread")]
async fn every_path_and_every_byte_survives() {
    let (hub, f, base) = started().await;
    let all: Vec<u8> = (0..=255).collect();
    let files: Vec<(&str, Vec<u8>)> = vec![
        ("tree/決定/カード.jsonl", "テキスト\n".into()),
        ("tree/a b/100% #1 ?&+=.txt", b"odd".to_vec()),
        ("tree/%2e%2e/%41.txt", b"escaped".to_vec()),
        ("empty", vec![]),
        ("no-line-end\\back", b"a\r\nb".to_vec()),
        ("ab", b"plain".to_vec()),
        ("a\tb", b"with a tab".to_vec()),
        ("a\nb", b"with a line break".to_vec()),
        ("bytes.bin", all),
        ("nul.txt", b"a\0b".to_vec()),
        // Above 1 MB, GitHub does not send the content with the file.
        ("big.txt", "決".repeat(500_000).into()),
        ("big.bin", vec![0xff; 3 << 20]),
    ];
    let p = open(
        &f,
        &base,
        "odd",
        files.iter().map(|(p, b)| put(p, b)).collect(),
    )
    .await;
    for (path, bytes) in &files {
        let got = f.read(&p.head_commit, path).await.unwrap();
        assert!(got.as_ref() == Some(bytes), "{path}");
    }
    let mut names: Vec<&str> = files.iter().map(|(p, _)| *p).collect();
    names.sort();
    assert_eq!(f.pr_paths(&p.id).await.unwrap(), names);
    assert_eq!(f.list("ygg/odd").await.unwrap().len(), files.len() + 1);
    for bad in ["../x", "/abs", "a//b", "a/.git/config", "", "a/./b", "a\0b"] {
        assert!(f.read("main", bad).await.unwrap().is_none(), "{bad:?}");
        assert!(matches!(
            f.commit_to_pr(&p.id, &p.head_commit, vec![put(bad, "x")], "bad")
                .await,
            Err(Error::Invalid(_))
        ));
    }
    drop(hub);
}

#[tokio::test(flavor = "multi_thread")]
async fn long_lists_are_complete() {
    let (hub, f) = empty().await;
    // More files than one "make a tree" request, and a tree that GitHub cuts.
    let name = |i: usize| format!("tree/t/{:02x}/n-{i}/node.yaml", i % 16);
    let files: Vec<FileChange> = (0..520)
        .map(|i| put(&name(i), format!("id: {i}\n")))
        .collect();
    let base = f.init(files, "init").await.unwrap();
    let full = f.list(&base).await.unwrap();
    assert_eq!(full.len(), 520);
    hub.with(|r| r.tree_limit = 60);
    let mut cut = f.list(&base).await.unwrap();
    cut.sort();
    let mut sorted = full.clone();
    sorted.sort();
    assert_eq!(cut, sorted);
    // One folder that is too big even alone: an error, not a short list.
    hub.with(|r| r.tree_limit = 10);
    assert!(matches!(f.list(&base).await, Err(Error::External(_))));
    hub.with(|r| r.tree_limit = 100_000);

    // More changed files than GitHub shows in a comparison (300).
    let changes: Vec<FileChange> = (0..320)
        .map(|i| {
            if i % 5 == 0 {
                del(&name(i))
            } else {
                put(&name(i), "new\n")
            }
        })
        .collect();
    let mut paths: Vec<String> = changes.iter().map(|c| c.path.clone()).collect();
    paths.sort();
    let p = open(&f, &base, "many", changes).await;
    assert_eq!(f.pr_paths(&p.id).await.unwrap(), paths);
    done(f.merge(&p, "many").await.unwrap());
    assert_eq!(f.list("main").await.unwrap().len(), 520 - 64);

    // More open pull requests than one page (100).
    hub.with(|r| {
        for i in 0..105 {
            r.person_pull(&format!("b-{i}"), "x");
        }
    });
    let open: Vec<String> = f
        .open_prs()
        .await
        .unwrap()
        .into_iter()
        .map(|p| p.id)
        .collect();
    let expected: Vec<String> = (2..=106).map(|n| n.to_string()).collect();
    assert_eq!(open, expected);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pull_request_from_a_fork_never_touches_our_branches() {
    let (hub, f, base) = started().await;
    let ours = open(&f, &base, "ours", vec![put("a", "1")]).await;
    let (id, twin) = hub.with(|r| (r.fork_pull("main", "b"), r.fork_pull("ygg/ours", "c")));
    let (id, twin) = (id.to_string(), twin.to_string());
    // Everyone who can read the repository can make a fork. The merge bot must
    // not work for them.
    let listed = f.open_prs().await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].id, ours.id);
    let info = f.get_pr(&id).await.unwrap();
    assert_eq!(info.branch, "someone/tree:main");
    assert_eq!(info.base_commit, base);
    assert_eq!(f.pr_paths(&id).await.unwrap(), ["b"]);
    assert!(f.find_pr("main").await.unwrap().is_none());
    assert_eq!(f.find_pr("ygg/ours").await.unwrap().unwrap().id, ours.id);
    assert!(matches!(
        f.commit_to_pr(&id, &info.head_commit, vec![put("c", "3")], "no")
            .await,
        Err(Error::Denied(_))
    ));
    f.close(&id).await.unwrap();
    let theirs = f.get_pr(&twin).await.unwrap();
    done(f.merge(&theirs, "from a fork").await.unwrap());
    assert_eq!(hub.with(|r| r.branches()), ["main", "ygg/ours"]);
    assert_eq!(f.get_pr(&ours.id).await.unwrap().state, PrState::Open);
}

#[tokio::test(flavor = "multi_thread")]
async fn one_strange_pull_request_does_not_hide_the_others() {
    let (hub, f, base) = started().await;
    let one = open(&f, &base, "one", vec![put("a", "1")]).await;
    // A person replaces the branch with another history. Then GitHub cannot
    // compare it with the main branch.
    let odd = hub.with(|r| {
        let n = r.person_pull("odd", "b");
        r.replace_history("odd");
        n.to_string()
    });
    let two = open(&f, &base, "two", vec![put("c", "1")]).await;
    let f = connect(&hub, config(&hub));
    let list = f.open_prs().await.unwrap();
    let ids: Vec<&str> = list.iter().map(|p| p.id.as_str()).collect();
    assert_eq!(ids, [one.id.as_str(), &odd, &two.id]);
    assert_eq!(list[0].base_commit, base);
    // Alone, it is an error, and never an empty change.
    assert!(f.get_pr(&odd).await.is_err());
    assert!(f.pr_paths(&odd).await.is_err());
    assert!(f.merge(&list[1], "odd").await.is_err());
    f.close(&odd).await.unwrap();
    assert_eq!(f.get_pr(&odd).await.unwrap().state, PrState::Closed);
    // A limit is about all of them.
    let f = connect(&hub, config(&hub));
    hub.refuse(
        Method::GET,
        &format!("{base}...{}", one.head_commit),
        403,
        "API rate limit exceeded for user ID 1.",
    );
    assert!(matches!(f.open_prs().await, Err(Error::RateLimited { .. })));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lost_answer_does_not_break_or_repeat_the_work() {
    let (hub, f) = empty().await;
    hub.lose(Method::PUT, "/contents/.yggdrasil");
    hub.lose(Method::PATCH, "/git/refs/heads/main");
    let base = f.init(vec![put("a", "0")], "init").await.unwrap();
    assert_eq!(f.head().await.unwrap().as_ref(), Some(&base));

    for end in ["/git/trees", "/git/commits", "/git/refs", "/pulls"] {
        hub.lose(Method::POST, end);
    }
    let p = open(&f, &base, "one", vec![put("a", "1")]).await;
    assert_eq!(f.open_prs().await.unwrap().len(), 1);
    hub.lose(Method::PATCH, "/git/refs/heads/ygg/one");
    let head = f
        .commit_to_pr(&p.id, &p.head_commit, vec![put("b", "2")], "second")
        .await
        .unwrap();
    assert_eq!(f.get_pr(&p.id).await.unwrap().head_commit, head);

    hub.lose(Method::PUT, "/merge");
    hub.lose(Method::DELETE, "/git/refs/heads/ygg/one");
    let merged = done(f.merge(&at(&p, &head), "one").await.unwrap());
    assert_eq!(f.head().await.unwrap(), Some(merged));
    assert_eq!(hub.with(|r| r.branches()), ["main"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_commit_that_the_caller_has_not_seen_does_not_merge() {
    let (hub, f, base) = started().await;
    let p = open(&f, &base, "one", vec![put("a", "1")]).await;
    // Someone pushes while the change is in review.
    hub.with(|r| r.person_commits("ygg/one", "sneaky", "x"));
    assert_eq!(f.pr_paths(&p.id).await.unwrap(), ["a", "sneaky"]);
    assert!(matches!(f.merge(&p, "one").await, Err(Error::Conflict(_))));
    let fix = || vec![put("a", "2")];
    assert!(matches!(
        f.commit_to_pr(&p.id, &p.head_commit, fix(), "fix").await,
        Err(Error::Conflict(_))
    ));
    assert_eq!(f.head().await.unwrap(), Some(base));
    // The answer is the same when the caller has seen the new commit, but has
    // reviewed the old one.
    let theirs = f.get_pr(&p.id).await.unwrap().head_commit;
    assert_ne!(theirs, p.head_commit);
    assert!(matches!(f.merge(&p, "one").await, Err(Error::Conflict(_))));
    let ours = f.commit_to_pr(&p.id, &theirs, fix(), "fix").await.unwrap();
    done(f.merge(&at(&p, &ours), "one").await.unwrap());
}

#[tokio::test(flavor = "multi_thread")]
async fn changes_during_the_work_are_seen() {
    let (hub, f, base) = started().await;
    // Someone pushes to the branch after our last look at it.
    let one = open(&f, &base, "one", vec![put("a", "1")]).await;
    hub.before(Method::PUT, "/merge", |r| {
        r.person_commits("ygg/one", "sneaky", "x");
    });
    assert!(matches!(
        f.merge(&one, "one").await,
        Err(Error::Conflict(_))
    ));
    assert_eq!(
        f.head().await.unwrap().as_ref(),
        Some(&base),
        "nothing is merged"
    );
    // The same while we add a commit: theirs is not lost.
    let theirs = f.get_pr(&one.id).await.unwrap().head_commit;
    hub.before(Method::PATCH, "/git/refs/heads/ygg/one", |r| {
        r.person_commits("ygg/one", "again", "x");
    });
    assert!(matches!(
        f.commit_to_pr(&one.id, &theirs, vec![put("a", "2")], "fix")
            .await,
        Err(Error::Conflict(_))
    ));
    assert_eq!(f.pr_paths(&one.id).await.unwrap(), ["a", "again", "sneaky"]);

    // The main branch moves at the last moment.
    let two = open(&f, &base, "two", vec![put("b", "1")]).await;
    hub.refuse(
        Method::PUT,
        "/merge",
        405,
        "Base branch was modified. Review and try the merge again.",
    );
    hub.with(|r| r.person_commits("main", "other", "x"));
    let main = done(f.merge(&two, "two").await.unwrap());
    assert!(f.read(&main, "other").await.unwrap().is_some());
    let three = open(&f, &base, "three", vec![put("c", "1")]).await;
    hub.before(Method::PUT, "/merge", |r| {
        r.person_commits("main", "c", "x");
    });
    assert_eq!(f.merge(&three, "three").await.unwrap(), Merged::Conflict);
}

#[tokio::test(flavor = "multi_thread")]
async fn rules_of_the_repository_are_not_a_conflict() {
    let (hub, f, base) = started().await;
    let p = open(&f, &base, "one", vec![put("a", "1")]).await;
    let message = "At least 1 approving review is required by reviewers with write access.";
    hub.refuse(Method::PUT, "/merge", 405, message);
    let Err(Error::Denied(m)) = f.merge(&p, "one").await else {
        panic!("a rule is not a conflict")
    };
    assert!(m.contains(message));
    hub.refuse(
        Method::PUT,
        "/merge",
        403,
        "You have exceeded a secondary rate limit. Please wait a few minutes.",
    );
    assert!(matches!(
        f.merge(&p, "one").await,
        Err(Error::RateLimited { .. })
    ));
    assert_eq!(f.get_pr(&p.id).await.unwrap().state, PrState::Open);
}

#[tokio::test(flavor = "multi_thread")]
async fn long_descriptions_are_cut_with_a_note() {
    let (hub, f, base) = started().await;
    let mut new = pr(&base, "long", vec![put("a", "1")]);
    new.body = "決".repeat(70_000);
    new.title = "題".repeat(300);
    let p = f.open_pr(new).await.unwrap();
    assert_eq!(p.title.chars().count(), 256);
    f.comment(&p.id, &"x".repeat(70_000)).await.unwrap();
    hub.with(|r| {
        assert!(r.pulls[0].body.contains("cut here") && r.pulls[0].comments[0].contains("cut here"))
    });
    f.set_body(&p.id, &"y".repeat(70_000)).await.unwrap();
    hub.with(|r| {
        assert!(r.pulls[0].body.starts_with("yyy") && r.pulls[0].body.contains("cut here"))
    });
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_pull_request_leaves_no_branch() {
    let (hub, f, base) = started().await;
    hub.refuse(Method::POST, "/pulls", 422, "Validation Failed: some rule");
    assert!(matches!(
        f.open_pr(pr(&base, "one", vec![put("a", "1")])).await,
        Err(Error::Invalid(_))
    ));
    assert_eq!(hub.with(|r| r.branches()), ["main"]);
    // A branch that someone else made is not ours to use or delete.
    let p = open(&f, &base, "one", vec![put("a", "1")]).await;
    hub.with(|r| r.pulls.clear());
    let Err(Error::Conflict(_)) = f.open_pr(pr(&base, "one", vec![put("a", "2")])).await else {
        panic!("the branch is there")
    };
    assert_eq!(hub.with(|r| r.tip("ygg/one")), Some(p.head_commit));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pull_request_that_may_be_there_keeps_its_branch() {
    let (hub, f, base) = started().await;
    // The forge makes the pull request, but no answer comes back. A forge
    // closes a pull request whose branch is deleted.
    hub.lose(Method::POST, "/pulls");
    hub.before(Method::POST, "/pulls", |r| r.hide_pulls = true);
    let failed = f.open_pr(pr(&base, "one", vec![put("a", "1")])).await;
    assert!(failed.is_err_and(|e| e.is_retryable()));
    assert_eq!(hub.with(|r| r.pulls.len()), 1);
    assert_eq!(hub.with(|r| r.branches()), ["main", "ygg/one"]);
    hub.with(|r| r.hide_pulls = false);
    let found = f.find_pr("ygg/one").await.unwrap().unwrap();
    assert_eq!(found.state, PrState::Open);
    assert_eq!(f.pr_paths(&found.id).await.unwrap(), ["a"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_waiting_pull_request_costs_few_requests() {
    let (hub, f, base) = started().await;
    let p = open(&f, &base, "one", vec![put("a", "1")]).await;
    f.open_prs().await.unwrap();
    f.get_pr(&p.id).await.unwrap();
    hub.take_log();
    f.open_prs().await.unwrap();
    assert_eq!(hub.take_log(), ["GET pulls", "GET pulls"]);
    f.get_pr(&p.id).await.unwrap();
    f.pr_paths(&p.id).await.unwrap();
    let log = hub.take_log();
    assert_eq!(log.len(), 5, "{log:?}");
    // A commit never changes: each file is read once.
    for _ in 0..3 {
        for path in ["ygg.yaml", "a"] {
            assert!(f.read(&p.head_commit, path).await.unwrap().is_some());
        }
    }
    let log = hub.take_log();
    assert_eq!(log.len(), 2, "{log:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_commit_that_github_does_not_know_yet_is_not_an_empty_one() {
    let (hub, f, base) = started().await;
    let late = "No commit found for the ref";
    hub.refuse(Method::GET, "/contents/ygg.yaml", 404, late);
    let e = f.read(&base, "ygg.yaml").await.unwrap_err();
    assert!(e.is_retryable(), "{e}");
    assert!(f.read(&base, "ygg.yaml").await.unwrap().is_some());

    // The same for everything else that names a commit. A final error would
    // end the change that asks for it.
    let one = open(&f, &base, "one", vec![put("a", "1")]).await;
    let two = open(&f, &base, "two", vec![put("b", "2")]).await;
    let main = done(f.merge(&one, "one").await.unwrap());
    let lost = |end: String| hub.refuse(Method::GET, &end, 404, "Not Found");
    lost(format!("/git/trees/{main}"));
    assert!(f.list(&main).await.unwrap_err().is_retryable());
    lost(format!("/compare/{main}...{}", two.head_commit));
    assert!(f.get_pr(&two.id).await.unwrap_err().is_retryable());
    let three = || f.open_pr(pr(&main, "three", vec![put("c", "3")]));
    lost(format!("/git/commits/{main}"));
    assert!(three().await.unwrap_err().is_retryable());
    hub.refuse(Method::POST, "/git/refs", 422, "Object does not exist");
    assert!(three().await.unwrap_err().is_retryable());
    three().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_conflict_counts_also_with_another_text() {
    let (hub, f, base) = started().await;
    let p = open(&f, &base, "one", vec![put("a", "1")]).await;
    hub.with(|r| r.unmergeable = true);
    hub.refuse(
        Method::PUT,
        "/merge",
        405,
        "Pull Request has merge conflicts",
    );
    assert_eq!(f.merge(&p, "one").await.unwrap(), Merged::Conflict);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_main_branch_can_have_another_name() {
    let hub = Hub::start().await;
    hub.with(|r| r.default_branch = "release/1".into());
    let mut c = config(&hub);
    c.branch = "release/1".into();
    testkit::run_all(connect(&hub, c), "t1").await;
    assert_eq!(hub.with(|r| r.branches()), ["release/1"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn wrong_settings_and_unknown_things_give_clear_errors() {
    let (hub, f) = empty().await;
    f.check_access().await.unwrap();
    assert_eq!(f.is_public().await.unwrap(), Some(false));
    hub.with(|r| r.private = false);
    assert_eq!(f.is_public().await.unwrap(), Some(true));
    assert!(f.head().await.unwrap().is_none());
    let base = f.init(vec![put("ygg.yaml", "1")], "init").await.unwrap();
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
    for id in ["77", "abc", "-1", "", "1/merge"] {
        assert!(
            matches!(f.get_pr(id).await, Err(Error::NotFound(_))),
            "{id:?}"
        );
        assert!(matches!(f.close(id).await, Err(Error::NotFound(_))));
        assert!(matches!(f.comment(id, "x").await, Err(Error::NotFound(_))));
        assert!(matches!(f.set_body(id, "x").await, Err(Error::NotFound(_))));
    }
    hub.with(|r| r.push = false);
    assert!(matches!(f.check_access().await, Err(Error::Denied(_))));

    let mut c = config(&hub);
    c.branch = "trunk".into();
    assert!(matches!(
        connect(&hub, c).head().await,
        Err(Error::Invalid(_))
    ));
    let mut c = config(&hub);
    c.repo = "no-such-repository".into();
    assert!(matches!(
        connect(&hub, c).head().await,
        Err(Error::NotFound(_))
    ));
    let f = GitHubForge::connect(config(&hub), |_| Some("wrong".into())).unwrap();
    assert!(matches!(f.head().await, Err(Error::Denied(_))));
}

#[test]
fn the_config_is_strict() {
    let parse = serde_json::from_value::<GitHubConfig>;
    let good = json!({ "owner": "acme", "repo": "tree", "token_env": "FORGE_TOKEN" });
    let c = parse(good.clone()).unwrap();
    assert_eq!(
        (c.api_url.as_str(), c.branch.as_str()),
        ("https://api.github.com", "main")
    );
    let mut extra = good.clone();
    extra["token"] = json!("never in a file");
    assert!(parse(extra).is_err());
    let Err(e) = GitHubForge::connect(c, |_| None) else {
        panic!("a token is needed")
    };
    assert!(e.to_string().contains("FORGE_TOKEN"), "{e}");
}
