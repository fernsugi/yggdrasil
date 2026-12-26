use std::sync::Arc;
use ygg_core::Error;
use ygg_core::ports::{Forge, Merged, NewPr, PrState};
use ygg_core::repo::{FileChange, is_file};
use ygg_forge::{LocalForge, testkit};

#[tokio::test]
async fn local_forge_passes_the_forge_suite() {
    let dir = tempfile::tempdir().unwrap();
    testkit::run_all(Arc::new(LocalForge::open(dir.path()).unwrap()), "t1").await;
}

#[tokio::test]
async fn state_survives_a_restart_and_git_can_read_it() {
    let dir = tempfile::tempdir().unwrap();
    let put = |p: &str, t: &str| FileChange {
        path: p.into(),
        content: Some(t.as_bytes().to_vec()),
    };
    let seen;
    {
        let f = LocalForge::open(dir.path()).unwrap();
        let base = f
            .init(vec![put("ygg.yaml", "format: 1\n")], "init")
            .await
            .unwrap();
        seen = f
            .open_pr(NewPr {
                base,
                branch: "ygg/x".into(),
                title: "x".into(),
                body: "the text diff".into(),
                message: "x".into(),
                author: Some("emp-9".into()),
                changes: vec![put("tree/eng/node.yaml", "id: eng\n")],
            })
            .await
            .unwrap();
    }
    let f = LocalForge::open(dir.path()).unwrap();
    assert_eq!(f.body(&seen.id).as_deref(), Some("the text diff"));
    f.merge(&seen, "merge x").await.unwrap();

    // The real git program reads the same repository.
    let git = |args: &[&str]| {
        let out = std::process::Command::new("git")
            .arg("--git-dir")
            .arg(f.git_dir())
            .args(args)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap()
    };
    assert_eq!(git(&["show", "main:tree/eng/node.yaml"]), "id: eng\n");
    let log = git(&["log", "--format=%an <%ae> %s", "main"]);
    assert!(log.contains("merge x"));
    assert!(log.contains("emp-9 <emp-9@yggdrasil.invalid> x"), "{log}");
    assert!(git(&["fsck", "--strict"]).is_empty());
    assert_eq!(git(&["branch", "--list"]).trim(), "* main");
}

/// The process can end at each point of a merge. After it the pull request is
/// merged, or it is open and can be merged again. It never counts as refused.
#[tokio::test]
async fn a_merge_that_stops_in_the_middle_is_no_refusal() {
    let dir = tempfile::tempdir().unwrap();
    let put = |p: &str, t: &str| FileChange {
        path: p.into(),
        content: Some(t.as_bytes().to_vec()),
    };
    let f = LocalForge::open(dir.path()).unwrap();
    let base = f.init(vec![put("ygg.yaml", "format: 1\n")], "init").await;
    let new = NewPr {
        base: base.unwrap(),
        branch: "ygg/x".into(),
        title: "x".into(),
        body: "x".into(),
        message: "x".into(),
        author: None,
        changes: vec![put("tree/eng/node.yaml", "id: eng\n")],
    };
    let seen = f.open_pr(new).await.unwrap();

    // The disk takes no new state any more.
    let blocked = dir.path().join("pull-requests.tmp");
    std::fs::create_dir(&blocked).unwrap();
    f.merge(&seen, "merge x").await.unwrap_err();
    let main = f.head().await.unwrap().unwrap();
    assert!(f.read(&main, "tree/eng/node.yaml").await.unwrap().is_some());
    drop(f);
    std::fs::remove_dir(&blocked).unwrap();

    let f = LocalForge::open(dir.path()).unwrap();
    let again = f.get_pr(&seen.id).await.unwrap();
    assert_eq!(again.state, PrState::Open);
    assert_eq!(f.open_prs().await.unwrap().len(), 1);
    f.merge(&again, "merge x").await.unwrap();
    assert_eq!(f.get_pr(&seen.id).await.unwrap().state, PrState::Merged);
    let main = f.head().await.unwrap().unwrap();
    let file = f.read(&main, "tree/eng/node.yaml").await.unwrap();
    assert_eq!(file.as_deref(), Some(&b"id: eng\n"[..]));
}

#[tokio::test]
async fn bad_paths_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let f = LocalForge::open(dir.path()).unwrap();
    for bad in ["../x", "/abs", "a//b", "a/.git/config", "", "a\0b"] {
        let r = f
            .init(
                vec![FileChange {
                    path: bad.into(),
                    content: Some(vec![1]),
                }],
                "init",
            )
            .await;
        assert!(r.is_err(), "path {bad:?} must be refused");
    }
}

#[tokio::test]
async fn a_file_that_becomes_a_link_is_a_change() {
    let dir = tempfile::tempdir().unwrap();
    let put = |p: &str, t: &str| FileChange {
        path: p.into(),
        content: Some(t.as_bytes().to_vec()),
    };
    let f = LocalForge::open(dir.path()).unwrap();
    let files = vec![put("ygg.yaml", "format: 1\n"), put("tree/a", "a\n")];
    let base = f.init(files, "init").await.unwrap();
    let open = |name: &str, change: FileChange| {
        f.open_pr(NewPr {
            base: base.clone(),
            branch: name.into(),
            title: name.into(),
            body: "text".into(),
            message: name.into(),
            author: None,
            changes: vec![change],
        })
    };
    let one = open("one", put("b", "b\n")).await.unwrap();
    let two = open("two", put("c", "c\n")).await.unwrap();
    let id = |files: Vec<(String, String)>| files.into_iter().find(|f| f.0 == "tree/a");
    let old = id(f.list(&base).await.unwrap()).unwrap().1;

    // A person makes a link of a file with the git program. The id stays.
    let git = |args: &[&str]| {
        let out = std::process::Command::new("git")
            .arg("--git-dir")
            .arg(f.git_dir())
            .args(["-c", "user.name=A Person"])
            .args(["-c", "user.email=person@example.com"])
            .args(args)
            .env("GIT_INDEX_FILE", dir.path().join("index"))
            .output()
            .unwrap();
        assert!(out.status.success(), "{out:?}");
        String::from_utf8(out.stdout).unwrap().trim().to_string()
    };
    git(&["read-tree", &one.head_commit]);
    let link = format!("120000,{old},tree/a");
    git(&["update-index", "--cacheinfo", &link]);
    let tree = git(&["write-tree"]);
    let head = git(&["commit-tree", &tree, "-p", &one.head_commit, "-m", "link"]);
    git(&["update-ref", "refs/heads/one", &head]);

    assert_eq!(f.pr_paths(&one.id).await.unwrap(), ["b", "tree/a"]);
    let new = id(f.list(&head).await.unwrap()).unwrap().1;
    assert_eq!(new, format!("120000:{old}"));
    assert!(is_file(&old) && !is_file(&new));
    assert!(f.read(&head, "tree/a").await.unwrap().is_none());
    // A merge changes nothing about it, also when the main branch moved.
    f.merge(&two, "two").await.unwrap();
    let seen = f.get_pr(&one.id).await.unwrap();
    let Merged::Done(main) = f.merge(&seen, "one").await.unwrap() else {
        panic!("the merge must work")
    };
    assert_eq!(id(f.list(&main).await.unwrap()).unwrap().1, new);
    assert_eq!(f.get_pr(&one.id).await.unwrap().head_commit, head);

    // A person deletes the branch of a pull request: that closes it.
    let three = open("three", put("d", "d\n")).await.unwrap();
    assert_eq!(f.open_prs().await.unwrap(), [three.clone()]);
    git(&["update-ref", "-d", "refs/heads/three"]);
    assert_eq!(f.open_prs().await.unwrap(), []);
    let info = f.get_pr(&three.id).await.unwrap();
    assert_eq!(info.state, PrState::Closed);
    let late = f.merge(&three, "three").await;
    assert!(matches!(late, Err(Error::Conflict(_))), "{late:?}");
    f.close(&three.id).await.unwrap();
}
