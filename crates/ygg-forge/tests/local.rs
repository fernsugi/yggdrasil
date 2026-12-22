use std::sync::Arc;
use ygg_core::ports::{Forge, NewPr};
use ygg_core::repo::FileChange;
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
    let (pr_id, head);
    {
        let f = LocalForge::open(dir.path()).unwrap();
        let base = f
            .init(vec![put("ygg.yaml", "format: 1\n")], "init")
            .await
            .unwrap();
        let pr = f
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
        (pr_id, head) = (pr.id, pr.head_commit);
    }
    let f = LocalForge::open(dir.path()).unwrap();
    assert_eq!(f.body(&pr_id).as_deref(), Some("the text diff"));
    f.merge(&pr_id, &head, "merge x").await.unwrap();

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
