//! One test suite for every forge.

use std::sync::Arc;
use ygg_core::Error;
use ygg_core::ports::{Forge, Merged, NewPr, PrInfo, PrState};
use ygg_core::repo::FileChange;

fn put(path: &str, text: &str) -> FileChange {
    FileChange {
        path: path.into(),
        content: Some(text.as_bytes().to_vec()),
    }
}
fn del(path: &str) -> FileChange {
    FileChange {
        path: path.into(),
        content: None,
    }
}
fn pr(tag: &str, base: &str, name: &str, changes: Vec<FileChange>) -> NewPr {
    NewPr {
        base: base.into(),
        branch: format!("ygg/{tag}-{name}"),
        title: format!("{name} ({tag})"),
        body: format!("body of {name}"),
        message: format!("{name}\n\nmade by the forge test suite"),
        author: Some("emp-123".into()),
        changes,
    }
}
/// What a caller knows who has looked at another commit of the branch.
fn at(p: &PrInfo, head: &str) -> PrInfo {
    PrInfo {
        head_commit: head.into(),
        ..p.clone()
    }
}

/// Run every check. The repository must be empty or already initialized by
/// an earlier run of this suite. `tag` makes branch and file names unique.
pub async fn run_all(f: Arc<dyn Forge>, tag: &str) {
    // First commit.
    if f.head().await.unwrap().is_none() {
        let first = f
            .init(
                vec![
                    put("ygg.yaml", "format: 1\n"),
                    put("config/levels.yaml", "x: 1\n"),
                ],
                "init",
            )
            .await
            .unwrap();
        assert_eq!(f.head().await.unwrap(), Some(first));
    }
    assert!(matches!(
        f.init(vec![put("a", "b")], "again").await,
        Err(Error::Conflict(_))
    ));
    let start = f.head().await.unwrap().unwrap();
    assert_eq!(
        f.read(&start, "ygg.yaml").await.unwrap().as_deref(),
        Some(b"format: 1\n".as_slice())
    );
    assert!(f.read(&start, "no/such/file").await.unwrap().is_none());
    assert!(
        f.read(&start, "config").await.unwrap().is_none(),
        "a folder is not a file"
    );
    assert!(
        f.list(&start)
            .await
            .unwrap()
            .iter()
            .any(|(p, _)| p == "config/levels.yaml")
    );

    // Open a pull request with files in nested folders.
    let a = format!("tree/{tag}/aa/n-1/cards.jsonl");
    let b = format!("tree/{tag}/node.yaml");
    let p1 = f
        .open_pr(pr(
            tag,
            &start,
            "one",
            vec![put(&a, "line 1\n"), put(&b, "id: x\n")],
        ))
        .await
        .unwrap();
    assert_eq!(
        (p1.state, p1.base_commit.as_str()),
        (PrState::Open, start.as_str())
    );
    assert_eq!(
        f.head().await.unwrap().unwrap(),
        start,
        "opening a pull request must not move main"
    );
    assert_eq!(
        f.find_pr(&p1.branch).await.unwrap().map(|p| p.id),
        Some(p1.id.clone())
    );
    assert!(f.find_pr("ygg/none").await.unwrap().is_none());
    assert!(f.open_prs().await.unwrap().iter().any(|p| p.id == p1.id));
    let mut paths = f.pr_paths(&p1.id).await.unwrap();
    paths.sort();
    assert_eq!(paths, [a.clone(), b.clone()]);
    assert_eq!(
        f.read(&p1.head_commit, &a).await.unwrap().as_deref(),
        Some(b"line 1\n".as_slice())
    );
    assert_eq!(
        f.read(&p1.branch, &a).await.unwrap().as_deref(),
        Some(b"line 1\n".as_slice())
    );
    assert!(f.read(&start, &a).await.unwrap().is_none());
    assert!(matches!(
        f.open_pr(pr(tag, &start, "one", vec![put("x", "y")])).await,
        Err(Error::Conflict(_))
    ));

    // Add a commit to the pull request.
    let fix = || vec![put(&a, "line 1\nline 2\n"), del(&b)];
    let head2 = f
        .commit_to_pr(&p1.id, &p1.head_commit, fix(), "fix")
        .await
        .unwrap();
    let info = f.get_pr(&p1.id).await.unwrap();
    assert_eq!(info.head_commit, head2);
    assert_eq!(f.pr_paths(&p1.id).await.unwrap(), [a.clone()]);
    // Nobody has looked at the new commit yet: an old head commit is refused,
    // also by a process that has never seen this pull request.
    for old in [&p1.head_commit, &start] {
        assert!(matches!(
            f.commit_to_pr(&p1.id, old, fix(), "again").await,
            Err(Error::Conflict(_))
        ));
        assert!(matches!(
            f.merge(&at(&p1, old), "too early").await,
            Err(Error::Conflict(_))
        ));
    }
    // Nor does it merge when the caller compared it with another commit.
    let seen = PrInfo {
        base_commit: head2.clone(),
        ..at(&p1, &head2)
    };
    assert!(matches!(
        f.merge(&seen, "compared with something else").await,
        Err(Error::Conflict(_))
    ));
    assert_eq!(f.head().await.unwrap().as_ref(), Some(&start));
    assert_eq!(f.head().await.unwrap().unwrap(), start);
    assert_eq!(f.get_pr(&p1.id).await.unwrap().head_commit, head2);
    f.set_body(&p1.id, "new body").await.unwrap();
    f.comment(&p1.id, "a comment").await.unwrap();

    // Two more pull requests from the same base: one touches another file,
    // one touches the same file as the first.
    let c = format!("tree/{tag}/bb/n-2/cards.jsonl");
    let p2 = f
        .open_pr(pr(tag, &start, "two", vec![put(&c, "other\n")]))
        .await
        .unwrap();
    let p3 = f
        .open_pr(pr(tag, &start, "three", vec![put(&a, "different\n")]))
        .await
        .unwrap();

    // Merge the first.
    let Merged::Done(m1) = f.merge(&at(&p1, &head2), "merge one").await.unwrap() else {
        panic!("first merge must work")
    };
    assert_eq!(f.head().await.unwrap().unwrap(), m1);
    let info = f.get_pr(&p1.id).await.unwrap();
    assert_eq!(
        (info.state, info.merged_commit.as_deref()),
        (PrState::Merged, Some(m1.as_str()))
    );
    assert_eq!(
        f.read(&m1, &a).await.unwrap().as_deref(),
        Some(b"line 1\nline 2\n".as_slice())
    );
    assert!(f.read(&m1, &b).await.unwrap().is_none());
    assert!(!f.open_prs().await.unwrap().iter().any(|p| p.id == p1.id));
    assert!(
        f.merge(&at(&p1, &head2), "again").await.is_err(),
        "a merged pull request cannot merge again"
    );

    // The second does not touch the same file: it merges although main moved.
    let Merged::Done(m2) = f.merge(&p2, "merge two").await.unwrap() else {
        panic!("second merge must work")
    };
    assert_eq!(
        f.read(&m2, &c).await.unwrap().as_deref(),
        Some(b"other\n".as_slice())
    );
    assert_eq!(
        f.read(&m2, &a).await.unwrap().as_deref(),
        Some(b"line 1\nline 2\n".as_slice())
    );

    // The third changed the same file as the first: conflict, nothing changes.
    assert_eq!(f.merge(&p3, "merge three").await.unwrap(), Merged::Conflict);
    assert_eq!(f.head().await.unwrap().unwrap(), m2);
    assert_eq!(f.get_pr(&p3.id).await.unwrap().state, PrState::Open);
    f.close(&p3.id).await.unwrap();
    f.close(&p3.id).await.unwrap(); // closing twice is harmless
    assert_eq!(f.get_pr(&p3.id).await.unwrap().state, PrState::Closed);
    assert!(f.merge(&p3, "closed").await.is_err());

    // Delete a file through a pull request.
    // A branch from an older commit: main is merged in, not overwritten.
    let p4 = f
        .open_pr(pr(
            tag,
            &m1,
            "four",
            vec![put(&format!("tree/{tag}/cc/n-3/node.yaml"), "id: n-3\n")],
        ))
        .await
        .unwrap();
    assert_eq!(p4.base_commit, m1);
    let Merged::Done(m4a) = f.merge(&p4, "merge four").await.unwrap() else {
        panic!("merge from an old base must work")
    };
    assert_eq!(
        f.read(&m4a, &c).await.unwrap().as_deref(),
        Some(b"other\n".as_slice()),
        "a file merged after the base must stay"
    );
    let now = f.head().await.unwrap().unwrap();
    let p4 = f
        .open_pr(pr(tag, &now, "five", vec![del(&c)]))
        .await
        .unwrap();
    let Merged::Done(m4) = f.merge(&p4, "merge four").await.unwrap() else {
        panic!("fourth merge must work")
    };
    assert!(f.read(&m4, &c).await.unwrap().is_none());
    assert!(!f.list(&m4).await.unwrap().iter().any(|(p, _)| p == &c));

    assert!(matches!(
        f.get_pr("999999999").await,
        Err(Error::NotFound(_))
    ));
}
