//! A forge in memory. A real Git repository would take most of the time of
//! these tests.

use async_trait::async_trait;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, MutexGuard};
use ygg_core::ids::sha256_hex;
use ygg_core::ports::{Forge, Merged, NewPr, PrInfo, PrState};
use ygg_core::repo::FileChange;
use ygg_core::{Error, Result};

pub type Files = BTreeMap<String, Vec<u8>>;

/// A repository in memory. The id of a commit is its number.
#[derive(Clone, Default)]
pub struct Repo {
    commits: Vec<Files>,
    pub main: Option<String>,
    pub prs: BTreeMap<String, Pr>,
}

#[derive(Clone)]
pub struct Pr {
    pub info: PrInfo,
    pub body: String,
    pub comments: Vec<String>,
}

impl Repo {
    fn commit(&mut self, files: Files) -> String {
        self.commits.push(files);
        format!("c{}", self.commits.len() - 1)
    }

    /// The files of a commit, or of the branch of an open pull request.
    pub fn files(&self, rev: &str) -> Result<&Files> {
        let open = |p: &&Pr| p.info.branch == rev && p.info.state == PrState::Open;
        let branch = self.prs.values().find(open);
        let id = branch.map_or(rev, |p| &p.info.head_commit);
        let number = id.strip_prefix('c').and_then(|n| n.parse().ok());
        let files = number.and_then(|n: usize| self.commits.get(n));
        files.ok_or_else(|| Error::not_found(format!("revision {rev}")))
    }

    fn pr(&mut self, id: &str) -> Result<&mut Pr> {
        let pr = self.prs.get_mut(id);
        pr.ok_or_else(|| Error::not_found(format!("pull request {id}")))
    }

    /// An open pull request, when `head` is still its newest commit.
    fn open(&mut self, id: &str, head: &str) -> Result<PrInfo> {
        let info = self.pr(id)?.info.clone();
        if info.state != PrState::Open || info.head_commit != head {
            return Err(Error::Conflict(format!("pull request {id} changed")));
        }
        Ok(info)
    }
}

fn change(files: &mut Files, changes: Vec<FileChange>) {
    for c in changes {
        match c.content {
            Some(content) => files.insert(c.path, content),
            None => files.remove(&c.path),
        };
    }
}

/// The paths with other content.
fn changed(a: &Files, b: &Files) -> BTreeSet<String> {
    let paths = a.keys().chain(b.keys());
    paths.filter(|p| a.get(*p) != b.get(*p)).cloned().collect()
}

#[derive(Default)]
pub struct MemoryForge(pub Mutex<Repo>);

impl MemoryForge {
    pub fn repo(&self) -> MutexGuard<'_, Repo> {
        self.0.lock().unwrap()
    }
}

#[async_trait]
impl Forge for MemoryForge {
    async fn head(&self) -> Result<Option<String>> {
        Ok(self.repo().main.clone())
    }
    async fn init(&self, files: Vec<FileChange>, _: &str) -> Result<String> {
        let mut repo = self.repo();
        if repo.main.is_some() {
            return Err(Error::Conflict("there is a main branch".into()));
        }
        let mut first = Files::new();
        change(&mut first, files);
        let id = repo.commit(first);
        repo.main = Some(id.clone());
        Ok(id)
    }
    async fn read(&self, rev: &str, path: &str) -> Result<Option<Vec<u8>>> {
        Ok(self.repo().files(rev)?.get(path).cloned())
    }
    async fn list(&self, rev: &str) -> Result<Vec<(String, String)>> {
        let repo = self.repo();
        let files = repo.files(rev)?.iter();
        Ok(files.map(|(p, c)| (p.clone(), sha256_hex(c))).collect())
    }
    async fn open_pr(&self, new: NewPr) -> Result<PrInfo> {
        let mut repo = self.repo();
        if repo.prs.values().any(|p| p.info.branch == new.branch) {
            return Err(Error::Conflict(format!("branch {} exists", new.branch)));
        }
        let mut files = repo.files(&new.base)?.clone();
        change(&mut files, new.changes);
        let info = PrInfo {
            id: (repo.prs.len() + 1).to_string(),
            branch: new.branch,
            title: new.title,
            state: PrState::Open,
            base_commit: new.base,
            head_commit: repo.commit(files),
            merged_commit: None,
            url: None,
        };
        let pr = Pr {
            info: info.clone(),
            body: new.body,
            comments: Vec::new(),
        };
        repo.prs.insert(info.id.clone(), pr);
        Ok(info)
    }
    async fn find_pr(&self, branch: &str) -> Result<Option<PrInfo>> {
        let repo = self.repo();
        let found = repo.prs.values().find(|p| p.info.branch == branch);
        Ok(found.map(|p| p.info.clone()))
    }
    async fn get_pr(&self, id: &str) -> Result<PrInfo> {
        Ok(self.repo().pr(id)?.info.clone())
    }
    async fn open_prs(&self) -> Result<Vec<PrInfo>> {
        let repo = self.repo();
        let all = repo.prs.values().map(|p| &p.info);
        let open = all.filter(|p| p.state == PrState::Open);
        Ok(open.cloned().collect())
    }
    async fn pr_paths(&self, id: &str) -> Result<Vec<String>> {
        let mut repo = self.repo();
        let info = repo.pr(id)?.info.clone();
        let (base, head) = (
            repo.files(&info.base_commit)?,
            repo.files(&info.head_commit)?,
        );
        Ok(changed(base, head).into_iter().collect())
    }
    async fn commit_to_pr(
        &self,
        id: &str,
        head: &str,
        changes: Vec<FileChange>,
        _: &str,
    ) -> Result<String> {
        let mut repo = self.repo();
        repo.open(id, head)?;
        let mut files = repo.files(head)?.clone();
        change(&mut files, changes);
        let head = repo.commit(files);
        repo.pr(id)?.info.head_commit = head.clone();
        Ok(head)
    }
    async fn set_body(&self, id: &str, body: &str) -> Result<()> {
        self.repo().pr(id)?.body = body.into();
        Ok(())
    }
    async fn comment(&self, id: &str, text: &str) -> Result<()> {
        self.repo().pr(id)?.comments.push(text.into());
        Ok(())
    }
    async fn merge(&self, seen: &PrInfo, _: &str) -> Result<Merged> {
        let (id, head) = (&seen.id, &seen.head_commit);
        let mut repo = self.repo();
        let info = repo.open(id, head)?;
        if seen.base_commit != info.base_commit {
            let e = format!("{id} was compared with another commit");
            return Err(Error::Conflict(e));
        }
        let main = repo.main.clone().unwrap_or_default();
        let base = repo.files(&info.base_commit)?.clone();
        let theirs = repo.files(head)?.clone();
        let mut files = repo.files(&main)?.clone();
        for path in changed(&base, &theirs) {
            let (b, t, m) = (base.get(&path), theirs.get(&path), files.get(&path));
            if m == t {
                continue;
            }
            if m != b {
                return Ok(Merged::Conflict);
            }
            match t.cloned() {
                Some(content) => files.insert(path, content),
                None => files.remove(&path),
            };
        }
        let commit = repo.commit(files);
        repo.main = Some(commit.clone());
        let info = &mut repo.pr(id)?.info;
        info.state = PrState::Merged;
        info.merged_commit = Some(commit.clone());
        Ok(Merged::Done(commit))
    }
    async fn close(&self, id: &str) -> Result<()> {
        let mut repo = self.repo();
        let info = &mut repo.pr(id)?.info;
        if info.state == PrState::Open {
            info.state = PrState::Closed;
        }
        Ok(())
    }
}

#[tokio::test]
async fn the_forge_of_these_tests_keeps_the_rules() {
    ygg_forge::testkit::run_all(Arc::new(MemoryForge::default()), "memory").await;
}
