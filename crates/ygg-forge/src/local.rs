//! A Git forge in one folder: a real bare Git repository plus a small file
//! with the pull request data. It needs no server. For tests and dev mode.
//!
//! The repository is a normal Git repository. `git clone <dir>/tree.git`
//! works, and `git log` shows every merge.

use crate::remote::{file_id, other_base};
use async_trait::async_trait;
use gix::ObjectId;
use gix::objs::tree::EntryKind;
use gix::refs::transaction::PreviousValue;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard};
use ygg_core::ports::{Forge, Merged, NewPr, PrInfo, PrState};
use ygg_core::repo::FileChange;
use ygg_core::{Error, Result};

const MAIN: &str = "refs/heads/main";

/// What a path is, and the id of its content.
type File = (EntryKind, ObjectId);

#[derive(Clone, Serialize, Deserialize)]
struct LocalPr {
    info: PrInfo,
    body: String,
    author: Option<String>,
    comments: Vec<String>,
}

#[derive(Default, Serialize, Deserialize)]
struct Meta {
    next: u64,
    prs: BTreeMap<String, LocalPr>,
}

/// The local forge.
pub struct LocalForge {
    repo: gix::ThreadSafeRepository,
    meta_path: PathBuf,
    meta: Mutex<Meta>,
}

fn ext(e: impl std::fmt::Display) -> Error {
    Error::external(format!("git: {e}"))
}

impl LocalForge {
    /// Open the forge in `dir`. Creates `dir/tree.git` when it does not exist.
    pub fn open(dir: impl AsRef<Path>) -> Result<Self> {
        let dir = dir.as_ref();
        std::fs::create_dir_all(dir)?;
        let git_dir = dir.join("tree.git");
        let repo = if git_dir.join("HEAD").exists() {
            gix::open(&git_dir).map_err(ext)?
        } else {
            let repo = gix::init_bare(&git_dir).map_err(ext)?;
            std::fs::write(git_dir.join("HEAD"), "ref: refs/heads/main\n")?;
            repo
        };
        let meta_path = dir.join("pull-requests.json");
        let meta = if meta_path.exists() {
            serde_json::from_slice(&std::fs::read(&meta_path)?)
                .map_err(|e| Error::external(format!("pull-requests.json: {e}")))?
        } else {
            Meta::default()
        };
        Ok(Self {
            repo: repo.into_sync(),
            meta_path,
            meta: Mutex::new(meta),
        })
    }

    /// Folder of the bare Git repository.
    pub fn git_dir(&self) -> PathBuf {
        self.meta_path.with_file_name("tree.git")
    }

    /// The description of a pull request (tests and tools read it).
    pub fn body(&self, id: &str) -> Option<String> {
        self.lock().prs.get(id).map(|p| p.body.clone())
    }

    /// The comments of a pull request.
    pub fn comments(&self, id: &str) -> Vec<String> {
        self.lock()
            .prs
            .get(id)
            .map(|p| p.comments.clone())
            .unwrap_or_default()
    }

    fn lock(&self) -> MutexGuard<'_, Meta> {
        self.meta.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn save(&self, meta: &Meta) -> Result<()> {
        let tmp = self.meta_path.with_extension("tmp");
        std::fs::write(&tmp, serde_json::to_vec_pretty(meta)?)?;
        std::fs::rename(&tmp, &self.meta_path)?;
        Ok(())
    }
}

/// What a pull request is now. A person can push to its branch with Git, or
/// delete the branch. That closes the pull request, as in every other forge.
fn now(repo: &gix::Repository, pr: &LocalPr) -> Result<PrInfo> {
    let mut info = pr.info.clone();
    if info.state == PrState::Open {
        match branch_id(repo, &format!("refs/heads/{}", info.branch))? {
            Some(tip) => info.head_commit = tip.to_string(),
            None => info.state = PrState::Closed,
        }
    }
    Ok(info)
}

/// Like [`now`], for a change. Only an open one can change.
fn open_now(repo: &gix::Repository, pr: &LocalPr) -> Result<PrInfo> {
    let info = now(repo, pr)?;
    match info.state {
        PrState::Open => Ok(info),
        _ => Err(Error::Conflict(format!(
            "pull request {} is not open",
            info.id
        ))),
    }
}

fn main_id(repo: &gix::Repository) -> Result<Option<ObjectId>> {
    branch_id(repo, MAIN)
}

fn branch_id(repo: &gix::Repository, full_name: &str) -> Result<Option<ObjectId>> {
    match repo.try_find_reference(full_name).map_err(ext)? {
        Some(mut r) => Ok(Some(r.peel_to_id().map_err(ext)?.detach())),
        None => Ok(None),
    }
}

/// A commit id (40 hex) or a branch name.
fn resolve(repo: &gix::Repository, rev: &str) -> Result<ObjectId> {
    if rev.len() == 40 && rev.bytes().all(|b| b.is_ascii_hexdigit()) {
        let id = ObjectId::from_hex(rev.as_bytes()).map_err(ext)?;
        return match repo.try_find_object(id).map_err(ext)? {
            Some(_) => Ok(id),
            None => Err(Error::not_found(format!("revision {rev}"))),
        };
    }
    branch_id(repo, &format!("refs/heads/{rev}"))?
        .ok_or_else(|| Error::not_found(format!("revision {rev}")))
}

fn tree_id_of(repo: &gix::Repository, commit: ObjectId) -> Result<ObjectId> {
    Ok(repo
        .find_commit(commit)
        .map_err(ext)?
        .tree_id()
        .map_err(ext)?
        .detach())
}

/// A commit or a merge is only for the head commit that the caller has looked
/// at. A review takes a while, and someone can push to the branch in this time.
pub(crate) fn check_head(id: &str, known: &str, head: &str) -> Result<()> {
    if known == head {
        return Ok(());
    }
    Err(Error::Conflict(format!(
        "pull request {id} has new commits since the last look at it"
    )))
}

pub(crate) fn check_path(path: &str) -> Result<()> {
    let ok = !path.is_empty()
        && !path.starts_with('/')
        && !path.contains('\0')
        && path
            .split('/')
            .all(|part| !part.is_empty() && part != "." && part != ".." && part != ".git");
    if ok {
        Ok(())
    } else {
        Err(Error::invalid(format!("bad path {path:?}")))
    }
}

/// A new tree: `base` with the changes applied.
fn write_tree(
    repo: &gix::Repository,
    base: Option<ObjectId>,
    changes: &[FileChange],
) -> Result<ObjectId> {
    let base = base.unwrap_or_else(|| repo.empty_tree().id().detach());
    let mut editor = repo.edit_tree(base).map_err(ext)?;
    for c in changes {
        check_path(&c.path)?;
        match &c.content {
            Some(bytes) => {
                let blob = repo.write_blob(bytes).map_err(ext)?.detach();
                editor
                    .upsert(c.path.as_str(), EntryKind::Blob, blob)
                    .map_err(ext)?;
            }
            None => {
                editor.remove(c.path.as_str()).map_err(ext)?;
            }
        }
    }
    Ok(editor.write().map_err(ext)?.detach())
}

fn commit(
    repo: &gix::Repository,
    reference: &str,
    message: &str,
    tree: ObjectId,
    parents: &[ObjectId],
    author: Option<&str>,
) -> Result<ObjectId> {
    // Commits carry an id, never a real name or email address.
    let who = |name: &str| gix::actor::Signature {
        name: name.into(),
        email: format!("{name}@yggdrasil.invalid").into(),
        time: gix::date::Time::now_utc(),
    };
    let (committer, author) = (who("yggdrasil"), who(author.unwrap_or("yggdrasil")));
    let (mut b1, mut b2) = (
        gix::date::parse::TimeBuf::default(),
        gix::date::parse::TimeBuf::default(),
    );
    let id = repo
        .commit_as(
            committer.to_ref(&mut b1),
            author.to_ref(&mut b2),
            reference,
            message,
            tree,
            parents.iter().copied(),
        )
        .map_err(ext)?;
    Ok(id.detach())
}

/// All files below a tree: the path, the kind of file and its id. A file can
/// become a link and keep its id.
fn list_tree(repo: &gix::Repository, tree: ObjectId) -> Result<BTreeMap<String, File>> {
    let mut out = BTreeMap::new();
    let mut stack = vec![(String::new(), tree)];
    while let Some((prefix, id)) = stack.pop() {
        let tree = repo.find_tree(id).map_err(ext)?;
        for entry in tree.iter() {
            let entry = entry.map_err(ext)?;
            let path = format!("{prefix}{}", entry.filename());
            if entry.mode().is_tree() {
                stack.push((format!("{path}/"), entry.oid().to_owned()));
            } else {
                out.insert(path, (entry.mode().kind(), entry.oid().to_owned()));
            }
        }
    }
    Ok(out)
}

fn changed_paths(repo: &gix::Repository, from: ObjectId, to: ObjectId) -> Result<Vec<String>> {
    let a = list_tree(repo, tree_id_of(repo, from)?)?;
    let b = list_tree(repo, tree_id_of(repo, to)?)?;
    let paths: BTreeSet<&String> = a.keys().chain(b.keys()).collect();
    Ok(paths
        .into_iter()
        .filter(|p| a.get(*p) != b.get(*p))
        .cloned()
        .collect())
}

#[async_trait]
impl Forge for LocalForge {
    async fn head(&self) -> Result<Option<String>> {
        Ok(main_id(&self.repo.to_thread_local())?.map(|id| id.to_string()))
    }

    async fn init(&self, files: Vec<FileChange>, message: &str) -> Result<String> {
        let _guard = self.lock();
        let repo = self.repo.to_thread_local();
        if main_id(&repo)?.is_some() {
            return Err(Error::Conflict(
                "the repository already has a main branch".into(),
            ));
        }
        let tree = write_tree(&repo, None, &files)?;
        Ok(commit(&repo, MAIN, message, tree, &[], None)?.to_string())
    }

    async fn read(&self, rev: &str, path: &str) -> Result<Option<Vec<u8>>> {
        let repo = self.repo.to_thread_local();
        let commit = resolve(&repo, rev)?;
        let tree = repo.find_tree(tree_id_of(&repo, commit)?).map_err(ext)?;
        match tree.lookup_entry_by_path(path).map_err(ext)? {
            Some(entry) if entry.mode().is_blob() => {
                Ok(Some(entry.object().map_err(ext)?.data.clone()))
            }
            _ => Ok(None),
        }
    }

    async fn list(&self, rev: &str) -> Result<Vec<(String, String)>> {
        let repo = self.repo.to_thread_local();
        let commit = resolve(&repo, rev)?;
        Ok(list_tree(&repo, tree_id_of(&repo, commit)?)?
            .into_iter()
            .map(|(path, (kind, id))| {
                let mode = kind.as_octal_str().to_string();
                (path, file_id(&mode, id.to_string()))
            })
            .collect())
    }

    async fn open_pr(&self, new: NewPr) -> Result<PrInfo> {
        let mut meta = self.lock();
        let repo = self.repo.to_thread_local();
        if main_id(&repo)?.is_none() {
            return Err(Error::invalid("the repository has no main branch yet"));
        }
        let base = resolve(&repo, &new.base)?;
        let ref_name = format!("refs/heads/{}", new.branch);
        if branch_id(&repo, &ref_name)?.is_some()
            || meta.prs.values().any(|p| p.info.branch == new.branch)
        {
            return Err(Error::Conflict(format!(
                "branch {} already exists",
                new.branch
            )));
        }
        let tree = write_tree(&repo, Some(tree_id_of(&repo, base)?), &new.changes)?;
        repo.reference(
            ref_name.as_str(),
            base,
            PreviousValue::MustNotExist,
            "branch for pull request",
        )
        .map_err(ext)?;
        let head = commit(
            &repo,
            &ref_name,
            &new.message,
            tree,
            &[base],
            new.author.as_deref(),
        )?;
        meta.next += 1;
        let info = PrInfo {
            id: meta.next.to_string(),
            branch: new.branch,
            title: new.title,
            state: PrState::Open,
            base_commit: base.to_string(),
            head_commit: head.to_string(),
            merged_commit: None,
            url: None,
        };
        meta.prs.insert(
            info.id.clone(),
            LocalPr {
                info: info.clone(),
                body: new.body,
                author: new.author,
                comments: vec![],
            },
        );
        self.save(&meta)?;
        Ok(info)
    }

    async fn find_pr(&self, branch: &str) -> Result<Option<PrInfo>> {
        let meta = self.lock();
        let newest = meta
            .prs
            .values()
            .filter(|p| p.info.branch == branch)
            .max_by_key(|p| p.info.id.parse::<u64>().unwrap_or(0));
        let repo = self.repo.to_thread_local();
        newest.map(|p| now(&repo, p)).transpose()
    }

    async fn get_pr(&self, id: &str) -> Result<PrInfo> {
        let meta = self.lock();
        let pr = meta.prs.get(id);
        let pr = pr.ok_or_else(|| Error::not_found(format!("pull request {id}")))?;
        now(&self.repo.to_thread_local(), pr)
    }

    async fn open_prs(&self) -> Result<Vec<PrInfo>> {
        let meta = self.lock();
        let repo = self.repo.to_thread_local();
        let open = meta.prs.values().filter(|p| p.info.state == PrState::Open);
        let mut prs = open.map(|p| now(&repo, p)).collect::<Result<Vec<_>>>()?;
        prs.retain(|p| p.state == PrState::Open);
        prs.sort_by_key(|p| p.id.parse::<u64>().unwrap_or(0));
        Ok(prs)
    }

    async fn pr_paths(&self, id: &str) -> Result<Vec<String>> {
        let info = self.get_pr(id).await?;
        let repo = self.repo.to_thread_local();
        changed_paths(
            &repo,
            resolve(&repo, &info.base_commit)?,
            resolve(&repo, &info.head_commit)?,
        )
    }

    async fn commit_to_pr(
        &self,
        id: &str,
        head: &str,
        changes: Vec<FileChange>,
        message: &str,
    ) -> Result<String> {
        let mut meta = self.lock();
        let repo = self.repo.to_thread_local();
        let pr = meta
            .prs
            .get_mut(id)
            .ok_or_else(|| Error::not_found(format!("pull request {id}")))?;
        let info = open_now(&repo, pr)?;
        check_head(id, head, &info.head_commit)?;
        let ref_name = format!("refs/heads/{}", info.branch);
        let tip = resolve(&repo, head)?;
        let tree = write_tree(&repo, Some(tree_id_of(&repo, tip)?), &changes)?;
        let head = commit(
            &repo,
            &ref_name,
            message,
            tree,
            &[tip],
            pr.author.as_deref(),
        )?;
        pr.info.head_commit = head.to_string();
        self.save(&meta)?;
        Ok(head.to_string())
    }

    async fn set_body(&self, id: &str, body: &str) -> Result<()> {
        let mut meta = self.lock();
        meta.prs
            .get_mut(id)
            .ok_or_else(|| Error::not_found(format!("pull request {id}")))?
            .body = body.to_string();
        self.save(&meta)
    }

    async fn comment(&self, id: &str, text: &str) -> Result<()> {
        let mut meta = self.lock();
        meta.prs
            .get_mut(id)
            .ok_or_else(|| Error::not_found(format!("pull request {id}")))?
            .comments
            .push(text.to_string());
        self.save(&meta)
    }

    async fn merge(&self, seen: &PrInfo, message: &str) -> Result<Merged> {
        let id = &seen.id;
        let mut meta = self.lock();
        let repo = self.repo.to_thread_local();
        let pr = meta
            .prs
            .get_mut(id)
            .ok_or_else(|| Error::not_found(format!("pull request {id}")))?;
        let mut info = open_now(&repo, pr)?;
        check_head(id, &seen.head_commit, &info.head_commit)?;
        if seen.base_commit != info.base_commit {
            return Err(other_base(id));
        }
        let ref_name = format!("refs/heads/{}", info.branch);
        let head = resolve(&repo, &info.head_commit)?;
        let base = resolve(&repo, &info.base_commit)?;
        let main = main_id(&repo)?.ok_or_else(|| Error::internal("main branch vanished"))?;

        let tree = if main == base {
            tree_id_of(&repo, head)?
        } else {
            // The main branch moved. Take each file that the pull request
            // changed, unless the main branch changed the same file too.
            let base_files = list_tree(&repo, tree_id_of(&repo, base)?)?;
            let head_files = list_tree(&repo, tree_id_of(&repo, head)?)?;
            let main_files = list_tree(&repo, tree_id_of(&repo, main)?)?;
            let mut editor = repo.edit_tree(tree_id_of(&repo, main)?).map_err(ext)?;
            let paths: BTreeSet<&String> = base_files.keys().chain(head_files.keys()).collect();
            for path in paths {
                let (b, h, m) = (
                    base_files.get(path),
                    head_files.get(path),
                    main_files.get(path),
                );
                if b == h || m == h {
                    continue;
                }
                if m != b {
                    return Ok(Merged::Conflict);
                }
                match h {
                    Some((kind, id)) => editor.upsert(path.as_str(), *kind, *id).map_err(ext)?,
                    None => editor.remove(path.as_str()).map_err(ext)?,
                };
            }
            editor.write().map_err(ext)?.detach()
        };
        let merged = commit(&repo, MAIN, message, tree, &[main, head], None)?;
        info.state = PrState::Merged;
        info.merged_commit = Some(merged.to_string());
        pr.info = info;
        // The branch goes last. An open pull request without a branch counts as
        // closed, so after a stop in between this one would count as refused.
        self.save(&meta)?;
        if let Some(r) = repo.try_find_reference(ref_name.as_str()).map_err(ext)? {
            r.delete().map_err(ext)?;
        }
        Ok(Merged::Done(merged.to_string()))
    }

    async fn close(&self, id: &str) -> Result<()> {
        let mut meta = self.lock();
        let repo = self.repo.to_thread_local();
        let pr = meta
            .prs
            .get_mut(id)
            .ok_or_else(|| Error::not_found(format!("pull request {id}")))?;
        if pr.info.state == PrState::Open {
            pr.info = now(&repo, pr)?;
            pr.info.state = PrState::Closed;
            let ref_name = format!("refs/heads/{}", pr.info.branch);
            if let Some(r) = repo.try_find_reference(ref_name.as_str()).map_err(ext)? {
                r.delete().map_err(ext)?;
            }
            self.save(&meta)?;
        }
        Ok(())
    }
}
