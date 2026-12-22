//! What the forges behind an HTTP API share: the token, web addresses,
//! commit identities, and the comparison of two commits.

use crate::local::check_path;
use async_trait::async_trait;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Mutex, MutexGuard};
use std::time::Duration;
use ygg_core::ports::{PrInfo, PrState};
use ygg_core::repo::FileChange;
use ygg_core::{Error, Result};
use ygg_http::reqwest::header::HeaderValue;
use ygg_http::reqwest::{Client, Method, RequestBuilder, Url};

/// How long one request may take. A merge of a big repository is slow.
pub(crate) const TIMEOUT: Duration = Duration::from_secs(60);
/// How long a merge waits while the forge still checks for conflicts. The
/// forge starts again each time the main branch moves.
pub(crate) const MERGE_PATIENCE: Duration = Duration::from_secs(30);
/// How long a merge waits when the main branch moves again and again.
pub(crate) const MERGE_LIMIT: Duration = Duration::from_secs(120);
/// The name on commits that nobody asked for by name.
pub(crate) const SERVICE: &str = "yggdrasil";
/// The mail domain of all commits. It can never receive mail (RFC 2606).
const MAIL_DOMAIN: &str = "yggdrasil.invalid";
/// After this many single folders, [`diff`] reads both trees at once.
const DIFF_FOLDERS: usize = 48;

/// The repository behind an HTTP API: address, token and client.
pub(crate) struct Api {
    client: Client,
    root: Url,
    token: HeaderValue,
    headers: Vec<(&'static str, &'static str)>,
}

impl Api {
    /// `root` is the address of the API. `scheme` is the word before the
    /// token in the `Authorization` header.
    pub(crate) fn new(
        root: &str,
        scheme: &str,
        token_env: &str,
        env: impl Fn(&str) -> Option<String>,
        headers: Vec<(&'static str, &'static str)>,
    ) -> Result<Self> {
        let root =
            Url::parse(root).map_err(|e| Error::invalid(format!("forge address {root:?}: {e}")))?;
        if !matches!(root.scheme(), "http" | "https") {
            return Err(Error::invalid(
                "the forge address must start with http:// or https://",
            ));
        }
        if !root.username().is_empty() || root.password().is_some() {
            return Err(Error::invalid(
                "the forge address must not hold a password: use token_env",
            ));
        }
        if root.query().is_some() || root.fragment().is_some() {
            return Err(Error::invalid(
                "the forge address must not have a part after ? or #",
            ));
        }
        let token = env(token_env)
            .map(|t| t.trim().to_string())
            .filter(|t| !t.is_empty())
            .ok_or_else(|| {
                Error::invalid(format!("the environment variable {token_env} is not set"))
            })?;
        // The error must not show the token.
        let mut token = HeaderValue::from_str(&format!("{scheme} {token}")).map_err(|_| {
            Error::invalid(format!(
                "the value of {token_env} has characters that a token cannot have"
            ))
        })?;
        token.set_sensitive(true);
        Ok(Self {
            client: ygg_http::client(TIMEOUT),
            root,
            token,
            headers,
        })
    }

    /// The address of an API path. Each part is one path segment, or several
    /// when it is a file path or branch name: a `/` inside stays a separator.
    pub(crate) fn url(&self, parts: &[&str], query: &[(&str, &str)]) -> Url {
        let mut url = self.root.clone();
        let mut path = url.path().trim_end_matches('/').to_string();
        for part in parts {
            for segment in part.split('/') {
                path.push('/');
                path.push_str(&escape(segment));
            }
        }
        url.set_path(&path);
        if !query.is_empty() {
            url.query_pairs_mut().extend_pairs(query);
        }
        url
    }

    /// A request with the token and the fixed headers.
    pub(crate) fn request(&self, method: Method, url: Url) -> RequestBuilder {
        let mut r = self
            .client
            .request(method, url)
            .header("authorization", self.token.clone());
        for (name, value) in &self.headers {
            r = r.header(*name, *value);
        }
        r
    }
}

/// One path segment with every special byte written as `%XX`. The `Url` type
/// has a function for this, but it drops tabs and line breaks. Then a file
/// with such a name would show the content of another file.
pub(crate) fn escape(segment: &str) -> String {
    let mut out = String::with_capacity(segment.len());
    for b in segment.bytes() {
        if b.is_ascii_alphanumeric() || b"-._~".contains(&b) {
            out.push(b.into());
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// The head commit of each open pull request that the caller has seen.
///
/// The merge bot reads a pull request, reviews it, and merges it or adds a
/// commit. A review takes a while. Someone can push to the branch in this
/// time, and nobody has reviewed that. So a merge and a new commit are only
/// for the head commit that the caller knows. A pull request that this
/// process has never read has no such limit.
#[derive(Default)]
pub(crate) struct Seen(Mutex<HashMap<String, String>>);

impl Seen {
    fn lock(&self) -> MutexGuard<'_, HashMap<String, String>> {
        self.0.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// The caller gets this pull request. Gives it back.
    pub(crate) fn show(&self, info: PrInfo) -> PrInfo {
        if info.state == PrState::Open {
            self.set(&info.id, &info.head_commit);
        } else {
            self.forget(&info.id);
        }
        info
    }

    /// The pull request is finished.
    pub(crate) fn forget(&self, id: &str) {
        self.lock().remove(id);
    }

    /// The caller knows this head commit, because it is our own.
    pub(crate) fn set(&self, id: &str, head: &str) {
        self.lock().insert(id.to_string(), head.to_string());
    }

    /// An error when the head commit is not the one that the caller knows.
    pub(crate) fn check(&self, id: &str, head: &str) -> Result<()> {
        match self.lock().get(id) {
            Some(known) if known != head => Err(Error::Conflict(format!(
                "pull request {id} has new commits since the last look at it"
            ))),
            _ => Ok(()),
        }
    }
}

/// Check the parts of a repository address in a configuration.
pub(crate) fn check_names(owner: &str, repo: &str, branch: &str) -> Result<()> {
    for (what, name) in [("owner", owner), ("repo", repo)] {
        if name.is_empty() || name.contains('/') || name == "." || name == ".." {
            return Err(Error::invalid(format!("bad forge {what} {name:?}")));
        }
    }
    check_branch(branch)
}

/// Check that a branch name is safe to put into an address. The forge
/// checks the finer rules of Git.
pub(crate) fn check_branch(branch: &str) -> Result<()> {
    check_path(branch).map_err(|_| Error::invalid(format!("bad branch name {branch:?}")))
}

/// True when `rev` is a full commit id (SHA-1 or SHA-256), not a branch name.
pub(crate) fn is_commit_id(rev: &str) -> bool {
    matches!(rev.len(), 40 | 64) && rev.bytes().all(|b| b.is_ascii_hexdigit())
}

/// The API id of a pull request. Ids of forges are numbers.
pub(crate) fn number(id: &str) -> Result<u64> {
    id.parse()
        .map_err(|_| Error::not_found(format!("pull request {id}")))
}

/// True when an error of `ygg_http` came from this HTTP status. The text of
/// the server follows after the status, so only the first one counts.
pub(crate) fn is_status(e: &Error, status: u16) -> bool {
    e.to_string()
        .split_once("HTTP ")
        .is_some_and(|(_, rest)| rest.starts_with(&format!("{status} ")))
}

/// The changes by path. When a path is there twice, the last one counts.
pub(crate) fn by_path(changes: Vec<FileChange>) -> Result<BTreeMap<String, Option<Vec<u8>>>> {
    let mut out = BTreeMap::new();
    for c in changes {
        check_path(&c.path)?;
        out.insert(c.path, c.content);
    }
    Ok(out)
}

/// Name and address for the author of a commit. The address is made from the
/// id and belongs to nobody. Characters that Git cannot store are removed.
pub(crate) fn identity(author: Option<&str>) -> (String, String) {
    let name: String = author
        .unwrap_or(SERVICE)
        .chars()
        .filter(|c| !c.is_control() && !matches!(c, '<' | '>'))
        .take(80)
        .collect();
    let name = name
        .trim_matches(|c: char| c.is_whitespace() || ".,:;\"'\\".contains(c))
        .to_string();
    let name = if name.is_empty() {
        SERVICE.to_string()
    } else {
        name
    };
    let mailbox: String = name
        .chars()
        .map(|c| {
            if c.is_whitespace() || c == '@' {
                '-'
            } else {
                c
            }
        })
        .collect();
    (name, format!("{mailbox}@{MAIL_DOMAIN}"))
}

/// The author id in a commit that Yggdrasil made. `None` for other commits:
/// their author is a person, and we do not copy personal data.
pub(crate) fn author_of(name: &str, email: &str) -> Option<String> {
    (email.ends_with(&format!("@{MAIL_DOMAIN}")) && name != SERVICE).then(|| name.to_string())
}

/// A message as title (the first line) and the rest.
pub(crate) fn split_message(message: &str) -> (&str, &str) {
    let message = message.trim();
    match message.split_once('\n') {
        Some((title, rest)) => (title.trim_end(), rest.trim_start_matches(['\r', '\n'])),
        None => (message, ""),
    }
}

/// One entry of a Git tree.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Entry {
    /// Path below the tree that was read.
    pub(crate) path: String,
    /// Object id.
    pub(crate) id: String,
    /// True for a folder.
    pub(crate) folder: bool,
}

/// Read access to the Git trees of a repository.
#[async_trait]
pub(crate) trait Trees: Send + Sync {
    /// The entries directly in a tree. `id` is a tree id or a commit id.
    async fn folder(&self, id: &str) -> Result<Vec<Entry>>;
    /// All files below a commit: path and blob id.
    async fn files(&self, commit: &str) -> Result<Vec<(String, String)>>;
}

/// The blob id of a file before and after. `None`: the file is not there.
pub(crate) type Change = (Option<String>, Option<String>);

/// The files that differ between two commits, in path order.
///
/// It reads only the folders that differ, like `git diff-tree`. This is
/// exact: object ids never lie. The "changed files" lists of the forges are
/// limited in length, show renames as one entry, and can be a moment behind
/// the branch, so the merge bot could miss a file.
pub(crate) async fn diff(
    trees: &dyn Trees,
    from: &str,
    to: &str,
) -> Result<BTreeMap<String, Change>> {
    let mut out = BTreeMap::new();
    if from == to {
        return Ok(out);
    }
    let mut read = 0;
    let mut stack = vec![(String::new(), Some(from.to_string()), Some(to.to_string()))];
    while let Some((prefix, a, b)) = stack.pop() {
        read += 1;
        if read > DIFF_FOLDERS {
            // A big change: two full lists are faster than many folders.
            let (a, b) = tokio::try_join!(trees.files(from), trees.files(to))?;
            return Ok(diff_lists(a, b));
        }
        let (a, b) = tokio::try_join!(open(trees, a), open(trees, b))?;
        let names: HashSet<&String> = a.keys().chain(b.keys()).collect();
        for name in names {
            let (x, y) = (a.get(name), b.get(name));
            if x == y {
                continue;
            }
            let path = format!("{prefix}{name}");
            let folder = |e: Option<&Entry>| e.filter(|e| e.folder).map(|e| e.id.clone());
            let file = |e: Option<&Entry>| e.filter(|e| !e.folder).map(|e| e.id.clone());
            let (fx, fy) = (file(x), file(y));
            if fx != fy {
                out.insert(path.clone(), (fx, fy));
            }
            let (dx, dy) = (folder(x), folder(y));
            if dx != dy {
                stack.push((format!("{path}/"), dx, dy));
            }
        }
    }
    Ok(out)
}

async fn open(trees: &dyn Trees, id: Option<String>) -> Result<BTreeMap<String, Entry>> {
    Ok(match id {
        Some(id) => trees
            .folder(&id)
            .await?
            .into_iter()
            .map(|e| (e.path.clone(), e))
            .collect(),
        None => BTreeMap::new(),
    })
}

fn diff_lists(a: Vec<(String, String)>, b: Vec<(String, String)>) -> BTreeMap<String, Change> {
    let mut out: BTreeMap<String, Change> =
        a.into_iter().map(|(p, id)| (p, (Some(id), None))).collect();
    for (path, id) in b {
        out.entry(path).or_insert((None, None)).1 = Some(id);
    }
    out.retain(|_, (a, b)| a != b);
    out
}

/// True when the main branch changed a file that the pull request changes
/// too, and in another way. `git merge` could still mix the two texts line by
/// line, but then nobody has reviewed the result. The caller builds the
/// change again on the new main branch instead.
pub(crate) async fn overlaps(
    trees: &dyn Trees,
    base: &str,
    head: &str,
    main: &str,
) -> Result<bool> {
    if base == main {
        return Ok(false);
    }
    let (ours, theirs) = tokio::try_join!(diff(trees, base, head), diff(trees, base, main))?;
    let same_file = ours
        .iter()
        .any(|(path, (_, new))| theirs.get(path).is_some_and(|(_, m)| m != new));
    Ok(same_file || blocks(&ours, &theirs) || blocks(&theirs, &ours))
}

/// True when a file of `a` is where a file of `b` needs a folder.
fn blocks(a: &BTreeMap<String, Change>, b: &BTreeMap<String, Change>) -> bool {
    b.iter()
        .filter(|(_, (_, new))| new.is_some())
        .any(|(path, _)| {
            path.match_indices('/')
                .any(|(end, _)| a.get(&path[..end]).is_some_and(|(_, new)| new.is_some()))
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn api(url: &str, token: Option<&str>) -> Result<Api> {
        let token = token.map(str::to_string);
        Api::new(
            url,
            "Bearer",
            "FORGE_TOKEN",
            |name| {
                assert_eq!(name, "FORGE_TOKEN");
                token.clone()
            },
            vec![],
        )
    }

    #[test]
    fn addresses_are_escaped_and_keep_a_sub_path() {
        let a = api("https://git.example.com/forge/", Some("t")).unwrap();
        assert_eq!(
            a.url(
                &["repos", "acme", "contents", "a b/c#d?/%2e/ñ.md"],
                &[("ref", "x&y")]
            )
            .as_str(),
            "https://git.example.com/forge/repos/acme/contents/a%20b/c%23d%3F/%252e/%C3%B1.md?ref=x%26y"
        );
        let a = api("https://git.example.com", Some("t")).unwrap();
        assert_eq!(
            a.url(&["user"], &[]).as_str(),
            "https://git.example.com/user"
        );
    }

    #[test]
    fn names_with_control_characters_stay_different() {
        let a = api("https://git.example.com/api", Some("t")).unwrap();
        let of = |path: &str| a.url(&["contents", path], &[]).to_string();
        assert_eq!(
            of("a\tb\n/\r"),
            "https://git.example.com/api/contents/a%09b%0A/%0D"
        );
        assert_ne!(of("a\tb"), of("ab"));
    }

    #[test]
    fn only_the_first_status_counts() {
        let e = Error::Conflict(
            "merge: HTTP 409 Conflict: the hook said HTTP 405 Method Not Allowed".into(),
        );
        assert!(is_status(&e, 409));
        assert!(!is_status(&e, 405) && !is_status(&e, 40));
        assert!(!is_status(&Error::external("merge: connection reset"), 409));
    }

    #[test]
    fn bad_settings_are_refused_without_showing_the_token() {
        assert!(api("https://git.example.com/?a=b", Some("t")).is_err());
        assert!(api("https://git.example.com/#x", Some("t")).is_err());
        assert!(api("https://git.example.com", None).is_err());
        assert!(api("https://git.example.com", Some("  ")).is_err());
        assert!(api("ftp://git.example.com", Some("t")).is_err());
        assert!(api("https://me:pw@git.example.com", Some("t")).is_err());
        assert!(api("not an address", Some("t")).is_err());
        let Err(e) = api("https://git.example.com", Some("abc\ndef")) else {
            panic!("a line break is not a token")
        };
        assert!(!e.to_string().contains("abc"), "{e}");
        let r = api("https://git.example.com", Some(" abc\n")).unwrap();
        let r = r.request(Method::GET, r.url(&[], &[]));
        assert!(!format!("{r:?}").contains("abc"), "{r:?}");
        for (o, r, b) in [
            ("", "r", "main"),
            ("a/b", "r", "main"),
            ("a", "..", "main"),
            ("a", "r", ""),
        ] {
            assert!(check_names(o, r, b).is_err());
        }
        check_names("acme", "tree", "release/1").unwrap();
    }

    #[test]
    fn identities_are_safe_for_git() {
        assert_eq!(
            identity(Some("emp-123")),
            ("emp-123".into(), "emp-123@yggdrasil.invalid".into())
        );
        assert_eq!(identity(None).0, "yggdrasil");
        assert_eq!(identity(Some(" <>\n")).0, "yggdrasil");
        assert_eq!(identity(Some("...")).0, "yggdrasil");
        let (name, mail) = identity(Some("担当 7 <x@example.com>\nother"));
        assert_eq!(name, "担当 7 x@example.comother");
        assert_eq!(mail, "担当-7-x-example.comother@yggdrasil.invalid");
        assert_eq!(
            author_of("emp-1", "emp-1@yggdrasil.invalid").as_deref(),
            Some("emp-1")
        );
        assert_eq!(author_of("A Person", "a@example.com"), None);
    }

    #[test]
    fn messages_split_into_title_and_text() {
        assert_eq!(split_message("one"), ("one", ""));
        assert_eq!(
            split_message("one\n\ntwo\n\nthree\n"),
            ("one", "two\n\nthree")
        );
        assert_eq!(split_message("one\r\n\r\ntwo"), ("one", "two"));
    }

    /// Two commits, `a` and `b`, given as file lists. A folder id is
    /// `<commit>:<prefix>`; equal folders do not get equal ids, so the
    /// comparison reads everything. That is the worst case.
    struct Fake {
        a: Vec<(String, String)>,
        b: Vec<(String, String)>,
        full: AtomicUsize,
    }

    #[async_trait]
    impl Trees for Fake {
        async fn folder(&self, id: &str) -> Result<Vec<Entry>> {
            let (commit, prefix) = id.split_once(':').unwrap_or((id, ""));
            let files = if commit == "a" { &self.a } else { &self.b };
            let mut out: BTreeMap<String, Entry> = BTreeMap::new();
            for (path, blob) in files {
                let Some(rest) = path.strip_prefix(prefix) else {
                    continue;
                };
                let (name, folder) = match rest.split_once('/') {
                    Some((name, _)) => (name, true),
                    None => (rest, false),
                };
                out.insert(
                    name.to_string(),
                    Entry {
                        path: name.to_string(),
                        id: if folder {
                            format!("{commit}:{prefix}{name}/")
                        } else {
                            blob.clone()
                        },
                        folder,
                    },
                );
            }
            Ok(out.into_values().collect())
        }
        async fn files(&self, commit: &str) -> Result<Vec<(String, String)>> {
            self.full.fetch_add(1, Ordering::SeqCst);
            Ok(if commit == "a" { &self.a } else { &self.b }.clone())
        }
    }

    fn fake(a: &[(&str, &str)], b: &[(&str, &str)]) -> Fake {
        let own = |l: &[(&str, &str)]| {
            l.iter()
                .map(|(p, i)| (p.to_string(), i.to_string()))
                .collect()
        };
        Fake {
            a: own(a),
            b: own(b),
            full: AtomicUsize::new(0),
        }
    }

    #[tokio::test]
    async fn diff_finds_new_changed_and_deleted_files() {
        let f = fake(
            &[
                ("same", "1"),
                ("d/same", "1"),
                ("d/changed", "1"),
                ("d/gone", "1"),
                ("swap/x", "1"),
                ("flip", "1"),
            ],
            &[
                ("same", "1"),
                ("d/same", "1"),
                ("d/changed", "2"),
                ("new/deep/file", "1"),
                ("swap", "1"),
                ("flip/y", "1"),
            ],
        );
        let d = diff(&f, "a", "b").await.unwrap();
        let some = |s: &str| Some(s.to_string());
        let expected: BTreeMap<String, Change> = [
            ("d/changed", (some("1"), some("2"))),
            ("d/gone", (some("1"), None)),
            ("new/deep/file", (None, some("1"))),
            // A folder that became a file, and the other way round.
            ("swap", (None, some("1"))),
            ("swap/x", (some("1"), None)),
            ("flip", (some("1"), None)),
            ("flip/y", (None, some("1"))),
        ]
        .into_iter()
        .map(|(p, c)| (p.to_string(), c))
        .collect();
        assert_eq!(d, expected);
        assert_eq!(f.full.load(Ordering::SeqCst), 0);
        assert!(diff(&f, "a", "a").await.unwrap().is_empty());
    }

    #[test]
    fn a_file_blocks_a_folder_with_the_same_name() {
        let new = |paths: &[&str]| -> BTreeMap<String, Change> {
            paths
                .iter()
                .map(|p| (p.to_string(), (None, Some("1".to_string()))))
                .collect()
        };
        assert!(blocks(&new(&["a/b"]), &new(&["a/b/c/d"])));
        assert!(!blocks(&new(&["a/b/c/d"]), &new(&["a/b"])));
        assert!(!blocks(&new(&["a/b"]), &new(&["a/bc", "a/b-/c", "b"])));
        let gone = BTreeMap::from([("a".to_string(), (Some("1".to_string()), None))]);
        assert!(
            !blocks(&gone, &new(&["a/b"])),
            "a deleted file blocks nothing"
        );
        assert!(!blocks(
            &new(&["a"]),
            &BTreeMap::from([("a/b".to_string(), gone["a"].clone())])
        ));
    }

    #[tokio::test]
    async fn a_big_diff_reads_full_lists_and_gives_the_same_answer() {
        let a: Vec<(String, String)> = (0..500)
            .map(|i| (format!("tree/{i}/cards.jsonl"), "1".to_string()))
            .collect();
        let mut b = a.clone();
        b[7].1 = "2".into();
        b.remove(400);
        let f = Fake {
            a,
            b,
            full: AtomicUsize::new(0),
        };
        let d = diff(&f, "a", "b").await.unwrap();
        assert_eq!(
            d.keys().collect::<Vec<_>>(),
            ["tree/400/cards.jsonl", "tree/7/cards.jsonl"]
        );
        assert_eq!(f.full.load(Ordering::SeqCst), 2);
    }
}
