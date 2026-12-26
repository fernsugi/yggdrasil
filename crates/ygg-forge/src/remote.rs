//! What the forges behind an HTTP API share: the token, web addresses,
//! commit identities, and the comparison of two commits.

use crate::local::check_path;
use async_trait::async_trait;
use std::collections::{BTreeMap, HashSet};
use std::time::Duration;
use ygg_core::env::variable;
use ygg_core::ports::PrInfo;
use ygg_core::repo::FileChange;
use ygg_core::{Error, Result};
use ygg_http::reqwest::header::HeaderValue;
use ygg_http::reqwest::{Client, Method, RequestBuilder, Url};

/// How long one request may take. A merge of a big repository is slow.
pub(crate) const TIMEOUT: Duration = Duration::from_secs(60);
/// How long one request that only reads may take. People and AI tools wait for
/// some of them, also when the forge takes connections but does not answer.
const READ_TIMEOUT: Duration = Duration::from_secs(15);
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
/// A branch with more commits than this is not merged as it is.
pub(crate) const MOST_COMMITS: usize = 1_000;
/// Nor one that took in the main branch, or others, more often than this.
const MOST_BASES: usize = 20;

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
        // The errors do not repeat the address: it could hold a password.
        let root = Url::parse(root).map_err(|e| {
            Error::invalid(format!(
                "the forge address is not a URL ({e}), write it like https://git.example.com"
            ))
        })?;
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
                let variable = variable("token_env", token_env);
                Error::invalid(format!("{variable} is not set or empty"))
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
        let time = if method == Method::GET {
            READ_TIMEOUT
        } else {
            TIMEOUT
        };
        let mut r = self
            .client
            .request(method, url)
            .timeout(time)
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

/// Did the forge say no to a new pull request, so that there is none? After a
/// lost answer, it says that the pull request exists already.
pub(crate) fn is_refusal(e: &Error) -> bool {
    match e {
        Error::Conflict(m) => !m.contains("already exists"),
        e => !e.is_retryable(),
    }
}

/// Nobody knows if the forge made the pull request. Its branch must stay: the
/// forge closes a pull request that has no branch.
pub(crate) fn not_known(branch: &str, e: &Error) -> Error {
    tracing::warn!(branch, error = %e, "a pull request can be there or not: its branch stays");
    Error::external(format!(
        "the forge does not say if it made the pull request: {e}"
    ))
}

/// The list of files that the caller has seen does not start where a merge
/// would start. The next look shows the right one.
pub(crate) fn other_base(id: &str) -> Error {
    Error::Conflict(format!(
        "the files that pull request {id} changes are not the ones of the last look at it"
    ))
}

/// One entry of a Git tree.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Entry {
    /// Path below the tree that was read.
    pub(crate) path: String,
    /// The object id of a folder, or the [`file_id`] of a file.
    pub(crate) id: String,
    /// True for a folder.
    pub(crate) folder: bool,
}

/// What stands for a file in comparisons. The id of an object does not tell
/// its mode: a file can become a link and keep its id, and then nobody can
/// read it any more. So what is not a plain file gets its mode in front.
pub(crate) fn file_id(mode: &str, id: String) -> String {
    match mode {
        "" | "100644" => id,
        mode => format!("{mode}:{id}"),
    }
}

/// The object id in a [`file_id`].
pub(crate) fn object_id(file: &str) -> &str {
    file.rsplit_once(':').map_or(file, |(_, id)| id)
}

/// Read access to the Git trees of a repository.
#[async_trait]
pub(crate) trait Trees: Send + Sync {
    /// The entries directly in a tree. `id` is a tree id or a commit id.
    async fn folder(&self, id: &str) -> Result<Vec<Entry>>;
    /// All files below a commit: path and [`file_id`].
    async fn files(&self, commit: &str) -> Result<Vec<(String, String)>>;
    /// The commits in the history of `head` that are not in the history of
    /// `main`. `None`: there are too many to look at.
    async fn own_commits(&self, main: &str, head: &str) -> Result<Option<Vec<Own>>>;
    /// True when `commit` is in the history of `tip`.
    async fn is_part_of(&self, commit: &str, tip: &str) -> Result<bool>;
}

/// A commit: its id and its parents.
pub(crate) type Own = (String, Vec<String>);

/// The [`file_id`] of a file before and after. `None`: the file is not there.
pub(crate) type Change = (Option<String>, Option<String>);

/// The files that differ between two commits, in path order.
///
/// It reads only the folders that differ, like `git diff-tree`. This is
/// exact: the ids never lie. The "changed files" lists of the forges are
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

/// Where a branch left the main branch.
pub(crate) struct Base {
    pub(crate) commit: String,
    /// There is no second one. When somebody merged something into the branch,
    /// there can be several.
    pub(crate) only: bool,
}

/// Find the commit where `head` left the main branch. `None`: the branch has
/// too many commits.
pub(crate) async fn base_of(trees: &dyn Trees, main: &str, head: &str) -> Result<Option<Base>> {
    let Some(own) = trees.own_commits(main, head).await? else {
        return Ok(None);
    };
    let found = |commit: &str, only| {
        let commit = commit.to_string();
        Ok(Some(Base { commit, only }))
    };
    if own.is_empty() {
        // The main branch has all of it.
        return found(head, true);
    }
    let ids: HashSet<&str> = own.iter().map(|(id, _)| id.as_str()).collect();
    let parents = own.iter().flat_map(|(_, parents)| parents);
    let left: HashSet<&str> = parents.map(String::as_str).collect();
    let left: Vec<&str> = left.difference(&ids).copied().collect();
    // One of them counts when it has all others in its history.
    let Some(mut last) = left.first().copied().filter(|_| left.len() <= MOST_BASES) else {
        return Ok(None);
    };
    for commit in &left[1..] {
        if !trees.is_part_of(commit, last).await? {
            last = commit;
        }
    }
    for commit in left.iter().filter(|c| **c != last) {
        if !trees.is_part_of(commit, last).await? {
            return found(last, false);
        }
    }
    found(last, true)
}

/// What a merge would do.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Check {
    /// It brings in what the caller has seen, and nothing else.
    Fine,
    /// Nobody can know the result before. The caller builds the change again on
    /// the new main branch instead.
    Conflict,
    /// The changes count from this commit, and not from the one that the caller
    /// has seen. A file that the branch set back to an old text is in the merge,
    /// but it is not among the files that the caller has seen.
    OtherBase(String),
}

/// Would a merge bring in what the caller has seen, and nothing else?
///
/// The main branch can have several commits where the branch left it. A forge
/// shows one of them, and the list of changed files starts there. But `git
/// merge` uses all of them, so it could bring in a file that no list shows.
pub(crate) async fn check_merge(trees: &dyn Trees, seen: &PrInfo, main: &str) -> Result<Check> {
    let head = &seen.head_commit;
    let base = match base_of(trees, main, head).await? {
        Some(base) if base.only => base.commit,
        _ => return Ok(Check::Conflict),
    };
    if base != seen.base_commit {
        return Ok(Check::OtherBase(base));
    }
    Ok(match overlaps(trees, &base, head, main).await? {
        true => Check::Conflict,
        false => Check::Fine,
    })
}

/// True when the main branch changed a file that the pull request changes
/// too, and in another way. `git merge` could still mix the two texts line by
/// line, but then nobody has reviewed the result.
async fn overlaps(trees: &dyn Trees, base: &str, head: &str, main: &str) -> Result<bool> {
    if base == main {
        // The result is exactly what the branch has now.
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

    #[test]
    fn a_request_that_only_reads_does_not_wait_long() {
        let env = |_: &str| Some("x".to_string());
        let api = Api::new("https://git.example.com", "token", "T", env, vec![]).unwrap();
        let time = |method| {
            let request = api.request(method, api.url(&["x"], &[])).build().unwrap();
            request.timeout().copied()
        };
        assert_eq!(time(Method::GET), Some(READ_TIMEOUT));
        assert_eq!(time(Method::POST), Some(TIMEOUT));
        assert_eq!(time(Method::DELETE), Some(TIMEOUT));
    }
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
        let Err(e) = api("https//me:pw@git.example.com", Some("t")) else {
            panic!("this is not an address")
        };
        assert!(!e.to_string().contains("pw"), "{e}");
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
        async fn own_commits(&self, _: &str, _: &str) -> Result<Option<Vec<Own>>> {
            unimplemented!("there are only two commits")
        }
        async fn is_part_of(&self, _: &str, _: &str) -> Result<bool> {
            unimplemented!("there are only two commits")
        }
    }

    /// Commits with their parents and their files. All files are in one folder.
    #[derive(Default)]
    struct History(BTreeMap<String, (Vec<String>, BTreeMap<String, String>)>);

    impl History {
        /// A commit has the files of its first parent, with these changes.
        fn commit(mut self, id: &str, parents: &[&str], files: &[(&str, &str)]) -> Self {
            let first = parents.first().map(|p| self.0[*p].1.clone());
            let mut all = first.unwrap_or_default();
            all.extend(files.iter().map(|(p, i)| (p.to_string(), i.to_string())));
            let parents = parents.iter().map(|p| p.to_string()).collect();
            self.0.insert(id.into(), (parents, all));
            self
        }

        fn past(&self, tip: &str) -> HashSet<String> {
            let mut out = HashSet::new();
            let mut todo = vec![tip.to_string()];
            while let Some(id) = todo.pop() {
                todo.extend(self.0[&id].0.clone());
                out.insert(id);
            }
            out
        }

        async fn check(&self, base: &str, head: &str, main: &str) -> Check {
            let text = String::new;
            let seen = PrInfo {
                id: "1".into(),
                branch: text(),
                title: text(),
                state: ygg_core::ports::PrState::Open,
                base_commit: base.into(),
                head_commit: head.into(),
                merged_commit: None,
                url: None,
            };
            check_merge(self, &seen, main).await.unwrap()
        }
    }

    #[async_trait]
    impl Trees for History {
        async fn folder(&self, id: &str) -> Result<Vec<Entry>> {
            let files = self.files(id).await?.into_iter();
            Ok(files
                .map(|(path, id)| Entry {
                    path,
                    id,
                    folder: false,
                })
                .collect())
        }
        async fn files(&self, commit: &str) -> Result<Vec<(String, String)>> {
            Ok(self.0[commit].1.clone().into_iter().collect())
        }
        async fn own_commits(&self, main: &str, head: &str) -> Result<Option<Vec<Own>>> {
            let own = self.past(head).into_iter();
            let known = self.past(main);
            let own: Vec<Own> = own
                .filter(|id| !known.contains(id))
                .map(|id| (id.clone(), self.0[&id].0.clone()))
                .collect();
            Ok(Some(own).filter(|own| own.len() <= 5))
        }
        async fn is_part_of(&self, commit: &str, tip: &str) -> Result<bool> {
            Ok(self.past(tip).contains(commit))
        }
    }

    #[tokio::test]
    async fn a_merge_brings_in_only_what_was_seen() {
        let h = History::default()
            .commit("start", &[], &[("f", "old"), ("g", "old")])
            .commit("one", &["start"], &[("f", "new")])
            .commit("main", &["start", "one"], &[("f", "new")]);
        // The usual case: one commit on the main branch of its time.
        let h = h.commit("two", &["start"], &[("g", "new")]);
        assert_eq!(h.check("start", "two", "start").await, Check::Fine);
        assert_eq!(h.check("start", "two", "main").await, Check::Fine);
        // The same file, in another way.
        let h = h.commit("three", &["start"], &[("f", "other")]);
        assert_eq!(h.check("start", "three", "start").await, Check::Fine);
        assert_eq!(h.check("start", "three", "main").await, Check::Conflict);
        // It took in the newer main branch, and the caller knows that.
        let h = h.commit("four", &["two", "main"], &[("f", "new")]);
        assert_eq!(h.check("main", "four", "main").await, Check::Fine);
        let moved = |base: &str| Check::OtherBase(base.to_string());
        assert_eq!(h.check("start", "four", "main").await, moved("main"));

        // It sets back what `one` changed. Compared with the start, that is no
        // change. But the merge does it.
        let h = h.commit("back", &["one"], &[("f", "old"), ("g", "new")]);
        let seen = diff(&h, "start", "back").await.unwrap();
        assert_eq!(seen.into_keys().collect::<Vec<_>>(), ["g"]);
        assert_eq!(h.check("start", "back", "start").await, Check::Fine);
        assert_eq!(h.check("start", "back", "main").await, moved("one"));
        assert_eq!(h.check("one", "back", "main").await, Check::Fine);

        // Everything is on the main branch already.
        assert_eq!(h.check("start", "one", "main").await, moved("one"));
        assert_eq!(h.check("one", "one", "main").await, Check::Fine);
    }

    #[tokio::test]
    async fn a_branch_with_a_crossed_history_does_not_merge() {
        let h = History::default()
            .commit("start", &[], &[("rules", "good"), ("a", "1")])
            .commit("bad", &["start"], &[("rules", "bad")])
            .commit("good", &["bad"], &[("rules", "good")])
            .commit("text", &["bad"], &[("a", "2")])
            .commit("first", &["text", "good"], &[("rules", "good")])
            .commit("main", &["start", "first"], &[("a", "2")]);
        // This one hides nothing.
        assert_eq!(h.check("start", "first", "start").await, Check::Fine);
        // The main branch has both parents. From one of them, only one file
        // changed. From the other one, the bad rules come back.
        let h = h.commit("second", &["text", "good"], &[("b", "1")]);
        let seen = diff(&h, "text", "second").await.unwrap();
        assert_eq!(seen.into_keys().collect::<Vec<_>>(), ["b"]);
        for base in ["text", "good", "start"] {
            assert_eq!(h.check(base, "second", "main").await, Check::Conflict);
        }
        // A parent that is in the history of the other one is no problem.
        let h = h.commit("third", &["bad", "good"], &[("rules", "good")]);
        assert_eq!(h.check("good", "third", "main").await, Check::Fine);
    }

    #[tokio::test]
    async fn a_branch_with_too_many_commits_does_not_merge() {
        let mut h = History::default().commit("0", &[], &[("f", "old")]);
        for n in 1..=6 {
            h = h.commit(&n.to_string(), &[&(n - 1).to_string()], &[("f", "new")]);
        }
        assert_eq!(h.check("0", "5", "0").await, Check::Fine);
        assert_eq!(h.check("0", "6", "0").await, Check::Conflict);
    }

    #[tokio::test]
    async fn a_file_that_becomes_a_link_is_a_change() {
        let plain = file_id("100644", "1".into());
        let link = file_id("120000", "1".into());
        assert_eq!((object_id(&plain), object_id(&link)), ("1", "1"));
        assert!(ygg_core::repo::is_file(&plain) && !ygg_core::repo::is_file(&link));
        let f = fake(&[("d/f", &plain)], &[("d/f", &link)]);
        let d = diff(&f, "a", "b").await.unwrap();
        assert_eq!(d["d/f"], (Some(plain), Some(link)));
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
