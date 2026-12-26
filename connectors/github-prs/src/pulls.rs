//! Reads the list of closed pull requests page by page.
//!
//! GitHub gives the pull requests with the last change first. One poll call
//! reads one page. A pass goes from the newest change down to the last
//! change of the pass before (the watermark), and only then the watermark
//! moves. So a stop in the middle of a long pass loses nothing: the cursor
//! has the page where it goes on.
//!
//! The list changes while a pass runs:
//!
//! * A pull request with a new change moves to the front. The pass can miss
//!   it there, but its change is newer than the new watermark, so the next
//!   pass reads it.
//! * A pull request that somebody reopens leaves the list, and all behind it
//!   move up. So each page starts with a pull request that the page before
//!   had too. When it does not, the pass goes back a little.
//!
//! A merged pull request that gets a late comment comes again with the same
//! id, and Yggdrasil drops the repeat.

use serde::{Deserialize, Serialize};

/// The config in the allowlist entry.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// `owner/name`.
    pub repository: String,
    /// The address of the REST API. For GitHub Enterprise Server it is
    /// `https://<host>/api/v3`.
    #[serde(default = "default_api")]
    pub api_url: String,
    /// The team that owns the repository.
    #[serde(default)]
    pub team: Option<String>,
    /// Where the first pass stops, for example `2026-01-01T00:00:00Z`.
    /// Without it the first pass reads the whole history.
    #[serde(default)]
    pub since: Option<String>,
    /// Pull requests in one page, 1 to 100. Some pages have a few more or
    /// fewer.
    #[serde(default = "default_page")]
    pub per_page: u32,
}

fn default_api() -> String {
    "https://api.github.com".into()
}
fn default_page() -> u32 {
    50
}

impl Config {
    /// Read and check the config.
    pub fn parse(json: &str) -> Result<Self, String> {
        let c: Self = serde_json::from_str(json).map_err(|e| format!("bad config: {e}"))?;
        let good = |s: &str| {
            !s.is_empty()
                && !s.bytes().all(|b| b == b'.')
                && s.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
        };
        match c.repository.split_once('/') {
            Some((owner, name)) if good(owner) && good(name) => {}
            _ => return Err("bad config: repository must be owner/name".into()),
        }
        if !(1..=100).contains(&c.per_page) {
            return Err("bad config: per_page must be 1 to 100".into());
        }
        if c.since.as_deref().is_some_and(|s| !is_time(s)) {
            return Err("bad config: since must look like 2026-01-01T00:00:00Z".into());
        }
        Ok(c)
    }

    /// The address of the repository in the API.
    fn address(&self) -> String {
        let api = self.api_url.trim_end_matches('/');
        format!("{api}/repos/{}", self.repository)
    }
}

/// The time form of GitHub. Two of them compare as text.
fn is_time(s: &str) -> bool {
    let form = b"0000-00-00T00:00:00Z";
    s.len() == form.len()
        && s.bytes().zip(form).all(|(b, f)| {
            if *f == b'0' {
                b.is_ascii_digit()
            } else {
                b == *f
            }
        })
}

/// A point in time and the pull requests that changed in that second and
/// were read already.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Mark {
    /// The time of the change.
    pub at: Option<String>,
    /// Numbers of the pull requests.
    #[serde(default)]
    pub seen: Vec<u64>,
}

impl Mark {
    fn add(&mut self, pull: &Pull) {
        if self.at.as_ref() != Some(&pull.updated_at) {
            *self = Self {
                at: Some(pull.updated_at.clone()),
                seen: Vec::new(),
            };
        }
        if !self.seen.contains(&pull.number) {
            self.seen.push(pull.number);
        }
    }

    /// True for a pull request in this second that was read already.
    fn has(&self, pull: &Pull) -> bool {
        self.at.as_ref() == Some(&pull.updated_at) && self.seen.contains(&pull.number)
    }
}

/// Where the next call goes on.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cursor {
    /// The address of the repository that it belongs to. An older cursor does
    /// not have it.
    #[serde(default)]
    pub of: Option<String>,
    /// Everything up to here was read by an earlier pass.
    pub done: Mark,
    /// The newest change that the running pass saw.
    pub top: Mark,
    /// The oldest change that the running pass read. It read everything
    /// between here and `top`.
    pub low: Mark,
    /// How many places of the list the running pass has behind it.
    pub read: u32,
}

/// One page of the list.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Window {
    /// Pull requests in the page.
    pub size: u32,
    /// The number of the page, from 1.
    pub page: u32,
}

impl Window {
    fn start(self) -> u32 {
        self.size * (self.page - 1)
    }
}

impl Cursor {
    /// Read the cursor of the last call. The first call has none. The cursor
    /// of another repository says nothing about this one, so the first pass
    /// begins again. Yggdrasil drops what it has already.
    pub fn parse(text: Option<&str>, config: &Config) -> Result<Self, String> {
        let address = config.address();
        if let Some(text) = text {
            let old: Self = serde_json::from_str(text).map_err(|e| format!("bad cursor: {e}"))?;
            // GitHub does not look at upper and lower case.
            let same = |of: &String| of.eq_ignore_ascii_case(&address);
            if old.of.as_ref().is_none_or(same) {
                return Ok(Self {
                    of: Some(address),
                    ..old
                });
            }
        }
        Ok(Self {
            of: Some(address),
            done: Mark {
                at: config.since.clone(),
                seen: Vec::new(),
            },
            top: Mark::default(),
            low: Mark::default(),
            read: 0,
        })
    }

    /// The next page. It has the last place that was read and as many new
    /// ones as possible. GitHub cuts the list only at multiples of the page
    /// size, so the size is a little different from page to page.
    pub fn window(&self, per_page: u32) -> Window {
        let Some(last) = self.read.checked_sub(1) else {
            return Window {
                size: per_page,
                page: 1,
            };
        };
        let new = |size: u32| last / size * size + size - self.read;
        let size = (per_page / 2 + 1..=per_page)
            .max_by_key(|size| new(*size))
            .filter(|size| new(*size) > 0)
            .or_else(|| (per_page + 1..=100).find(|size| new(*size) > 0))
            .unwrap_or(per_page);
        Window {
            size,
            page: last / size + 1,
        }
    }

    /// The cursor as text.
    pub fn text(&self) -> String {
        serde_json::to_string(self).expect("a cursor is plain data")
    }
}

/// The address of the page that the cursor names.
pub fn url(config: &Config, cursor: &Cursor) -> String {
    let Window { size, page } = cursor.window(config.per_page);
    format!(
        "{}/pulls?state=closed&sort=updated&direction=desc&per_page={size}&page={page}",
        config.address(),
    )
}

/// The headers of a request.
pub fn headers(token: &str) -> Vec<(String, String)> {
    [
        ("Authorization", format!("Bearer {token}")),
        ("Accept", "application/vnd.github+json".into()),
        ("X-GitHub-Api-Version", "2022-11-28".into()),
        // GitHub refuses requests without it.
        ("User-Agent", "yggdrasil-github-prs".into()),
    ]
    .map(|(k, v)| (k.to_string(), v))
    .into()
}

/// One merged pull request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Item {
    /// `owner/name#number`.
    pub id: String,
    /// When it was merged.
    pub time: String,
    /// The login of the author. Yggdrasil maps it to a person.
    pub people: Vec<String>,
    /// The team from the config.
    pub team: Option<String>,
    /// The title.
    pub title: String,
    /// The title and the description: what changed and why.
    pub content: String,
    /// The page of the pull request.
    pub url: String,
}

/// What one page gave.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Page {
    /// The merged pull requests that are new.
    pub items: Vec<Item>,
    /// True when the pass is not at its end.
    pub more: bool,
}

#[derive(Deserialize)]
struct Pull {
    number: u64,
    title: String,
    body: Option<String>,
    html_url: String,
    updated_at: String,
    merged_at: Option<String>,
    user: Option<User>,
}

#[derive(Deserialize)]
struct User {
    login: String,
}

/// Read the answer for the page that the cursor names and move the cursor.
pub fn page(config: &Config, cursor: &mut Cursor, body: &[u8]) -> Result<Page, String> {
    let pulls: Vec<Pull> =
        serde_json::from_slice(body).map_err(|e| format!("GitHub sent an unknown answer: {e}"))?;
    let window = cursor.window(config.per_page);
    let first = cursor.low.at.is_none();
    // The pass read everything down to `low`. So nothing is missing when the
    // page starts before it.
    let joined = pulls
        .first()
        .is_some_and(|p| Some(&p.updated_at) > cursor.low.at.as_ref() || cursor.low.has(p));
    if window.start() > 0 && !joined {
        cursor.read = window.start().saturating_sub(window.size / 2);
        return Ok(Page {
            items: Vec::new(),
            more: true,
        });
    }
    let count = pulls.len() as u32;
    let mut at_end = count < window.size;
    let mut items = Vec::new();
    for pull in pulls {
        let at = Some(&pull.updated_at);
        if at < cursor.done.at.as_ref() {
            // Everything from here on was read by an earlier pass.
            at_end = true;
            break;
        }
        // It was in the page before, or it changed since then: the next
        // pass reads it.
        if !first && (at > cursor.low.at.as_ref() || cursor.low.has(&pull)) {
            continue;
        }
        if cursor.top.at.is_none() || at == cursor.top.at.as_ref() {
            cursor.top.add(&pull);
        }
        cursor.low.add(&pull);
        if !cursor.done.has(&pull) {
            items.extend(item(config, pull));
        }
    }
    if at_end {
        let top = std::mem::take(&mut cursor.top);
        if top.at.is_some() {
            cursor.done = top;
        }
        cursor.low = Mark::default();
        cursor.read = 0;
    } else {
        cursor.read = window.start() + count;
    }
    Ok(Page {
        items,
        more: !at_end,
    })
}

fn item(config: &Config, pull: Pull) -> Option<Item> {
    let time = pull.merged_at?;
    let why = without_comments(pull.body.as_deref().unwrap_or(""));
    let why = why.trim();
    Some(Item {
        id: format!("{}#{}", config.repository, pull.number),
        time,
        people: pull.user.into_iter().map(|u| u.login).collect(),
        team: config.team.clone(),
        content: if why.is_empty() {
            pull.title.clone()
        } else {
            format!("{}\n\n{why}", pull.title)
        },
        title: pull.title,
        url: pull.html_url,
    })
}

/// Take out HTML comments. Templates for pull requests are full of them,
/// and nobody sees them on the page.
fn without_comments(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(start) = rest.find("<!--") {
        out.push_str(&rest[..start]);
        match rest[start..].find("-->") {
            Some(end) => rest = &rest[start + end + 3..],
            None => return out,
        }
    }
    out.push_str(rest);
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    fn config() -> Config {
        Config::parse(r#"{ "repository": "acme/payments", "team": "payments", "per_page": 2 }"#)
            .unwrap()
    }

    fn at(second: u32) -> String {
        format!("2026-12-05T10:00:{second:02}Z")
    }

    fn pull(number: u64, updated: u32, merged: bool) -> Value {
        json!({
            "number": number,
            "title": format!("Change {number}"),
            "body": "Because of the outage.",
            "html_url": format!("https://github.com/acme/payments/pull/{number}"),
            "updated_at": at(updated),
            "merged_at": merged.then(|| at(updated)),
            "user": { "login": "sam-example" },
            "draft": false,
        })
    }

    /// GitHub in small: sorts by the last change and cuts pages.
    fn serve(all: &[Value], cursor: &Cursor) -> Vec<u8> {
        let mut list = all.to_vec();
        list.sort_by_key(|p| std::cmp::Reverse(p["updated_at"].as_str().unwrap().to_string()));
        let w = cursor.window(config().per_page);
        let page: Vec<Value> = list
            .into_iter()
            .skip(w.start() as usize)
            .take(w.size as usize)
            .collect();
        serde_json::to_vec(&page).unwrap()
    }

    /// Calls until the pass is at its end. Gives the numbers and the calls.
    fn pass(all: &[Value], cursor: &mut Option<String>) -> (Vec<String>, u32) {
        let c = config();
        let (mut ids, mut calls) = (Vec::new(), 0);
        loop {
            // Nothing but the cursor text survives between two calls.
            let mut state = Cursor::parse(cursor.as_deref(), &c).unwrap();
            let body = serve(all, &state);
            let got = page(&c, &mut state, &body).unwrap();
            assert!(
                !got.more || cursor.as_deref() != Some(&state.text()),
                "the cursor must move when more waits"
            );
            *cursor = Some(state.text());
            ids.extend(got.items.into_iter().map(|i| i.id));
            calls += 1;
            assert!(calls < 50);
            if !got.more {
                return (ids, calls);
            }
        }
    }

    fn id(n: u64) -> String {
        format!("acme/payments#{n}")
    }

    #[test]
    fn a_pull_request_becomes_an_item() {
        let c = config();
        let mut p = pull(7, 1, true);
        p["body"] = json!("<!-- Say why -->\r\nWeil der Dienst zu langsam war. 日本語 <!-- open");
        let mut state = Cursor::parse(None, &c).unwrap();
        let body = serde_json::to_vec(&json!([p])).unwrap();
        let got = page(&c, &mut state, &body).unwrap();
        assert_eq!(
            got.items,
            [Item {
                id: id(7),
                time: at(1),
                people: vec!["sam-example".into()],
                team: Some("payments".into()),
                title: "Change 7".into(),
                content: "Change 7\n\nWeil der Dienst zu langsam war. 日本語".into(),
                url: "https://github.com/acme/payments/pull/7".into(),
            }]
        );
        // No description and an account that is gone.
        let mut p = pull(8, 1, true);
        p["body"] = Value::Null;
        p["user"] = Value::Null;
        let body = serde_json::to_vec(&json!([p])).unwrap();
        let got = page(&c, &mut Cursor::parse(None, &c).unwrap(), &body).unwrap();
        assert_eq!(got.items[0].content, "Change 8");
        assert!(got.items[0].people.is_empty());
    }

    #[test]
    fn a_pass_reads_all_pages_and_the_next_one_only_what_is_new() {
        let mut all: Vec<Value> = (1..=5).map(|n| pull(n, n as u32, n != 3)).collect();
        let mut cursor = None;
        let (ids, calls) = pass(&all, &mut cursor);
        assert_eq!(ids, [id(5), id(4), id(2), id(1)], "3 was not merged");
        assert_eq!(calls, 4);
        // Nothing new: one call, no event.
        assert_eq!(pass(&all, &mut cursor), (vec![], 1));
        // Two new ones, and one that changed in the same second as the mark.
        all.push(pull(6, 5, true));
        all.push(pull(7, 9, true));
        assert_eq!(pass(&all, &mut cursor).0, [id(7), id(6)]);
        assert_eq!(pass(&all, &mut cursor), (vec![], 1));
        // A closed one is merged later: it was not an event before.
        all[2] = pull(3, 12, true);
        assert_eq!(pass(&all, &mut cursor).0, [id(3)]);
    }

    #[test]
    fn many_changes_in_one_second() {
        let all: Vec<Value> = (1..=5).map(|n| pull(n, 1, true)).collect();
        let mut cursor = None;
        assert_eq!(pass(&all, &mut cursor).0.len(), 5);
        assert!(pass(&all, &mut cursor).0.is_empty());
    }

    #[test]
    fn changes_during_a_long_pass_are_not_lost() {
        let c = config();
        let mut all: Vec<Value> = (1..=5).map(|n| pull(n, n as u32, true)).collect();
        // The first page of the first pass: 5 and 4.
        let mut state = Cursor::parse(None, &c).unwrap();
        let body = serve(&all, &state);
        let first = page(&c, &mut state, &body).unwrap();
        assert!(first.more);
        // Now 1 changes and goes to the front, away from the pages to come.
        all[0] = pull(1, 30, true);
        let mut cursor = Some(state.text());
        let (rest, _) = pass(&all, &mut cursor);
        let (next, _) = pass(&all, &mut cursor);
        let mut ids: Vec<String> = first.items.into_iter().map(|i| i.id).collect();
        ids.extend(rest);
        ids.extend(next);
        ids.sort();
        ids.dedup();
        assert_eq!(ids, [id(1), id(2), id(3), id(4), id(5)]);
    }

    /// A reopened pull request leaves the list, and all others move up. The
    /// next page starts too late then.
    #[test]
    fn a_pull_request_that_leaves_the_list_hides_no_other_one() {
        let c = config();
        for first_calls in 1..6 {
            for gone in [vec![9], vec![8, 9], vec![5, 6, 7, 8, 9]] {
                let mut all: Vec<Value> = (1..=9).map(|n| pull(n, n as u32, true)).collect();
                let mut cursor = None;
                let mut ids = Vec::new();
                for _ in 0..first_calls {
                    let mut state = Cursor::parse(cursor.as_deref(), &c).unwrap();
                    let body = serve(&all, &state);
                    let got = page(&c, &mut state, &body).unwrap();
                    ids.extend(got.items.into_iter().map(|i| i.id));
                    cursor = Some(state.text());
                }
                all.retain(|p| !gone.contains(&p["number"].as_u64().unwrap()));
                ids.extend(pass(&all, &mut cursor).0);
                for n in 1..=9 {
                    assert!(
                        ids.contains(&id(n)) || gone.contains(&n),
                        "{n} is lost: {gone:?} left after {first_calls} calls"
                    );
                }
            }
        }
    }

    /// Every page has the last place of the page before and a new one, for
    /// every size, and most of a page is new.
    #[test]
    fn pages_overlap_and_go_on() {
        for per_page in 1..=100 {
            let mut state = Cursor::parse(None, &config()).unwrap();
            let mut calls = 0;
            while state.read < 20_000 {
                let w = state.window(per_page);
                let end = w.start() + w.size;
                assert!(state.read == 0 || w.start() < state.read, "{per_page}");
                assert!(end > state.read && (1..=100).contains(&w.size));
                state.read = end;
                calls += 1;
            }
            let least = 20_000 / per_page;
            match per_page {
                ..10 => {}
                10..50 => assert!(calls < least * 2, "{per_page}: {calls}"),
                50.. => assert!(calls < least * 5 / 4, "{per_page}: {calls}"),
            }
        }
    }

    #[test]
    fn since_stops_the_first_pass() {
        let all: Vec<Value> = (1..=5).map(|n| pull(n, n as u32, true)).collect();
        let c = Config {
            since: Some(at(4)),
            ..config()
        };
        let mut state = Cursor::parse(None, &c).unwrap();
        let mut ids = Vec::new();
        loop {
            let body = serve(&all, &state);
            let got = page(&c, &mut state, &body).unwrap();
            ids.extend(got.items.into_iter().map(|i| i.id));
            if !got.more {
                break;
            }
        }
        assert_eq!(ids, [id(5), id(4)]);
    }

    /// The cursor belongs to the entry in the allowlist, and an admin can
    /// change the repository there.
    #[test]
    fn another_repository_is_read_from_the_beginning() {
        let all: Vec<Value> = (1..=5).map(|n| pull(n, n as u32, true)).collect();
        let mut cursor = None;
        pass(&all, &mut cursor);
        let c = config();
        let other = Config {
            repository: "acme/billing".into(),
            ..config()
        };
        let mut state = Cursor::parse(cursor.as_deref(), &other).unwrap();
        assert_eq!(state, Cursor::parse(None, &other).unwrap());
        // All of these are older than what the first repository had.
        let older: Vec<Value> = (1..=2).map(|n| pull(n, 0, true)).collect();
        let body = serve(&older, &state);
        let got = page(&other, &mut state, &body).unwrap();
        let ids: Vec<String> = got.items.into_iter().map(|i| i.id).collect();
        assert_eq!(ids, ["acme/billing#1", "acme/billing#2"]);
        // The same name on another server is another repository.
        let server = Config {
            api_url: "https://github.example.com/api/v3".into(),
            ..config()
        };
        let state = Cursor::parse(cursor.as_deref(), &server).unwrap();
        assert_eq!(state.done, Mark::default());
        // Another way to write the same address changes nothing.
        let same = Config {
            repository: "Acme/Payments".into(),
            api_url: "https://api.github.com/".into(),
            ..config()
        };
        let state = Cursor::parse(cursor.as_deref(), &same).unwrap();
        assert_eq!(
            state.done,
            Cursor::parse(cursor.as_deref(), &c).unwrap().done
        );
        assert_eq!(state.done.at, Some(at(5)));
    }

    #[test]
    fn a_cursor_of_an_older_version_goes_on() {
        let old = json!({
            "done": { "at": at(4), "seen": [4] },
            "top": { "at": null, "seen": [] },
            "low": { "at": null, "seen": [] },
            "read": 0,
        });
        let mut cursor = Some(old.to_string());
        let all: Vec<Value> = (1..=5).map(|n| pull(n, n as u32, true)).collect();
        assert_eq!(pass(&all, &mut cursor).0, [id(5)]);
        assert!(cursor.unwrap().contains("repos/acme/payments"));
    }

    #[test]
    fn an_empty_repository() {
        let mut cursor = None;
        assert_eq!(pass(&[], &mut cursor), (vec![], 1));
        assert_eq!(pass(&[pull(1, 1, true)], &mut cursor).0, [id(1)]);
        // An empty answer does not move the mark back.
        assert_eq!(pass(&[], &mut cursor).0.len(), 0);
        assert_eq!(pass(&[pull(1, 1, true)], &mut cursor).0.len(), 0);
    }

    #[test]
    fn requests() {
        let c = Config {
            api_url: "https://github.example.com/api/v3/".into(),
            ..config()
        };
        let mut state = Cursor::parse(None, &c).unwrap();
        assert_eq!(
            url(&c, &state),
            "https://github.example.com/api/v3/repos/acme/payments/pulls?state=closed&sort=updated&direction=desc&per_page=2&page=1"
        );
        state.read = 5;
        assert!(url(&c, &state).ends_with("&per_page=2&page=3"));
        assert!(url(&config(), &state).starts_with("https://api.github.com/repos/"));
        let h = headers("abc");
        assert!(h.contains(&("Authorization".into(), "Bearer abc".into())));
    }

    #[test]
    fn bad_input_has_a_reason() {
        for (text, want) in [
            ("null", "bad config"),
            (r#"{ "repository": "acme" }"#, "owner/name"),
            (r#"{ "repository": "acme/../x" }"#, "owner/name"),
            (r#"{ "repository": "acme/.." }"#, "owner/name"),
            (r#"{ "repository": "a/b?c" }"#, "owner/name"),
            (r#"{ "repository": "a/b", "per_page": 0 }"#, "per_page"),
            (r#"{ "repository": "a/b", "since": "monday" }"#, "since"),
            (r#"{ "repository": "a/b", "repo": "x" }"#, "repo"),
        ] {
            let e = Config::parse(text).unwrap_err();
            assert!(e.contains(want), "{text}: {e}");
        }
        let c = config();
        assert!(Cursor::parse(Some("x"), &c).is_err());
        let mut state = Cursor::parse(None, &c).unwrap();
        assert!(page(&c, &mut state, b"{\"message\": \"no\"}").is_err());
    }
}
