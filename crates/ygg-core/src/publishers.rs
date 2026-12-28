//! Who made a connector: the publishers that an organization knows, a guard
//! against names that only look like a known connector, and what a new
//! allowlist changes.
//!
//! Open registries of plug-ins attract packages with look-alike names and
//! harmful updates. Here nothing runs that is not in the allowlist. This
//! module keeps the allowlist honest: a trust tier needs a key that the
//! organization knows, and a stranger cannot take a name that looks familiar.

use crate::event::EventKind;
use crate::policy::{ConnectorEntry, Connectors, Tier, is_one_line};
use crate::{Error, Result};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

/// A publisher of connectors that the organization knows.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Publisher {
    /// Name.
    pub name: String,
    /// The highest tier of its connectors: `official` or `verified`.
    pub tier: Tier,
    /// Ed25519 public keys, in hex. More than one while a key is replaced.
    pub keys: Vec<String>,
    /// Name starts that belong to this publisher, for example `acme-`.
    #[serde(default)]
    pub names: Vec<String>,
}

impl Publisher {
    fn has_key(&self, key: &str) -> bool {
        self.keys.iter().any(|k| k.eq_ignore_ascii_case(key))
    }
}

/// How much a tier promises. More is better.
fn rank(tier: Tier) -> u8 {
    match tier {
        Tier::Official => 2,
        Tier::Verified => 1,
        Tier::Community => 0,
    }
}

fn word(tier: Tier) -> &'static str {
    match tier {
        Tier::Official => "official",
        Tier::Verified => "verified",
        Tier::Community => "community",
    }
}

/// What the eye sees of a name: no separators, and one letter for all that
/// look the same.
fn shape(name: &str) -> String {
    let same = |c: char| match c {
        '0' => 'o',
        '1' | 'i' => 'l',
        '5' => 's',
        c => c.to_ascii_lowercase(),
    };
    let letters = name.chars().filter(|c| !matches!(c, '-' | '_' | '.'));
    let text: String = letters.map(same).collect();
    text.replace("rn", "m").replace("vv", "w")
}

/// True when one typing mistake turns one text into the other: a letter more,
/// less or different, or two neighbours in the wrong order.
fn one_slip(a: &str, b: &str) -> bool {
    let (a, b): (Vec<char>, Vec<char>) = (a.chars().collect(), b.chars().collect());
    let (short, long) = if a.len() <= b.len() { (a, b) } else { (b, a) };
    let start = short.iter().zip(&long).take_while(|(x, y)| x == y).count();
    let (s, l) = (&short[start..], &long[start..]);
    match long.len() - short.len() {
        0 if s.is_empty() => true,
        0 => {
            let swapped = s.len() > 1 && s[0] == l[1] && s[1] == l[0] && s[2..] == l[2..];
            s[1..] == l[1..] || swapped
        }
        1 => s == &l[1..],
        _ => false,
    }
}

/// True when people can take one of these names for the other.
pub fn look_alike(a: &str, b: &str) -> bool {
    let (x, y) = (shape(a), shape(b));
    // Short names differ in one letter all the time.
    x == y || (x.len().min(y.len()) >= 4 && one_slip(&x, &y))
}

impl Connectors {
    /// The known publisher that signed this connector.
    pub fn publisher_of(&self, entry: &ConnectorEntry) -> Option<&Publisher> {
        let key = &entry.publisher_key;
        self.publishers.iter().find(|p| p.has_key(key))
    }

    /// Check the publishers, and every connector against them.
    pub(crate) fn check_publishers(&self) -> Result<()> {
        let bad = |text: String| Err(Error::invalid(format!("connectors: {text}")));
        let (mut names, mut keys) = (BTreeSet::new(), BTreeSet::new());
        for p in &self.publishers {
            let name = &p.name;
            if name.trim().is_empty() || !names.insert(name) {
                return bad(format!(
                    "the publisher {name:?} has no name or is listed twice"
                ));
            }
            if ![name].into_iter().chain(&p.names).all(|n| is_one_line(n)) {
                return bad(format!(
                    "a name of the publisher {name:?} has a line break or a control character"
                ));
            }
            if p.tier == Tier::Community {
                return bad(format!(
                    "the publisher {name:?} must be official or verified; everyone else is community"
                ));
            }
            let hex = |k: &String| k.len() == 64 && k.bytes().all(|b| b.is_ascii_hexdigit());
            if p.keys.is_empty() || !p.keys.iter().all(hex) {
                return bad(format!("the publisher {name:?} needs keys (64 hex each)"));
            }
            if !p.keys.iter().all(|k| keys.insert(k.to_ascii_lowercase())) {
                return bad(format!("a key of the publisher {name:?} is listed twice"));
            }
            // An empty start would take every name.
            if p.names.iter().any(|n| shape(n).len() < 3) {
                return bad(format!(
                    "the names of the publisher {name:?} need at least 3 letters or digits"
                ));
            }
        }
        for e in &self.connectors {
            let name = &e.name;
            let maker = self.publisher_of(e);
            if rank(e.tier) > maker.map_or(0, |p| rank(p.tier)) {
                return bad(format!(
                    "{name}: the tier {0} needs a key of the list `publishers` that is {0}",
                    word(e.tier)
                ));
            }
            // The longest start says whose name it is.
            let owner = self
                .publishers
                .iter()
                .flat_map(|p| p.names.iter().map(move |start| (p, start)))
                .filter(|(_, start)| shape(name).starts_with(&shape(start)))
                .max_by_key(|(_, start)| start.len());
            if let Some((owner, start)) = owner
                && maker != Some(owner)
            {
                return bad(format!(
                    "{name}: names like `{start}` belong to the publisher {:?}, who did not sign this package",
                    owner.name
                ));
            }
            if maker.is_some() {
                continue;
            }
            let known = |o: &&ConnectorEntry| self.publisher_of(o).is_some();
            if let Some(other) = self
                .connectors
                .iter()
                .filter(known)
                .find(|o| look_alike(&o.name, name))
            {
                return bad(format!(
                    "{name}: the name looks like {:?}, and its publisher is not known. When both are right, add its publisher to `publishers`",
                    other.name
                ));
            }
        }
        Ok(())
    }

    /// What this allowlist changes against an older one. The code says it, so
    /// it is true whatever the text of the change says.
    pub fn changes_from(&self, old: &Connectors) -> Vec<String> {
        let mut out = Vec::new();
        let before: BTreeMap<&str, &Publisher> = old
            .publishers
            .iter()
            .map(|p| (p.name.as_str(), p))
            .collect();
        for p in &self.publishers {
            match before.get(p.name.as_str()) {
                None => out.push(format!(
                    "New publisher `{}`, {}. Its names: {}.",
                    p.name,
                    word(p.tier),
                    list(&p.names)
                )),
                Some(was) if *was != p => out.push(format!(
                    "Publisher `{}` changes: {}.",
                    p.name,
                    differences(&[
                        ("tier", word(was.tier).into(), word(p.tier).into()),
                        ("keys", list(&was.keys), list(&p.keys)),
                        ("names", list(&was.names), list(&p.names)),
                    ])
                )),
                Some(_) => {}
            }
        }
        for p in &old.publishers {
            if !self.publishers.iter().any(|n| n.name == p.name) {
                out.push(format!("Publisher `{}` is not known any more.", p.name));
            }
        }
        let before: BTreeMap<&str, &ConnectorEntry> = old
            .connectors
            .iter()
            .map(|e| (e.name.as_str(), e))
            .collect();
        for e in &self.connectors {
            let maker = match self.publisher_of(e) {
                Some(p) => format!("signed by the publisher `{}`", p.name),
                None => "signed with a key that no known publisher has".into(),
            };
            match before.get(e.name.as_str()) {
                None => {
                    out.push(format!(
                        "New connector `{}` {}, {}, {maker}. It can reach: {}. It can read the secrets: {}.",
                        e.name,
                        e.version,
                        word(e.tier),
                        list(&e.hosts),
                        list(&e.secrets)
                    ));
                    let like =
                        |o: &&ConnectorEntry| o.name != e.name && look_alike(&o.name, &e.name);
                    for other in self.connectors.iter().filter(like) {
                        out.push(format!(
                            "The name `{}` looks like `{}`.",
                            e.name, other.name
                        ));
                    }
                }
                Some(was) if *was != e => {
                    let both = facts(was).into_iter().zip(facts(e));
                    let both: Vec<_> = both.map(|((name, was), (_, is))| (name, was, is)).collect();
                    let what = differences(&both);
                    out.push(format!("Connector `{}` changes, {maker}: {what}.", e.name));
                    if !was.publisher_key.eq_ignore_ascii_case(&e.publisher_key) {
                        out.push(format!(
                            "The connector `{}` is signed with another key than before.",
                            e.name
                        ));
                    }
                }
                Some(_) => {}
            }
        }
        for e in &old.connectors {
            if !self.connectors.iter().any(|n| n.name == e.name) {
                out.push(format!("Connector `{}` does not run any more.", e.name));
            }
        }
        out
    }
}

/// What an entry says about its connector, with names for people. The key and
/// the signature have their own words.
fn facts(entry: &ConnectorEntry) -> Vec<(&'static str, String)> {
    // All fields are here, so that the compiler asks about a new one.
    let ConnectorEntry {
        name: _,
        version,
        tier,
        sha256,
        publisher_key: _,
        signature: _,
        hosts,
        secrets,
        data_types,
        languages,
        poll_seconds,
        config,
    } = entry;
    let kinds = |kinds: &Vec<EventKind>| {
        let names = kinds.iter().map(|k| serde_json::json!(k));
        let names = names.filter_map(|k| k.as_str().map(String::from));
        list(&names.collect::<Vec<_>>())
    };
    let all = || "all that its package names".into();
    vec![
        ("version", version.clone()),
        ("package", sha256.clone()),
        ("tier", word(*tier).into()),
        ("hosts", list(hosts)),
        ("secrets", list(secrets)),
        (
            "kinds of events",
            data_types.as_ref().map_or_else(all, kinds),
        ),
        ("languages", list(languages)),
        ("seconds between polls", poll_seconds.to_string()),
        ("config", config.to_string()),
    ]
}

fn list(items: &[String]) -> String {
    if items.is_empty() {
        return "none".into();
    }
    items.join(", ")
}

/// The facts that are not the same any more.
fn differences(facts: &[(&str, String, String)]) -> String {
    let changed = facts.iter().filter(|(_, was, is)| was != is);
    let parts: Vec<String> = changed
        .map(|(name, was, is)| format!("{name} from {was} to {is}"))
        .collect();
    if parts.is_empty() {
        return "its signature".into();
    }
    parts.join("; ")
}

#[cfg(test)]
mod tests {
    use super::*;

    const ACME: &str = "aa";
    const OTHER: &str = "bb";

    fn entry(name: &str, tier: Tier, key: &str) -> ConnectorEntry {
        ConnectorEntry {
            name: name.into(),
            version: "1.0.0".into(),
            tier,
            sha256: "0".repeat(64),
            publisher_key: key.repeat(32),
            signature: "0".repeat(128),
            hosts: vec!["api.example.com".into()],
            secrets: vec![],
            data_types: None,
            languages: vec![],
            poll_seconds: 300,
            config: serde_json::json!({}),
        }
    }

    fn acme(tier: Tier, names: &[&str]) -> Publisher {
        Publisher {
            name: "Acme".into(),
            tier,
            keys: vec![ACME.repeat(32)],
            names: names.iter().map(|n| n.to_string()).collect(),
        }
    }

    fn check(publishers: Vec<Publisher>, connectors: Vec<ConnectorEntry>) -> Result<()> {
        let list = Connectors {
            publishers,
            connectors,
        };
        // The way over the file, as in the tree repository.
        Connectors::parse(&serde_yaml_ng::to_string(&list).unwrap()).map(|_| ())
    }

    fn refused(publishers: Vec<Publisher>, connectors: Vec<ConnectorEntry>) -> String {
        check(publishers, connectors).unwrap_err().to_string()
    }

    #[test]
    fn a_tier_needs_a_key_that_the_organization_knows() {
        use Tier::*;
        check(vec![], vec![entry("wiki", Community, OTHER)]).unwrap();
        for tier in [Official, Verified] {
            let error = refused(vec![], vec![entry("wiki", tier, ACME)]);
            assert!(error.contains("needs a key of the list"), "{error}");
        }
        check(
            vec![acme(Verified, &[])],
            vec![entry("wiki", Verified, ACME)],
        )
        .unwrap();
        // The case of hex letters does not matter.
        let mut upper = acme(Official, &[]);
        upper.keys[0] = upper.keys[0].to_uppercase();
        check(vec![upper], vec![entry("wiki", Official, ACME)]).unwrap();
        let too_much = vec![entry("wiki", Official, ACME)];
        assert!(refused(vec![acme(Verified, &[])], too_much).contains("official"));
        let stranger = vec![entry("wiki", Verified, OTHER)];
        assert!(refused(vec![acme(Verified, &[])], stranger).contains("verified"));
        // A better key does not hurt.
        check(
            vec![acme(Official, &[])],
            vec![entry("wiki", Community, ACME)],
        )
        .unwrap();
    }

    #[test]
    fn a_stranger_cannot_take_a_name_that_looks_familiar() {
        use Tier::*;
        let known = || entry("github-prs", Verified, ACME);
        for name in [
            "githu-prs",
            "github_prs",
            "githubprs",
            "g1thub-prs",
            "gihtub-prs",
            "github-prs2",
            "github-prz",
        ] {
            let list = vec![known(), entry(name, Community, OTHER)];
            let error = refused(vec![acme(Verified, &[])], list);
            assert!(error.contains("looks like"), "{name}: {error}");
        }
        for name in ["gitlab-prs", "github-issues", "slack"] {
            let list = vec![known(), entry(name, Community, OTHER)];
            check(vec![acme(Verified, &[])], list).unwrap();
        }
        // Another publisher that the organization knows is no stranger.
        let other = Publisher {
            name: "Other".into(),
            keys: vec![OTHER.repeat(32)],
            ..acme(Verified, &[])
        };
        let list = vec![known(), entry("github-prs2", Community, OTHER)];
        check(vec![acme(Verified, &[]), other], list).unwrap();
        // Nobody is known here, so nobody is protected.
        let list = vec![
            entry("wiki-a", Community, ACME),
            entry("wiki-b", Community, OTHER),
        ];
        check(vec![], list).unwrap();
    }

    #[test]
    fn names_can_belong_to_a_publisher() {
        use Tier::*;
        let mine = || vec![acme(Official, &["acme-"])];
        check(mine(), vec![entry("acme-chat", Official, ACME)]).unwrap();
        for name in ["acme-chat", "acme_chat", "acmechat"] {
            let error = refused(mine(), vec![entry(name, Community, OTHER)]);
            assert!(
                error.contains("belong to the publisher \"Acme\""),
                "{name}: {error}"
            );
        }
        check(mine(), vec![entry("chat-for-acme", Community, OTHER)]).unwrap();
        // The longest start decides between two known publishers.
        let labs = Publisher {
            name: "Acme Labs".into(),
            keys: vec![OTHER.repeat(32)],
            names: vec!["acme-labs-".into()],
            ..acme(Verified, &[])
        };
        let both = || vec![acme(Official, &["acme-"]), labs.clone()];
        check(both(), vec![entry("acme-labs-wiki", Verified, OTHER)]).unwrap();
        assert!(check(both(), vec![entry("acme-labs-wiki", Verified, ACME)]).is_err());
        assert!(check(both(), vec![entry("acme-wiki", Verified, OTHER)]).is_err());
    }

    #[test]
    fn the_list_of_publishers_is_checked() {
        let good = acme(Tier::Verified, &["acme-"]);
        let with = |change: &dyn Fn(&mut Publisher)| {
            let mut p = good.clone();
            change(&mut p);
            check(vec![p], vec![])
        };
        with(&|_| {}).unwrap();
        assert!(with(&|p| p.tier = Tier::Community).is_err());
        assert!(with(&|p| p.name = " ".into()).is_err());
        for text in ["Acme\n\nLabs", "Acme\u{2028}", "Acme \u{202e}Labs"] {
            assert!(with(&|p| p.name = text.into()).is_err(), "{text:?}");
            assert!(with(&|p| p.names = vec![text.into()]).is_err(), "{text:?}");
        }
        with(&|p| p.name = "アクメ Labs".into()).unwrap();
        assert!(with(&|p| p.keys = vec![]).is_err());
        assert!(with(&|p| p.keys = vec!["abc".into()]).is_err());
        assert!(with(&|p| p.names = vec!["".into()]).is_err());
        assert!(with(&|p| p.names = vec!["a-".into()]).is_err());
        assert!(
            check(vec![good.clone(), good.clone()], vec![]).is_err(),
            "twice"
        );
        let mut other = good.clone();
        other.name = "Other".into();
        assert!(
            check(vec![good, other], vec![]).is_err(),
            "one key, two publishers"
        );
    }

    #[test]
    fn one_slip_is_one_typing_mistake() {
        for (a, b) in [
            ("wiki", "wiki"),
            ("wiki", "wki"),
            ("wiki", "wikki"),
            ("wiki", "wiky"),
            ("wiki", "iwki"),
        ] {
            assert!(one_slip(a, b) && one_slip(b, a), "{a} {b}");
        }
        for (a, b) in [
            ("wiki", "wk"),
            ("wiki", "iwik"),
            ("wiki", "kiwi"),
            ("", "ab"),
        ] {
            assert!(!one_slip(a, b) && !one_slip(b, a), "{a} {b}");
        }
        assert!(!look_alike("s3", "s4"), "short names differ in one letter");
        assert!(look_alike("jira", "j1ra") && look_alike("modern", "modem"));
    }

    #[test]
    fn the_code_says_what_changes() {
        use Tier::*;
        let mut old = Connectors {
            publishers: vec![acme(Verified, &["acme-"])],
            connectors: vec![
                entry("acme-chat", Verified, ACME),
                entry("wiki", Community, OTHER),
            ],
        };
        assert_eq!(old.changes_from(&old), Vec::<String>::new());
        let mut new = old.clone();
        new.publishers[0].tier = Official;
        new.connectors[0].version = "1.1.0".into();
        new.connectors[0].hosts.push("files.example.com".into());
        new.connectors[1].publisher_key = "cc".repeat(32);
        new.connectors.push(entry("wikl", Community, OTHER));
        assert_eq!(
            new.changes_from(&old),
            [
                "Publisher `Acme` changes: tier from verified to official.",
                "Connector `acme-chat` changes, signed by the publisher `Acme`: version from 1.0.0 to 1.1.0; hosts from api.example.com to api.example.com, files.example.com.",
                "Connector `wiki` changes, signed with a key that no known publisher has: its signature.",
                "The connector `wiki` is signed with another key than before.",
                "New connector `wikl` 1.0.0, community, signed with a key that no known publisher has. It can reach: api.example.com. It can read the secrets: none.",
                "The name `wikl` looks like `wiki`.",
            ]
        );
        // A connector can bring more than before with the same package.
        let mut more = old.clone();
        old.connectors[0].data_types = Some(vec![EventKind::Chat]);
        more.connectors[0].data_types = Some(vec![EventKind::Chat, EventKind::Email]);
        more.connectors[1].languages = vec!["de".into()];
        assert_eq!(
            more.changes_from(&old),
            [
                "Connector `acme-chat` changes, signed by the publisher `Acme`: kinds of events from chat to chat, email.",
                "Connector `wiki` changes, signed with a key that no known publisher has: languages from none to de.",
            ]
        );
        more.connectors[0].data_types = None;
        assert!(
            more.changes_from(&old)[0]
                .ends_with("kinds of events from chat to all that its package names.")
        );
        let back = old.changes_from(&new);
        assert_eq!(
            back.last().unwrap(),
            "Connector `wikl` does not run any more."
        );
        let none = Connectors::default();
        assert_eq!(
            none.changes_from(&old)[0],
            "Publisher `Acme` is not known any more."
        );
        assert!(
            old.changes_from(&none)[0]
                .starts_with("New publisher `Acme`, verified. Its names: acme-.")
        );
    }
}
