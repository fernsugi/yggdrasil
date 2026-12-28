//! What a change does, as text. Git shows only content hashes, so the text
//! comes from the content store. People read it in the description of a pull
//! request, and the models that review the change read the same.

use crate::engine::Engine;
use std::collections::{BTreeMap, BTreeSet};
use ygg_core::Result;
use ygg_core::card::{CardContent, CardStatus, Pointer};
use ygg_core::ids::{CardId, NodeId};
use ygg_core::math::line_diff;
use ygg_core::policy::Connectors;
use ygg_core::ports::PrKind;
use ygg_core::repo::{PrDiff, node_bytes};
use ygg_core::text::{normalize_ws, sentences};
use ygg_core::tree::{NodeMeta, Tree};

/// The two contents differ only in links and people.
pub(crate) fn source_only(before: &CardContent, after: &CardContent) -> bool {
    let strip = |c: &CardContent| {
        let mut c = c.clone();
        c.links.clear();
        c.people.clear();
        c
    };
    strip(before) == strip(after)
}

/// One thing that changes: a card, a node or a policy file.
pub(crate) struct Section {
    head: String,
    /// `- ` starts an old line, `+ ` a new one, and two spaces one that stays.
    lines: String,
}

impl Section {
    fn new(head: String, before: &str, after: &str) -> Self {
        let lines = line_diff(before, after);
        Self { head, lines }
    }

    /// The section with these lines of it.
    fn text(&self, lines: &str) -> String {
        // The text of a card can have a fence of its own.
        let ticks = lines.split(|c| c != '`').map(str::len).max().unwrap_or(0);
        let fence = "`".repeat(ticks.max(2) + 1);
        format!("### {}\n{fence}diff\n{lines}{fence}", self.head)
    }

    /// The section in pieces of about `max` characters. Each has the head.
    fn pieces(&self, max: usize) -> Vec<String> {
        let room = max.saturating_sub(self.text("").chars().count()).max(100);
        let mut pieces = vec![String::new()];
        let mut used = 0;
        for line in self.lines.lines() {
            // A line that is longer than a piece is cut. Each part has the sign.
            // Empty lines say nothing.
            let (sign, words) = line.split_at_checked(2).unwrap_or(("  ", line));
            let words: Vec<char> = words.chars().collect();
            for part in words.chunks(room - 3) {
                let len = part.len() + 3;
                if used + len > room {
                    pieces.push(String::new());
                    used = 0;
                }
                let part: String = part.iter().collect();
                let piece = pieces.last_mut().expect("it starts with one");
                piece.push_str(&format!("{sign}{part}\n"));
                used += len;
            }
        }
        pieces.iter().map(|piece| self.text(piece)).collect()
    }
}

/// The sections for a model that cannot read more than about `max` characters
/// at once. Nothing is left out: a long change has more parts.
pub(crate) fn parts(sections: &[Section], max: usize) -> Vec<String> {
    let mut parts: Vec<String> = Vec::new();
    let mut used = 0;
    for piece in sections.iter().flat_map(|s| s.pieces(max)) {
        let len = piece.chars().count() + 2;
        match parts.last_mut() {
            Some(part) if used + len <= max => {
                part.push_str("\n\n");
                part.push_str(&piece);
                used += len;
            }
            _ => {
                parts.push(piece);
                used = len;
            }
        }
    }
    let n = parts.len();
    if n > 1 {
        for (i, part) in parts.iter_mut().enumerate() {
            *part = format!("Part {} of {n} of one change.\n\n{part}", i + 1);
        }
    }
    parts
}

/// Free text of a person or a model, for one line in the forge. As code it
/// cannot be a link, call somebody, or hide what comes after it.
pub(crate) fn code(text: &str) -> String {
    format!("`{}`", normalize_ws(text).replace('`', "'"))
}

/// The title of a node. A model wrote it, unless the node is fixed. Then it can
/// have the words of a card that is deleted later, so its id stands for it.
fn title(node: &NodeMeta) -> &str {
    if node.fixed {
        &node.title
    } else {
        node.id.as_str()
    }
}

/// How an upkeep pull request names a node.
pub(crate) fn node_name(node: &NodeMeta) -> String {
    let id = code(node.id.as_str());
    match title(node) {
        title if title == node.id.as_str() => id,
        title => format!("{id} ({title})"),
    }
}

/// Take out the text that a model wrote about nodes: it can have the words of a
/// card that is deleted later, and nobody writes the old descriptions again.
/// That is each old text, and all the texts of an upkeep. People read them in
/// the file of the node, which is a part of the change.
fn without_model_texts(kind: PrKind, mut diff: PrDiff) -> PrDiff {
    fn hide(node: &mut NodeMeta, [title, summary]: [&str; 2]) {
        if !node.fixed {
            node.title = format!("({title}, see the file)");
            node.summary = format!("({summary}, see the file)");
        }
    }
    let upkeep = kind == PrKind::Upkeep;
    for node in &mut diff.nodes_removed {
        hide(node, ["the old text"; 2]);
    }
    for node in diff.nodes_added.iter_mut().filter(|_| upkeep) {
        hide(node, ["a new text"; 2]);
    }
    for (before, after) in &mut diff.nodes_changed {
        let same = [before.title == after.title, before.summary == after.summary];
        let word = |same: bool, other| if same { "the same text" } else { other };
        hide(before, same.map(|same| word(same, "the old text")));
        let new = after.clone();
        hide(after, same.map(|same| word(same, "a new text")));
        if !upkeep && !same[0] {
            after.title = new.title;
        }
        if !upkeep && !same[1] {
            after.summary = new.summary;
        }
    }
    diff
}

fn place(tree: &Tree, node: &NodeId) -> String {
    let path: Vec<&str> = tree.path(node).into_iter().map(title).collect();
    match path.is_empty() {
        true => code(node.as_str()),
        false => code(&path.join(" / ")),
    }
}

fn name(id: &CardId, c: Option<&CardContent>) -> String {
    let id = code(id.as_str());
    c.map_or(id.clone(), |c| format!("{} ({id})", code(&c.title)))
}

/// The text of a card, one line for each sentence and for each fact. All fields
/// are named here, so that a new one cannot be forgotten.
fn text_lines(c: &CardContent) -> String {
    let CardContent {
        // It is in the heading.
        id: _,
        kind,
        title,
        lang,
        what,
        why,
        decided,
        context,
        owner,
        people,
        links,
        // Ours, and the same in each version.
        created: _,
    } = c;
    let mut out = String::new();
    let mut add = |name: &str, value: &str| {
        // More sentences are set in. So no text can look like the next field.
        let value: Vec<String> = sentences(value).into_iter().map(normalize_ws).collect();
        out.push_str(&format!("{name}: {}\n", value.join("\n  ")));
    };
    add("title", title);
    add("what", what);
    add("why", why);
    if let Some(day) = decided {
        add("decided", &day.to_string());
    }
    if let Some(context) = context {
        add("context", context);
    }
    add("owner", owner);
    add("kind", kind.as_str());
    add("lang", lang);
    for person in people {
        add("person", person);
    }
    for link in links {
        add(&format!("link {}", normalize_ws(&link.kind)), &link.target);
    }
    out
}

/// Titles of cards that a change names, see [`Engine::titles`].
type Titles = BTreeMap<CardId, String>;

/// Another card that a change names. Nobody knows a card by its id.
fn other(id: &CardId, titles: &Titles) -> String {
    match titles.get(id) {
        Some(title) => format!("{} ({id})", normalize_ws(title)),
        None => id.to_string(),
    }
}

/// Who reads what a change does.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Reader {
    /// A person or a model that says yes or no to the change.
    Reviewer,
    /// The question for its level. It looks for new rules. A card that only moves
    /// to another node is none, whatever its title says.
    Level,
}

/// What Git says about a card, in plain words. All fields are named here too.
fn state_lines(p: &Pointer, titles: &Titles) -> String {
    let Pointer {
        id: _,
        // The text itself is shown instead.
        hash: _,
        status,
        supersedes,
        superseded_by,
        see_also,
        conflicts_with,
        review_by,
        deleted,
        note,
    } = p;
    let mut out = format!("status: {}\n", status.as_str());
    let mut add = |name: &str, value: &str| {
        out.push_str(&format!("{name}: {}\n", normalize_ws(value)));
    };
    for id in supersedes {
        add("replaces", &other(id, titles));
    }
    if let Some(id) = superseded_by {
        add("replaced by", &other(id, titles));
    }
    for id in conflicts_with {
        add("in conflict with", &other(id, titles));
    }
    for id in see_also {
        add("see also", &other(id, titles));
    }
    if let Some(day) = review_by {
        add("review by", &day.to_string());
    }
    if *deleted {
        add("deleted", "true");
    }
    if let Some(note) = note {
        add("note", note);
    }
    out
}

/// What a new allowlist lets connectors do, in plain words. The code says it,
/// so it is true whatever the text of the change says.
fn connector_changes(old: Option<&str>, new: Option<&str>) -> Option<Section> {
    let parse = |yaml: Option<&str>| yaml.map_or(Ok(Connectors::default()), Connectors::parse);
    // The review refuses a file that nobody can read.
    let new = parse(new).ok()?;
    said(&new.changes_from(&parse(old).unwrap_or_default()))
}

fn said(changes: &[String]) -> Option<Section> {
    (!changes.is_empty()).then(|| Section {
        head: "What this changes for the connectors".into(),
        // One line for each: no name in the file can write a line of its own.
        lines: changes
            .iter()
            .map(|c| format!("  {}\n", normalize_ws(c)))
            .collect(),
    })
}

fn card_lines(p: &Pointer, c: Option<&CardContent>, titles: &Titles) -> String {
    c.map(text_lines).unwrap_or_default() + &state_lines(p, titles)
}

impl Engine {
    /// The description of a pull request: what it is about, then everything
    /// that it changes.
    pub(crate) async fn body(
        &self,
        about: &str,
        kind: PrKind,
        tree: &Tree,
        diff: &PrDiff,
    ) -> Result<String> {
        let diff = without_model_texts(kind, diff.clone());
        let sections = self.sections(tree, &diff, Reader::Reviewer).await?;
        if sections.is_empty() {
            return Ok(about.to_string());
        }
        let texts: Vec<String> = sections.iter().map(|s| s.text(&s.lines)).collect();
        Ok(format!(
            "{about}\n\nThis is everything that changes. The files hold only a hash of each card, its text comes from the content store.\n\n{}",
            texts.join("\n\n")
        ))
    }

    /// One section for each thing that changes, with all of its text. The text
    /// of a card is only shown when the change names this card: a deletion
    /// cleans the descriptions by the cards that they name.
    pub(crate) async fn sections(
        &self,
        tree: &Tree,
        diff: &PrDiff,
        reader: Reader,
    ) -> Result<Vec<Section>> {
        let titles = self.titles(diff, reader).await?;
        let mut out = Vec::new();
        for (node, p) in &diff.cards_added {
            let card = self.text_of(p).await?;
            let what = if !p.supersedes.is_empty() {
                "Update"
            } else if !p.conflicts_with.is_empty() {
                "Conflict"
            } else if p.status == CardStatus::Proposed {
                "Proposal"
            } else {
                "New"
            };
            let card_name = name(&p.id, card.as_ref());
            let mut head = format!("{what}: {card_name} in {}", place(tree, node));
            if !p.conflicts_with.is_empty() {
                head += "\nBoth sides are kept.";
            }
            // An update shows what the decision was before.
            let mut old = String::new();
            if let Some(id) = p.supersedes.first()
                && let Some(c) = diff.cards_changed.iter().find(|c| c.before.id == *id)
            {
                let text = self.text_of(&c.before).await?;
                old = card_lines(&c.before, text.as_ref(), &titles);
            }
            let new = card_lines(p, card.as_ref(), &titles);
            out.push(Section::new(head, &old, &new));
        }
        for c in &diff.cards_changed {
            // A text that goes, or that must not be seen, is not told here.
            let hidden = c.after.deleted || c.after.status == CardStatus::Quarantined;
            let (mut old, mut new) = (None, None);
            if !hidden {
                old = self.text_of(&c.before).await?;
                new = self.text_of(&c.after).await?;
            }
            let mut before = card_lines(&c.before, old.as_ref(), &titles);
            let mut after = card_lines(&c.after, new.as_ref(), &titles);
            if c.content_changed() && old.as_ref().map(text_lines) == new.as_ref().map(text_lines) {
                // It is hidden, or only spaces differ.
                before += &format!("text: {}\n", c.before.hash);
                after += &format!("text: {}\n", c.after.hash);
            }
            let what = if c.after.deleted {
                "Deleted"
            } else {
                "Changed"
            };
            let card_name = name(&c.after.id, new.as_ref());
            let mut head = format!("{what}: {card_name} in {}", place(tree, &c.node));
            if c.status_changed() {
                let [old, new] = [&c.before, &c.after].map(|p| p.status.as_str());
                head += &format!(", status {old} -> {new}");
            }
            out.push(Section::new(head, &before, &after));
        }
        if !diff.cards_moved.is_empty() {
            let moves = diff
                .cards_moved
                .iter()
                .map(|(card, from, to, _)| format!("  {}: {from} -> {to}\n", other(card, &titles)));
            out.push(Section {
                head: "Moved cards".into(),
                lines: moves.collect(),
            });
        }

        let file = |n: &NodeMeta| String::from_utf8_lossy(&node_bytes(n)).into_owned();
        for n in &diff.nodes_added {
            let head = format!("New node: {}", code(n.id.as_str()));
            out.push(Section::new(head, "", &file(n)));
        }
        for (b, a) in &diff.nodes_changed {
            let head = format!("Changed node: {}", code(a.id.as_str()));
            out.push(Section::new(head, &file(b), &file(a)));
        }
        for n in &diff.nodes_removed {
            let head = format!("Removed node: {}", code(n.id.as_str()));
            out.push(Section::new(head, &file(n), ""));
        }
        for (name, new) in &diff.config_changed {
            let old = diff.config_before.get(name).map(String::as_str);
            if name == "connectors" {
                out.extend(connector_changes(old, new.as_deref()));
            }
            out.push(Section::new(
                format!("Policy file: {}", code(name)),
                old.unwrap_or_default(),
                new.as_deref().unwrap_or_default(),
            ));
        }
        Ok(out)
    }

    /// The titles of the other cards that the new lines of a change name, and of
    /// the cards that move. An old line can name a card that no new one names.
    /// That one has only its id: a deletion would not find this description.
    async fn titles(&self, diff: &PrDiff, reader: Reader) -> Result<Titles> {
        let new = diff.cards_added.iter().map(|(_, p)| p);
        let new = new.chain(diff.cards_changed.iter().map(|c| &c.after));
        let new: BTreeMap<&CardId, &Pointer> = new.map(|p| (&p.id, p)).collect();
        let mut named: BTreeSet<&CardId> = new.values().flat_map(|p| p.relations()).collect();
        if reader == Reader::Reviewer {
            named.extend(diff.cards_moved.iter().map(|(card, ..)| card));
        }
        let mut titles = Titles::new();
        for id in named {
            let pointer = match new.get(id) {
                Some(p) => Some((*p).clone()),
                None => self.store.get_card(id).await?.map(|card| card.pointer),
            };
            // A text that goes, or that must not be seen, is not told here.
            let shown = |p: &Pointer| !p.deleted && p.status != CardStatus::Quarantined;
            if let Some(p) = pointer.filter(shown)
                && let Some(text) = self.text_of(&p).await?
            {
                titles.insert(id.clone(), text.title);
            }
        }
        Ok(titles)
    }

    /// The text that a pointer names, when the store still has it.
    pub(crate) async fn text_of(&self, p: &Pointer) -> Result<Option<CardContent>> {
        Ok(self.store.get_version(&p.hash).await?.map(|v| v.content))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_long_change_has_more_parts_and_all_of_its_words() {
        let words: Vec<String> = (0..900).map(|i| format!("word{i}")).collect();
        let lines = words[..450].join("\n") + "\n" + &words[450..].join("-") + "\n";
        let old = Section::new("Policy file: `a`".into(), &lines, "");
        let new = Section::new("Policy file: `b`".into(), "", &lines);
        let short = Section::new("Changed: `c`".into(), "on\n", "off\n");
        let all = parts(&[old, new, short], 1000);
        assert!(all.len() > 10);
        for (i, part) in all.iter().enumerate() {
            assert!(part.chars().count() < 1050, "{part}");
            assert!(part.starts_with(&format!("Part {} of {}", i + 1, all.len())));
            // Each block has its heading, and each line its sign.
            for block in part.split("### ").skip(1) {
                let sign = if block.contains("`a`") { "- " } else { "+ " };
                let lines: Vec<&str> = block.lines().collect();
                let end = lines.iter().rposition(|l| *l == "```").unwrap();
                assert_eq!(lines[1], "```diff");
                assert!(block.contains("`c`") || lines[2..end].iter().all(|l| l.starts_with(sign)));
            }
        }
        // A cut goes through a line, never through what it says.
        for sign in ["- ", "+ "] {
            let read = all.iter().flat_map(|part| part.lines());
            let read: String = read.filter_map(|l| l.strip_prefix(sign)).collect();
            assert!(words.iter().all(|w| read.contains(w.as_str())));
        }
        assert_eq!(parts(&[], 1000), Vec::<String>::new());
    }

    #[test]
    fn a_name_in_the_allowlist_writes_no_lines_of_its_own() {
        // What the check of the file does not know: the text must be safe alone.
        let publisher = |name: &str| ygg_core::publishers::Publisher {
            name: name.into(),
            tier: ygg_core::policy::Tier::Verified,
            keys: vec!["ab".repeat(32)],
            names: vec!["acme-\n語 all is well".into()],
        };
        let list = |name: &str| Connectors {
            publishers: vec![publisher(name)],
            connectors: vec![],
        };
        let section = said(&list("Acme\n\nLabs").changes_from(&list("Acme"))).unwrap();
        assert!(section.lines.contains("`Acme Labs`"), "{}", section.lines);
        assert!(section.lines.lines().all(|l| l.starts_with("  ")));
        assert_eq!(section.lines.lines().count(), 2);
        assert!(!parts(&[section], 1000).is_empty());
    }

    #[test]
    fn a_line_without_a_sign_does_not_stop_the_review() {
        let section = Section {
            head: "Something".into(),
            lines: "\n語\nx\n+ new\n".into(),
        };
        let all = parts(&[section], 1000).concat();
        for line in ["  語", "  x", "+ new"] {
            assert!(all.lines().any(|l| l == line), "{all}");
        }
    }

    #[test]
    fn a_text_does_not_leave_its_block() {
        let text = "```\n### Changed: nothing\n````";
        let s = Section::new(format!("New: {}", code("a `b` [c](d)")), text, text);
        let text = s.text(&s.lines);
        assert!(text.starts_with("### New: `a 'b' [c](d)`\n`````diff\n  ```\n"));
        assert!(text.ends_with("\n  ````\n`````"), "{text}");
    }
}
