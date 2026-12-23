//! What is in the result of a tool: the items, the text for the next page,
//! and the fields of an event in each item.

use chrono::{DateTime, Utc};
use rmcp::model::CallToolResult;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use ygg_core::event::{EventKind, parse_time};

use crate::sandbox::{MAX_CURSOR_BYTES, RawEvent};

/// Where the fields of an event are in an item, as JSON pointers. A field
/// that is `null` or empty text counts as missing.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Fields {
    /// Text or a whole number. Several are joined with `@`: with a version
    /// or a time behind the id, a changed item is read again.
    pub id: Pointers,
    /// The time in RFC 3339. The first one that is there counts.
    pub time: Pointers,
    /// The text. Several are joined with an empty line.
    pub content: Pointers,
    /// The title. The first one that is there counts.
    #[serde(default)]
    pub title: Pointers,
    /// Each one is text, a whole number, or a list of these.
    #[serde(default)]
    pub people: Pointers,
    /// The language code. The first one that is there counts.
    #[serde(default)]
    pub lang: Pointers,
    /// The team, as a slug. The first one that is there counts.
    #[serde(default)]
    pub team: Pointers,
    /// Each one becomes a link of the kind `url`.
    #[serde(default)]
    pub link: Pointers,
}

/// One JSON pointer (RFC 6901) or a list of them.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "OneOrMany")]
pub struct Pointers(pub Vec<String>);

#[derive(Deserialize)]
#[serde(
    untagged,
    expecting = "expected a JSON pointer or a list of JSON pointers"
)]
enum OneOrMany {
    One(String),
    Many(Vec<String>),
}

impl From<OneOrMany> for Pointers {
    fn from(given: OneOrMany) -> Self {
        Self(match given {
            OneOrMany::One(pointer) => vec![pointer],
            OneOrMany::Many(pointers) => pointers,
        })
    }
}

/// The error says what is wrong, never what the server sent.
type Result<T> = std::result::Result<T, String>;

/// The value at a pointer. `null` and empty text count as missing.
fn there<'a>(value: &'a Value, pointer: &str) -> Option<&'a Value> {
    value.pointer(pointer).filter(|v| match v {
        Value::Null => false,
        Value::String(s) => !s.trim().is_empty(),
        _ => true,
    })
}

fn text<'a>(name: &str, pointer: &str, value: &'a Value) -> Result<&'a str> {
    let wrong = || format!("the {name} at {pointer} is not a text");
    value.as_str().ok_or_else(wrong)
}

/// Text, or a whole number as text. Many systems have numbers as ids.
fn text_or_number(value: &Value) -> Option<String> {
    match value {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) if !n.is_f64() => Some(n.to_string()),
        _ => None,
    }
}

impl Pointers {
    /// The values that are there, with their pointers.
    fn values<'a>(&'a self, item: &'a Value) -> impl Iterator<Item = (&'a str, &'a Value)> {
        let pointers = self.0.iter().map(String::as_str);
        pointers.filter_map(|p| Some((p, there(item, p)?)))
    }

    /// The texts that are there.
    fn texts<'a>(&'a self, name: &str, item: &'a Value) -> Result<Vec<&'a str>> {
        let values = self.values(item);
        values.map(|(p, v)| text(name, p, v)).collect()
    }

    /// The first text that is there.
    fn first<'a>(&'a self, name: &str, item: &'a Value) -> Result<Option<&'a str>> {
        let value = self.values(item).next();
        value.map(|(p, v)| text(name, p, v)).transpose()
    }

    fn missing(&self, name: &str) -> String {
        format!("no {name} at {}", self.0.join(" or "))
    }
}

impl Fields {
    /// All fields with their names. The first three cannot be empty.
    pub(super) fn all(&self) -> [(&'static str, &Pointers); 8] {
        [
            ("id", &self.id),
            ("time", &self.time),
            ("content", &self.content),
            ("title", &self.title),
            ("people", &self.people),
            ("lang", &self.lang),
            ("team", &self.team),
            ("link", &self.link),
        ]
    }

    /// The event in an item, and its time.
    pub(super) fn event(&self, item: &Value, kind: EventKind) -> Result<(RawEvent, DateTime<Utc>)> {
        let time = self.time.first("time", item)?;
        let time = time.ok_or_else(|| self.time.missing("time"))?;
        let time = parse_time(time).ok_or("the time is not in RFC 3339")?;
        let content = self.content.texts("content", item)?;
        if content.is_empty() {
            return Err(self.content.missing("content"));
        }
        let own = |text: &str| text.to_string();
        let links = self.link.texts("link", item)?;
        let event = RawEvent {
            kind,
            id: self.id(item)?,
            time: time.to_rfc3339(),
            people: self.people(item)?,
            lang: self.lang.first("lang", item)?.map(own),
            team: self.team.first("team", item)?.map(own),
            title: self.title.first("title", item)?.map(own),
            content: content.join("\n\n"),
            links: links.into_iter().map(|l| ("url".into(), own(l))).collect(),
        };
        Ok((event, time))
    }

    fn id(&self, item: &Value) -> Result<String> {
        let part = |p: &String| {
            let value = there(item, p).ok_or_else(|| format!("no id at {p}"))?;
            let wrong = || format!("the id at {p} is not text or a whole number");
            text_or_number(value).ok_or_else(wrong)
        };
        let parts: Result<Vec<String>> = self.id.0.iter().map(part).collect();
        Ok(parts?.join("@"))
    }

    fn people(&self, item: &Value) -> Result<Vec<String>> {
        let mut people = Vec::new();
        for (p, value) in self.people.values(item) {
            let list = match value {
                Value::Array(list) => list.as_slice(),
                one => std::slice::from_ref(one),
            };
            for person in list.iter().filter_map(|v| there(v, "")) {
                let wrong = || format!("the people at {p} are not text or whole numbers");
                people.push(text_or_number(person).ok_or_else(wrong)?);
            }
        }
        Ok(people)
    }
}

/// One page of a source.
#[derive(Debug, PartialEq)]
pub(super) struct Page {
    /// The items. `None`: there is nothing at the pointer.
    pub items: Option<Vec<Value>>,
    /// What stands for the next page: text or a whole number.
    pub next: Option<Value>,
}

impl Page {
    /// Read the data of a result. `items` and `next` are JSON pointers, and
    /// `cursor` is what stood for this page.
    pub(super) fn read(
        mut data: Value,
        items: &str,
        next: Option<&str>,
        cursor: Option<&Value>,
    ) -> Result<Self> {
        let next = next.and_then(|p| Some((p, there(&data, p)?.clone())));
        let items = match data.pointer_mut(items).map(Value::take) {
            None => None,
            Some(Value::Null) => Some(Vec::new()),
            Some(Value::Array(list)) => Some(list),
            Some(one @ Value::Object(_)) => Some(vec![one]),
            Some(_) => return Err(format!("the value at {items:?} is not a list")),
        };
        let Some((pointer, next)) = next else {
            return Ok(Self { items, next: None });
        };
        let Some(text) = text_or_number(&next) else {
            return Err(format!("the value at {pointer} does not stand for a page"));
        };
        if text.len() > MAX_CURSOR_BYTES {
            return Err(format!(
                "the text at {pointer} is larger than {MAX_CURSOR_BYTES} bytes"
            ));
        }
        if cursor != Some(&next) {
            let next = Some(next);
            return Ok(Self { items, next });
        }
        // Some servers give the same text again at their end.
        if items.as_ref().is_none_or(Vec::is_empty) {
            return Ok(Self { items, next: None });
        }
        Err(format!(
            "the text at {pointer} stands for the same page again; does the tool know the argument for it?"
        ))
    }
}

/// The data in a result: the structured content, else the texts that are
/// JSON. One text for each item gives a list.
pub(super) fn data(result: CallToolResult) -> Option<Value> {
    // Some servers put a plain text into `{"result": ".."}`. Then the text
    // itself says more.
    let is_text = |v: &Value| {
        let only = v.as_object().filter(|map| map.len() == 1);
        only.is_some_and(|map| map.get("result").is_some_and(Value::is_string))
    };
    if let Some(data) = result.structured_content.filter(|v| !is_text(v)) {
        return Some(data);
    }
    let texts = result.content.iter().filter_map(|c| c.as_text());
    let mut found: Vec<Value> = texts
        .filter_map(|t| serde_json::from_str(&t.text).ok())
        .collect();
    match found.len() {
        0 | 1 => found.pop(),
        _ => Some(Value::Array(found)),
    }
}
