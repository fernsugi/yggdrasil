//! Reading YAML that other people and systems write.

use crate::Result;
use serde::de::{
    DeserializeOwned, DeserializeSeed, Deserializer, EnumAccess, Error, MapAccess, SeqAccess,
    VariantAccess, Visitor,
};
use std::cell::Cell;
use std::fmt;

/// Read a YAML document. An alias repeats what its anchor holds, so a few
/// bytes can stand for a document that fills the memory. Such a document is
/// an error: with its aliases replaced, it can be about as large as one of
/// the same length without aliases.
pub fn from_str<T: DeserializeOwned>(text: &str) -> Result<T> {
    if text.contains('*') {
        let room = Cell::new(text.len().saturating_mul(2).saturating_add(1024));
        Room(&room).deserialize(serde_yaml_ng::Deserializer::from_str(text))?;
    }
    Ok(serde_yaml_ng::from_str(text)?)
}

/// Looks at one value, keeps nothing, and takes its size from the room that
/// is left.
#[derive(Clone, Copy)]
struct Room<'a>(&'a Cell<usize>);

impl Room<'_> {
    fn take<E: Error>(self, text: usize) -> std::result::Result<(), E> {
        // Without aliases every value has a byte or more in the text.
        let left = self.0.get().checked_sub(text + 1);
        self.0.set(
            left.ok_or_else(|| E::custom("the aliases in this YAML document repeat too much"))?,
        );
        Ok(())
    }
}

impl<'de> DeserializeSeed<'de> for Room<'_> {
    type Value = ();
    fn deserialize<D: Deserializer<'de>>(self, d: D) -> std::result::Result<(), D::Error> {
        d.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Room<'_> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a value")
    }
    fn visit_bool<E: Error>(self, _: bool) -> std::result::Result<(), E> {
        self.take(0)
    }
    fn visit_i64<E: Error>(self, _: i64) -> std::result::Result<(), E> {
        self.take(0)
    }
    fn visit_u64<E: Error>(self, _: u64) -> std::result::Result<(), E> {
        self.take(0)
    }
    fn visit_i128<E: Error>(self, _: i128) -> std::result::Result<(), E> {
        self.take(0)
    }
    fn visit_u128<E: Error>(self, _: u128) -> std::result::Result<(), E> {
        self.take(0)
    }
    fn visit_f64<E: Error>(self, _: f64) -> std::result::Result<(), E> {
        self.take(0)
    }
    fn visit_unit<E: Error>(self) -> std::result::Result<(), E> {
        self.take(0)
    }
    fn visit_none<E: Error>(self) -> std::result::Result<(), E> {
        self.take(0)
    }
    fn visit_some<D: Deserializer<'de>>(self, d: D) -> std::result::Result<(), D::Error> {
        self.deserialize(d)
    }
    fn visit_str<E: Error>(self, v: &str) -> std::result::Result<(), E> {
        self.take(v.len())
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> std::result::Result<(), A::Error> {
        self.take(0)?;
        while seq.next_element_seed(self)?.is_some() {}
        Ok(())
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> std::result::Result<(), A::Error> {
        self.take(0)?;
        while map.next_key_seed(self)?.is_some() {
            map.next_value_seed(self)?;
        }
        Ok(())
    }
    fn visit_enum<A: EnumAccess<'de>>(self, tagged: A) -> std::result::Result<(), A::Error> {
        let (_, value) = tagged.variant_seed(self)?;
        value.newtype_variant_seed(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::policy::Policy;
    use crate::repo::parse_node;
    use serde_json::{Value, json};

    /// A small document that stands for a huge one.
    fn bomb(first: &str) -> String {
        let text = "x".repeat(10_000);
        let many = "*a, ".repeat(10_000);
        format!("{first}\nx-a: &a {text}\nx-b: [{many}]\n")
    }

    #[test]
    fn aliases_work_until_they_repeat_too_much() {
        let v: Value = from_str("a: &a {b: [1, ~, true, 1.5]}\nc: *a\nd: '*'\n").unwrap();
        assert_eq!(v["c"], json!({ "b": [1, null, true, 1.5] }));
        let e = from_str::<Value>(&bomb("a: 1")).unwrap_err();
        assert!(e.to_string().contains("repeat too much"), "{e}");
        // Lists of lists: each level is ten times larger.
        let mut levels = "- &a0 [x, x, x, x, x, x, x, x, x, x]\n".to_string();
        for n in 1..12 {
            let item = format!("*a{}, ", n - 1);
            levels += &format!("- &a{n} [{}]\n", item.repeat(10));
        }
        assert!(from_str::<Value>(&levels).is_err());
        // An alias can be a key or have a tag.
        let keys = format!(
            "- &a {}\n- [{}]\n",
            "x".repeat(9_999),
            "{*a : 1}, ".repeat(999)
        );
        assert!(from_str::<Value>(&keys).is_err());
        let tags = format!(
            "- &a {}\n- [{}]\n",
            "x".repeat(9_999),
            "!t [*a], ".repeat(999)
        );
        assert!(from_str::<Value>(&tags).is_err());
    }

    #[test]
    fn a_document_without_repeats_always_has_room() {
        // The forms that have the most values for each byte.
        for (start, form, end) in [
            ("[", "1,", "1]"),
            ("[", "{},", "1]"),
            ("[", "{a},", "1]"),
            ("", "- \n", "- 1"),
            ("", "-\n", "- 1"),
            ("[\"", "\\P", "\"]"),
            ("[\"", "\\_", "\"]"),
        ] {
            let text = format!("{start}{}{end} # *", form.repeat(50_000));
            assert!(from_str::<Value>(&text).is_ok(), "{form:?}");
        }
        let keys: String = (0..50_000).map(|n| format!("{n},")).collect();
        assert!(from_str::<Value>(&format!("{{{keys}}} # *")).is_ok());
    }

    #[test]
    fn the_files_of_the_tree_repository_are_read_this_way() {
        for name in ["levels", "filters", "settings", "connectors"] {
            let file = |n: &str| (n == name).then(|| bomb(""));
            let e = Policy::load(file).unwrap_err().to_string();
            assert!(e.contains("repeat too much"), "{name}: {e}");
        }
        let node = bomb("id: people\ntitle: People\nsummary: People.");
        let e = parse_node(node.as_bytes()).unwrap_err().to_string();
        assert!(e.contains("repeat too much"), "{e}");
    }
}
