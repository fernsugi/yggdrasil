//! Identifiers and content hashes.

use crate::error::{Error, Result};
use chrono::NaiveDate;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::fmt;

/// Hex SHA-256 of `bytes`.
pub fn sha256_hex(bytes: impl AsRef<[u8]>) -> String {
    hex::encode(Sha256::digest(bytes.as_ref()))
}

macro_rules! string_id {
    ($(#[$m:meta])* $name:ident) => {
        $(#[$m])*
        #[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(String);
        impl $name {
            /// The id as text.
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }
        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }
        impl AsRef<str> for $name {
            fn as_ref(&self) -> &str {
                &self.0
            }
        }
    };
}

string_id!(
    /// Id of a decision card, for example `dc-2026-12-03-7f3a9c21ab`.
    CardId
);
string_id!(
    /// Id of a tree node. A slug of lowercase letters, digits and `-`.
    NodeId
);
string_id!(
    /// Hash of a card content version, `sha256:<64 hex>`.
    ContentHash
);

impl CardId {
    /// Parse and check a card id.
    pub fn parse(s: &str) -> Result<Self> {
        let ok = s.len() >= 6
            && s.len() <= 64
            && s.starts_with("dc-")
            && s.bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-');
        if ok {
            Ok(Self(s.to_string()))
        } else {
            Err(Error::invalid(format!("bad card id: {s:?}")))
        }
    }

    /// Make a stable id from a date and a seed. The same seed gives the same id,
    /// so a retried event does not make a second card.
    pub fn derive(date: NaiveDate, seed: &str) -> Self {
        let h = sha256_hex(seed.as_bytes());
        Self(format!("dc-{}-{}", date.format("%Y-%m-%d"), &h[..10]))
    }

    /// The date in a derived id.
    pub fn day(&self) -> Option<NaiveDate> {
        self.0.get(3..13)?.parse().ok()
    }
}

impl NodeId {
    /// Parse and check a node id.
    pub fn parse(s: &str) -> Result<Self> {
        let ok = !s.is_empty()
            && s.len() <= 64
            && s.bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
            && !s.starts_with('-')
            && !s.ends_with('-');
        if ok {
            Ok(Self(s.to_string()))
        } else {
            Err(Error::invalid(format!("bad node id: {s:?}")))
        }
    }

    /// Make a new generated node id from a seed.
    pub fn derive(seed: &str) -> Self {
        Self(format!("n-{}", &sha256_hex(seed.as_bytes())[..10]))
    }

    /// Two hex characters that spread node folders over 256 buckets.
    pub fn bucket(&self) -> String {
        sha256_hex(self.0.as_bytes())[..2].to_string()
    }
}

impl ContentHash {
    /// Parse and check a content hash.
    pub fn parse(s: &str) -> Result<Self> {
        let ok = s
            .strip_prefix("sha256:")
            .is_some_and(|h| h.len() == 64 && h.bytes().all(|b| b.is_ascii_hexdigit()));
        if ok {
            Ok(Self(s.to_ascii_lowercase()))
        } else {
            Err(Error::invalid(format!("bad content hash: {s:?}")))
        }
    }

    /// Hash any serializable value through its canonical JSON form.
    pub fn of<T: Serialize>(value: &T) -> Result<Self> {
        let v = serde_json::to_value(value)?;
        Ok(Self(format!(
            "sha256:{}",
            sha256_hex(canonical_json(&v).as_bytes())
        )))
    }

    /// Short form for logs and branch names.
    pub fn short(&self) -> &str {
        &self.0[7..19]
    }
}

/// JSON with sorted keys and no extra spaces. Equal values give equal text,
/// so the hash does not depend on field order.
pub fn canonical_json(v: &serde_json::Value) -> String {
    fn write(v: &serde_json::Value, out: &mut String) {
        match v {
            serde_json::Value::Object(map) => {
                let mut keys: Vec<&String> = map.keys().collect();
                keys.sort();
                out.push('{');
                for (i, k) in keys.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    out.push_str(&serde_json::Value::String((*k).clone()).to_string());
                    out.push(':');
                    write(&map[*k], out);
                }
                out.push('}');
            }
            serde_json::Value::Array(items) => {
                out.push('[');
                for (i, item) in items.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    write(item, out);
                }
                out.push(']');
            }
            other => out.push_str(&other.to_string()),
        }
    }
    let mut out = String::new();
    write(v, &mut out);
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn card_id_is_stable_and_valid() {
        let d = NaiveDate::from_ymd_opt(2026, 12, 3).unwrap();
        let a = CardId::derive(d, "slack:123#timeout");
        let b = CardId::derive(d, "slack:123#timeout");
        assert_eq!(a, b);
        assert!(a.as_str().starts_with("dc-2026-12-03-"));
        assert_eq!(a.day(), Some(d));
        assert_eq!(CardId::parse("dc-by-hand").unwrap().day(), None);
        assert!(CardId::parse(a.as_str()).is_ok());
        assert!(CardId::parse("DC-1").is_err());
        assert!(CardId::parse("xx-2026").is_err());
    }

    #[test]
    fn node_id_rules() {
        assert!(NodeId::parse("engineering").is_ok());
        assert!(NodeId::parse("n-0a1b2c3d4e").is_ok());
        assert!(NodeId::parse("Bad Id").is_err());
        assert!(NodeId::parse("-x").is_err());
        assert!(NodeId::parse("").is_err());
        assert_eq!(NodeId::parse("eng").unwrap().bucket().len(), 2);
    }

    #[test]
    fn canonical_json_sorts_keys() {
        let a = json!({"b": 1, "a": [1, {"z": true, "y": null}]});
        let b = json!({"a": [1, {"y": null, "z": true}], "b": 1});
        assert_eq!(canonical_json(&a), canonical_json(&b));
        assert_eq!(canonical_json(&a), r#"{"a":[1,{"y":null,"z":true}],"b":1}"#);
        assert_eq!(ContentHash::of(&a).unwrap(), ContentHash::of(&b).unwrap());
    }

    #[test]
    fn content_hash_parse() {
        let h = ContentHash::of(&json!({"x": 1})).unwrap();
        assert_eq!(ContentHash::parse(h.as_str()).unwrap(), h);
        assert!(ContentHash::parse("sha256:abc").is_err());
        assert!(ContentHash::parse("md5:abc").is_err());
        assert_eq!(h.short().len(), 12);
    }
}
