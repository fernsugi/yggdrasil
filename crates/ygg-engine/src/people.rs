//! Who took part: the accounts of the source systems and the person ids of
//! the organization. Raw account names and e-mail addresses never get into
//! cards.

use crate::actor::{Actor, Scope};
use crate::engine::Engine;
use serde_json::json;
use ygg_core::event::Event;
use ygg_core::ids::sha256_hex;
use ygg_core::{Error, Result};

/// Longest person id, in bytes.
const MAX_PERSON_BYTES: usize = 128;

/// Where the store keeps the person of an account.
const IDENTITY: &str = "identity";

/// Fail unless this can be a person id. The error does not repeat the text:
/// it can be an address.
pub fn check_person(id: &str) -> Result<()> {
    let bad = id.trim().is_empty()
        || id.len() > MAX_PERSON_BYTES
        || id.contains('@')
        || id.chars().any(char::is_control);
    if bad {
        return Err(Error::invalid(
            "people must be person ids, not e-mail addresses or empty text",
        ));
    }
    Ok(())
}

/// The start of the id of an account that nobody mapped.
const OPAQUE: &str = "ext-";

/// Always the same id for an account that nobody mapped.
fn opaque(source: &str, account: &str) -> String {
    let hash = sha256_hex(format!("{source}:{account}"));
    format!("{OPAQUE}{}", &hash[..12])
}

/// Nobody knows who this is, so nobody can tell this person anything.
pub(crate) fn is_opaque(id: &str) -> bool {
    let hash = id.strip_prefix(OPAQUE);
    hash.is_some_and(|h| h.len() == 12 && h.bytes().all(|b| b.is_ascii_hexdigit()))
}

impl Engine {
    /// Record that an account in a source system belongs to a person.
    pub async fn map_identity(
        &self,
        actor: &Actor,
        source: &str,
        external: &str,
        person: &str,
    ) -> Result<()> {
        actor.require(Scope::Admin)?;
        // A name that no event can have would never fit.
        Event::validate_key(source, external)?;
        check_person(person)?;
        self.audit(
            &actor.id,
            "admin.map_identity",
            source,
            json!({ "person": person }),
        )
        .await;
        self.store
            .kv_put(IDENTITY, &format!("{source}:{external}"), json!(person))
            .await
    }

    /// The person of an account, when an admin mapped it.
    async fn person_of(&self, source: &str, account: &str) -> Result<Option<String>> {
        let known = self
            .store
            .kv_get(IDENTITY, &format!("{source}:{account}"))
            .await?;
        Ok(known.and_then(|v| v.as_str().map(str::to_string)))
    }

    /// Turn accounts of a source system into person ids. An unknown account
    /// becomes an opaque `ext-` id.
    pub async fn resolve_people(&self, source: &str, externals: &[String]) -> Result<Vec<String>> {
        let mut out = Vec::with_capacity(externals.len());
        for account in externals {
            let person = self.person_of(source, account).await?;
            out.push(person.unwrap_or_else(|| opaque(source, account)));
        }
        Ok(out)
    }

    /// The people of an event in the standard format, which has person ids
    /// already. An account that an admin mapped becomes its person all the
    /// same, and what cannot be a person id becomes an opaque id.
    pub async fn person_ids(&self, source: &str, given: &[String]) -> Result<Vec<String>> {
        let mut out: Vec<String> = Vec::with_capacity(given.len());
        for id in given {
            let person = match self.person_of(source, id).await? {
                Some(person) => person,
                None if check_person(id).is_ok() => id.clone(),
                None => opaque(source, id),
            };
            if !out.contains(&person) {
                out.push(person);
            }
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_unknown_account_is_seen_as_one() {
        let unknown = opaque("slack", "sam@example.com");
        assert!(is_opaque(&unknown), "{unknown}");
        for known in ["emp-1", "ext-sales", "ext-", "0123456789ab"] {
            assert!(!is_opaque(known), "{known}");
        }
    }

    #[test]
    fn a_person_id_is_no_address() {
        for good in ["emp-123", "Sam Lee", "田中", "svc.deploy"] {
            check_person(good).unwrap();
        }
        let long = "x".repeat(MAX_PERSON_BYTES + 1);
        for bad in ["", "  ", "sam@example.com", "emp\n1", &long] {
            let error = check_person(bad).unwrap_err().to_string();
            assert!(!error.contains("sam"), "{error}");
        }
    }
}
