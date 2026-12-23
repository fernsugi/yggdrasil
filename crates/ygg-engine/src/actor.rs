//! Who calls the engine and what they can do.

use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use ygg_core::{Error, Result};

/// A permission.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Scope {
    /// Read cards and the tree.
    Read,
    /// Log decisions and propose changes.
    Write,
    /// Submit raw events for any source system (connectors).
    Ingest,
    /// Admin tools: policy, tree nodes, quarantine, health, audit log. Also
    /// everything that the owner of a card or a held item can do.
    Admin,
    /// The emergency stop and instant quarantine.
    Emergency,
}

/// The caller of an engine method.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Actor {
    /// Person id, agent id or service name.
    pub id: String,
    /// Groups from the identity provider.
    pub groups: BTreeSet<String>,
    /// Permissions.
    pub scopes: BTreeSet<Scope>,
}

impl Actor {
    /// A normal employee or agent: read and write.
    pub fn member(id: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            groups: BTreeSet::new(),
            scopes: [Scope::Read, Scope::Write].into(),
        }
    }

    /// A trusted internal caller with every permission.
    pub fn system(id: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            groups: BTreeSet::new(),
            scopes: [
                Scope::Read,
                Scope::Write,
                Scope::Ingest,
                Scope::Admin,
                Scope::Emergency,
            ]
            .into(),
        }
    }

    /// Add groups.
    pub fn with_groups(mut self, groups: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.groups.extend(groups.into_iter().map(Into::into));
        self
    }

    /// Add permissions.
    pub fn with_scopes(mut self, scopes: impl IntoIterator<Item = Scope>) -> Self {
        self.scopes.extend(scopes);
        self
    }

    /// Fail unless the actor has the permission.
    pub fn require(&self, scope: Scope) -> Result<()> {
        if self.scopes.contains(&scope) {
            Ok(())
        } else {
            Err(Error::Denied(
                format!("{} does not have the {scope:?} permission", self.id).to_lowercase(),
            ))
        }
    }

    /// True when the actor has the admin permission.
    pub fn is_admin(&self) -> bool {
        self.scopes.contains(&Scope::Admin)
    }
}
