//! Votes of people on pull requests. The merge bot owns the record of a pull
//! request, and with slow models it can work on it for a long time. So a vote
//! never changes the record. It waits next to it until the merge bot takes it
//! in.

use crate::engine::{Engine, ns};
use serde::{Deserialize, Serialize};
use serde_json::json;
use ygg_core::Result;
use ygg_core::policy::Review;
use ygg_core::ports::PrRecord;

/// A vote that waits, with its key in the store.
pub(crate) struct Vote {
    key: String,
    ballot: Ballot,
}

#[derive(Serialize, Deserialize)]
struct Ballot {
    review: Review,
    /// The commit that the vote is for.
    head: String,
}

impl Ballot {
    /// A vote does not count for commits that came after it. When the merge
    /// bot only took something out since, it still does.
    fn counts(&self, record: &PrRecord) -> bool {
        self.head == record.head || record.earlier_heads.contains(&self.head)
    }
}

fn prefix(pr: &str) -> String {
    format!("{pr}\n")
}

impl Engine {
    /// Keep a vote until the merge bot takes it in.
    pub(crate) async fn put_vote(&self, record: &PrRecord, review: Review) -> Result<()> {
        // The ids sort by time: the newest vote of an approver counts.
        let key = format!("{}{}", prefix(&record.id), uuid::Uuid::now_v7());
        let ballot = Ballot {
            review,
            head: record.head.clone(),
        };
        self.store.kv_put(ns::VOTES, &key, json!(ballot)).await
    }

    /// All votes that wait, oldest first.
    pub(crate) async fn votes(&self) -> Result<Vec<Vote>> {
        let mut out = Vec::new();
        for (key, value) in self.store.kv_list(ns::VOTES).await? {
            match serde_json::from_value(value) {
                Ok(ballot) => out.push(Vote { key, ballot }),
                Err(e) => tracing::error!(key, error = %e, "cannot read a vote"),
            }
        }
        Ok(out)
    }

    /// Take the waiting votes into the record of their pull request.
    pub(crate) async fn take_votes(&self, record: &mut PrRecord) -> Result<()> {
        let votes = self.votes().await?;
        if add_votes(record, &votes) {
            self.store.put_pr(record).await?;
        }
        self.forget(record, &votes).await
    }

    /// The votes that still wait follow to the pull request that replaced
    /// this one.
    pub(crate) async fn move_votes(&self, old: &PrRecord, new: &PrRecord) -> Result<()> {
        let votes = self.votes().await?;
        for vote in &votes {
            if let Some(id) = vote.key.strip_prefix(&prefix(&old.id))
                && vote.ballot.counts(old)
            {
                let ballot = Ballot {
                    review: vote.ballot.review.clone(),
                    head: new.head.clone(),
                };
                let key = format!("{}{id}", prefix(&new.id));
                self.store.kv_put(ns::VOTES, &key, json!(ballot)).await?;
            }
        }
        self.forget(old, &votes).await
    }

    /// The pull request ended. Votes that came too late have no effect.
    pub(crate) async fn forget_votes(&self, record: &PrRecord) -> Result<()> {
        self.forget(record, &self.votes().await?).await
    }

    async fn forget(&self, record: &PrRecord, votes: &[Vote]) -> Result<()> {
        for vote in votes {
            if vote.key.starts_with(&prefix(&record.id)) {
                self.store.kv_delete(ns::VOTES, &vote.key).await?;
            }
        }
        Ok(())
    }
}

/// Add the votes for this pull request to this copy of its record. True when
/// there was a new one.
pub(crate) fn add_votes(record: &mut PrRecord, votes: &[Vote]) -> bool {
    let mut added = false;
    for vote in votes {
        // After a crash a vote can be in the record already.
        if vote.key.starts_with(&prefix(&record.id))
            && vote.ballot.counts(record)
            && !record.reviews.contains(&vote.ballot.review)
        {
            record.reviews.push(vote.ballot.review.clone());
            added = true;
        }
    }
    added
}
