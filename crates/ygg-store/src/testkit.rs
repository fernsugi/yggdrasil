//! One test suite for every content store. Each store must pass it, so the
//! engine can use any of them the same way.

use chrono::{Duration as ChronoDuration, NaiveDate, Utc};
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;
use ygg_core::card::{
    CardContent, CardKind, CardRecord, CardStatus, CardVersion, Pointer, VersionState,
};
use ygg_core::event::{Event, EventKind, Link};
use ygg_core::ids::{CardId, ContentHash, NodeId};
use ygg_core::policy::Review;
use ygg_core::ports::{
    Applied, AuditEntry, AuditQuery, Hit, Hold, HoldReason, PrKind, PrRecord, PrState, SearchScope,
    SourceDoc, SourceOutcome, Store,
};
use ygg_core::repo::Op;
use ygg_core::tree::NodeMeta;

/// A short random tag, so that runs against a shared database do not collide.
pub fn tag() -> String {
    uuid::Uuid::new_v4().simple().to_string()[..10].to_string()
}

/// Card content with a unique id.
pub fn content(tag: &str, title: &str, what: &str) -> CardContent {
    CardContent {
        id: CardId::derive(
            NaiveDate::from_ymd_opt(2026, 12, 3).unwrap(),
            &format!("{tag}:{title}"),
        ),
        kind: CardKind::Decision,
        title: title.into(),
        lang: "en".into(),
        what: what.into(),
        why: "Outage.".into(),
        decided: NaiveDate::from_ymd_opt(2026, 12, 3),
        context: None,
        owner: "payments-team".into(),
        people: vec!["emp-1".into()],
        links: vec![Link::source(&format!("slack:{tag}"))],
        created: Utc::now(),
    }
}

/// A unit vector along one axis, as a simple embedding.
pub fn axis(dim: usize, i: usize) -> Vec<f32> {
    let mut v = vec![0.0; dim];
    v[i % dim] = 1.0;
    v
}

/// Check a store after somebody changed the texts of these merged cards by
/// hand, past the store. All of them are in `node`.
pub async fn gives_the_pointers_of_changed_cards(
    s: &dyn Store,
    node: &NodeId,
    cards: &[(CardContent, Pointer)],
) {
    let all = s.cards_in_node(node).await.unwrap();
    assert_eq!(all.len(), cards.len(), "one bad text does not hide others");
    for (right, pointer) in cards {
        let card = s.get_card(&pointer.id).await.unwrap().unwrap();
        assert_eq!(&card.pointer, pointer);
        assert_eq!(card.content.id, pointer.id);
        assert_ne!(card.content.hash(), pointer.hash, "{}", right.title);
        assert!(all.contains(&card));
        if let Some(version) = s.get_version(&pointer.hash).await.unwrap() {
            assert_ne!(version.content.hash(), version.hash, "{}", right.title);
        }

        // The right text once more repairs it.
        let again = CardVersion::staged(right.clone(), axis(32, 1), Utc::now());
        s.put_version(again).await.unwrap();
        let card = s.get_card(&pointer.id).await.unwrap().unwrap();
        assert_eq!(&card.content, right);
        // The old vector can be the one of the wrong text.
        let version = s.get_version(&pointer.hash).await.unwrap().unwrap();
        assert_eq!(version.embedding, axis(32, 1));
    }
}

fn node(id: &str) -> NodeMeta {
    NodeMeta {
        id: NodeId::parse(id).unwrap(),
        parent: None,
        title: id.into(),
        summary: "s".into(),
        owner: None,
        fixed: true,
    }
}

/// Run every check. `dim` is the embedding length the store was made for.
pub async fn run_all(store: Arc<dyn Store>, dim: usize) {
    versions_and_cards(&*store, dim).await;
    deletion_and_hiding(&*store, dim).await;
    several_cards(&*store, dim).await;
    removal(&*store, dim).await;
    replaced_cards_and_old_versions(&*store, dim).await;
    text_search(&*store, dim).await;
    sources(&*store).await;
    nodes(&*store).await;
    holds(&*store).await;
    pull_requests(&*store).await;
    audit(&*store).await;
    kv_counters_leases(&*store).await;
    // The last one: it takes the vectors of all versions away.
    vectors(&*store, dim).await;
}

async fn versions_and_cards(s: &dyn Store, dim: usize) {
    let t = tag();
    let n = NodeId::parse(&format!("n-{t}")).unwrap();
    let c1 = content(&t, "Timeout", &format!("Payment timeout is 10s {t}"));
    let v1 = CardVersion::staged(c1.clone(), axis(dim, 1), Utc::now());
    s.put_version(v1.clone()).await.unwrap();
    s.put_version(v1.clone()).await.unwrap(); // idempotent
    s.set_version_pr(&v1.hash, Some("pr-1")).await.unwrap();
    let got = s.get_version(&v1.hash).await.unwrap().unwrap();
    assert_eq!(
        (got.state, got.pr.as_deref()),
        (VersionState::Staged, Some("pr-1"))
    );
    assert_eq!(got.content, c1);

    // A wrong hash is refused.
    let mut bad = v1.clone();
    bad.hash = ContentHash::of(&"other").unwrap();
    assert!(s.put_version(bad).await.is_err());

    // Staged text is invisible to readers, visible to the duplicate check.
    let merged_only = SearchScope::default();
    let with_staged = SearchScope {
        staged: true,
        hidden: false,
    };
    let find = |hits: Vec<Hit>| hits.into_iter().find(|h| h.id == c1.id);
    assert!(
        find(
            s.search_vector(&axis(dim, 1), 50, merged_only)
                .await
                .unwrap()
        )
        .is_none()
    );
    let hit = find(
        s.search_vector(&axis(dim, 1), 50, with_staged)
            .await
            .unwrap(),
    )
    .unwrap();
    assert!(hit.staged && hit.status.is_none() && hit.score > 0.99);
    assert!(
        s.staged_before(Utc::now() + ChronoDuration::seconds(5))
            .await
            .unwrap()
            .iter()
            .any(|(h, pr)| h == &v1.hash && pr.as_deref() == Some("pr-1"))
    );
    assert!(
        !s.staged_before(Utc::now() - ChronoDuration::hours(1))
            .await
            .unwrap()
            .iter()
            .any(|(h, _)| h == &v1.hash)
    );

    // A pointer without content is reported, not applied.
    let ghost = Pointer::new(
        c1.id.clone(),
        ContentHash::of(&"ghost").unwrap(),
        CardStatus::Active,
    );
    assert_eq!(
        s.apply_pointer(&n, &ghost).await.unwrap(),
        Applied::MissingContent
    );
    assert!(s.get_card(&c1.id).await.unwrap().is_none());

    // Merge: the pointer activates the version.
    let p1 = Pointer::new(c1.id.clone(), v1.hash.clone(), CardStatus::Active);
    assert_eq!(s.apply_pointer(&n, &p1).await.unwrap(), Applied::Done);
    let card = s.get_card(&c1.id).await.unwrap().unwrap();
    assert_eq!(
        (
            card.content.clone(),
            card.pointer.clone(),
            card.node.clone(),
            card.hidden
        ),
        (c1.clone(), p1.clone(), n.clone(), false)
    );
    let hit = find(
        s.search_vector(&axis(dim, 1), 50, merged_only)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!((hit.staged, hit.status), (false, Some(CardStatus::Active)));
    s.discard_version(&v1.hash).await.unwrap(); // no effect on merged text
    assert!(s.get_version(&v1.hash).await.unwrap().is_some());

    // A hash of another card is refused.
    let other = content(&t, "Other", "Other card");
    let wrong = Pointer::new(other.id.clone(), v1.hash.clone(), CardStatus::Active);
    assert!(s.apply_pointer(&n, &wrong).await.is_err());

    // Update: a new version replaces the old one.
    let mut c2 = c1.clone();
    c2.what = format!("Payment timeout is 15s {t}");
    let v2 = CardVersion::staged(c2.clone(), axis(dim, 2), Utc::now());
    s.put_version(v2.clone()).await.unwrap();
    let mut p2 = Pointer::new(c1.id.clone(), v2.hash.clone(), CardStatus::Conflict);
    p2.conflicts_with = vec![other.id.clone()];
    assert_eq!(s.apply_pointer(&n, &p2).await.unwrap(), Applied::Done);
    assert_eq!(
        s.get_version(&v1.hash).await.unwrap().unwrap().state,
        VersionState::Retired
    );
    assert_eq!(
        s.get_version(&v2.hash).await.unwrap().unwrap().state,
        VersionState::Active
    );
    let card = s.get_card(&c1.id).await.unwrap().unwrap();
    assert_eq!(
        (card.content.what.clone(), card.pointer.status),
        (c2.what.clone(), CardStatus::Conflict)
    );
    assert_eq!(card.pointer.conflicts_with, [other.id.clone()]);
    let hits = s
        .search_vector(&axis(dim, 1), 50, with_staged)
        .await
        .unwrap();
    assert!(
        !hits.iter().any(|h| h.hash == v1.hash),
        "a retired version must not be found"
    );

    // A status-only change keeps the version.
    let mut p3 = p2.clone();
    p3.status = CardStatus::Active;
    p3.conflicts_with.clear();
    assert_eq!(s.apply_pointer(&n, &p3).await.unwrap(), Applied::Done);
    assert_eq!(s.get_card(&c1.id).await.unwrap().unwrap().pointer, p3);

    // Discarding a staged version removes it.
    let c3 = content(&t, "Draft", "Draft text");
    let v3 = CardVersion::staged(c3.clone(), axis(dim, 3), Utc::now());
    s.put_version(v3.clone()).await.unwrap();
    s.discard_version(&v3.hash).await.unwrap();
    assert!(s.get_version(&v3.hash).await.unwrap().is_none());

    assert_eq!(
        s.cards_in_node(&n)
            .await
            .unwrap()
            .iter()
            .map(|c| c.content.id.clone())
            .collect::<Vec<_>>(),
        [c1.id.clone()]
    );
    assert!(s.card_count().await.unwrap() >= 1);
}

async fn deletion_and_hiding(s: &dyn Store, dim: usize) {
    let t = tag();
    let n = NodeId::parse(&format!("n-{t}")).unwrap();
    let c = content(&t, "Secret plan", &format!("Plan {t}"));
    let v = CardVersion::staged(c.clone(), axis(dim, 4), Utc::now());
    s.put_version(v.clone()).await.unwrap();
    let p = Pointer::new(c.id.clone(), v.hash.clone(), CardStatus::Active);
    s.apply_pointer(&n, &p).await.unwrap();
    let before = s.card_count().await.unwrap();

    // Emergency quarantine hides at once.
    s.set_hidden(&c.id, true).await.unwrap();
    let found = |hits: Vec<Hit>| hits.iter().any(|h| h.id == c.id);
    assert!(!found(
        s.search_vector(&axis(dim, 4), 50, SearchScope::default())
            .await
            .unwrap()
    ));
    assert!(found(
        s.search_vector(
            &axis(dim, 4),
            50,
            SearchScope {
                staged: false,
                hidden: true
            }
        )
        .await
        .unwrap()
    ));
    assert!(s.get_card(&c.id).await.unwrap().unwrap().hidden);
    s.set_hidden(&c.id, false).await.unwrap();
    assert!(found(
        s.search_vector(&axis(dim, 4), 50, SearchScope::default())
            .await
            .unwrap()
    ));
    assert!(
        s.set_hidden(&CardId::parse("dc-none").unwrap(), true)
            .await
            .is_err()
    );

    // A deleted pointer removes all text of the card.
    let mut gone = p.clone();
    gone.deleted = true;
    assert_eq!(s.apply_pointer(&n, &gone).await.unwrap(), Applied::Done);
    assert!(s.get_card(&c.id).await.unwrap().is_none());
    assert!(s.get_version(&v.hash).await.unwrap().is_none());
    assert!(!found(
        s.search_vector(
            &axis(dim, 4),
            50,
            SearchScope {
                staged: true,
                hidden: true
            }
        )
        .await
        .unwrap()
    ));
    assert!(!found(
        s.search_text(
            &format!("Plan {t}"),
            50,
            &[],
            SearchScope {
                staged: true,
                hidden: true
            }
        )
        .await
        .unwrap()
    ));
    assert_eq!(s.card_count().await.unwrap(), before - 1);
    assert!(s.cards_in_node(&n).await.unwrap().is_empty());

    // It comes back with another text. The first text waits for its review, so
    // it is no old text of the card.
    let mut other = c.clone();
    other.what = format!("Another plan {t}");
    let other = CardVersion::staged(other, axis(dim, 5), Utc::now());
    s.put_version(v.clone()).await.unwrap();
    s.put_version(other.clone()).await.unwrap();
    let back = Pointer::new(c.id.clone(), other.hash.clone(), CardStatus::Active);
    assert_eq!(s.apply_pointer(&n, &back).await.unwrap(), Applied::Done);
    for (hash, state) in [
        (&v.hash, VersionState::Staged),
        (&other.hash, VersionState::Active),
    ] {
        let version = s.get_version(hash).await.unwrap().unwrap();
        assert_eq!(version.state, state);
    }
}

/// A version can wait for its vector, and all can lose theirs. Afterwards the
/// other versions of the store have none.
pub async fn vectors(s: &dyn Store, dim: usize) {
    let t = tag();
    let n = NodeId::parse(&format!("n-{t}")).unwrap();
    let mut all = Vec::new();
    for (i, name) in ["merged", "staged", "gone"].into_iter().enumerate() {
        let content = content(&t, name, &format!("{name} {t}"));
        let version = CardVersion::staged(content, axis(dim, 20 + i), Utc::now());
        s.put_version(version.clone()).await.unwrap();
        all.push(version);
    }
    let [merged, staged, gone] = &all[..] else {
        unreachable!()
    };
    let pointer =
        |v: &CardVersion| Pointer::new(v.content.id.clone(), v.hash.clone(), CardStatus::Active);
    s.apply_pointer(&n, &pointer(merged)).await.unwrap();

    s.forget_vectors().await.unwrap();
    assert!(s.has_versions().await.unwrap());
    let vector_of = async |v: &CardVersion| {
        let v = s.get_version(&v.hash).await.unwrap().unwrap();
        assert_eq!(v.content.hash(), v.hash);
        v.embedding
    };
    for v in &all {
        assert!(vector_of(v).await.is_empty());
    }
    let count = s.count_without_vector().await.unwrap();
    let without = s.without_vector(usize::MAX).await.unwrap();
    assert_eq!(without.len() as u64, count);
    assert!(without.windows(2).all(|w| w[0].0 < w[1].0));
    for v in &all {
        assert!(without.contains(&(v.hash.clone(), v.content.clone())));
    }
    assert_eq!(s.without_vector(2).await.unwrap(), without[..2]);
    assert!(s.without_vector(0).await.unwrap().is_empty());

    // Only the words find it. It is there for all other reads.
    let scope = SearchScope {
        staged: true,
        hidden: true,
    };
    let near = async |i| s.search_vector(&axis(dim, i), 50, scope).await.unwrap();
    let in_node = async |i| {
        let nodes = [n.clone()];
        s.search_nodes(&axis(dim, i), &nodes).await.unwrap()
    };
    let has = |hits: &[Hit], v: &CardVersion| hits.iter().any(|h| h.hash == v.hash);
    assert!(near(20).await.is_empty() && in_node(20).await.is_empty());
    let words = s.search_text(&format!("merged {t}"), 50, &[], scope).await;
    assert!(has(&words.unwrap(), merged));
    let card = s.get_card(&merged.content.id).await.unwrap().unwrap();
    assert_eq!(card.content, merged.content);
    assert_eq!(s.cards_in_node(&n).await.unwrap(), [card]);

    // Each gets one vector, and the first one stays.
    for i in [21, 22] {
        s.set_vector(&merged.hash, axis(dim, i)).await.unwrap();
        assert_eq!(vector_of(merged).await, axis(dim, 21));
    }
    assert_eq!(s.count_without_vector().await.unwrap(), count - 1);
    assert!(has(&near(21).await, merged) && has(&in_node(21).await, merged));
    // Those that still wait take no place.
    assert_eq!(near(21).await.len(), 1);
    // So does the same version when somebody puts it again.
    let mut again = staged.clone();
    again.embedding = axis(dim, 22);
    s.put_version(again.clone()).await.unwrap();
    assert_eq!(vector_of(staged).await, axis(dim, 22));
    again.embedding = Vec::new();
    s.put_version(again).await.unwrap();
    assert_eq!(vector_of(staged).await, axis(dim, 22));
    // Nothing comes back for one that is gone.
    s.discard_version(&gone.hash).await.unwrap();
    s.set_vector(&gone.hash, axis(dim, 1)).await.unwrap();
    assert!(s.get_version(&gone.hash).await.unwrap().is_none());
    assert_eq!(s.count_without_vector().await.unwrap(), count - 3);

    // A new version can come without one. A zero vector is one.
    let zeros = s.count_zero_vectors().await.unwrap();
    let mut new = Vec::new();
    for name in ["New", "Newer"] {
        let content = content(&t, name, &format!("{name} {t}"));
        let version = CardVersion::staged(content, Vec::new(), Utc::now());
        s.put_version(version.clone()).await.unwrap();
        assert!(vector_of(&version).await.is_empty());
        assert!(!has(&near(20).await, &version));
        s.set_vector(&version.hash, vec![0.0; dim]).await.unwrap();
        assert_eq!(vector_of(&version).await, vec![0.0; dim]);
        s.apply_pointer(&n, &pointer(&version)).await.unwrap();
        new.push(version);
    }
    assert_eq!(s.count_without_vector().await.unwrap(), count - 3);
    assert_eq!(s.count_zero_vectors().await.unwrap(), zeros + 2);
    // It has no direction. A card that points the other way comes after it.
    let mut away = axis(dim, 21);
    away[21 % dim] = -1.0;
    let merged_only = SearchScope::default();
    let hits = s.search_vector(&away, 2, merged_only).await.unwrap();
    let scores: Vec<f32> = hits.iter().map(|h| h.score).collect();
    assert_eq!(scores, [0.0, 0.0], "{hits:?}");
    // The other vectors stay when the zeros go.
    s.forget_zero_vectors().await.unwrap();
    assert_eq!(s.count_zero_vectors().await.unwrap(), 0);
    assert_eq!(vector_of(merged).await, axis(dim, 21));
    for (version, i) in new.iter().zip([23, 24]) {
        assert!(vector_of(version).await.is_empty());
        s.set_vector(&version.hash, axis(dim, i)).await.unwrap();
        assert!(has(&near(i).await, version));
    }
    // An empty query finds nothing.
    assert!(s.search_vector(&[], 5, scope).await.unwrap().is_empty());
    assert!(s.search_nodes(&[], &[n]).await.unwrap().is_empty());
    let ids = [merged.content.id.clone()];
    assert!(s.search_cards(&[], &ids).await.unwrap().is_empty());
}

/// Read and compare several cards with one call.
async fn several_cards(s: &dyn Store, dim: usize) {
    let t = tag();
    let node = |name: &str| NodeId::parse(&format!("{name}-{t}")).unwrap();
    let (left, right, empty) = (node("left"), node("right"), node("empty"));
    let mut cards = Vec::new();
    for (i, name) in ["near", "far", "old", "hidden", "deleted", "waits"]
        .into_iter()
        .enumerate()
    {
        let content = content(&t, name, &format!("{name} {t}"));
        // The first card points where the query points, the next ones a little
        // more to the side.
        let mut vector = axis(dim, 6);
        vector[7] = i as f32;
        let version = CardVersion::staged(content.clone(), vector, Utc::now());
        s.put_version(version.clone()).await.unwrap();
        cards.push(Pointer::new(content.id, version.hash, CardStatus::Active));
    }
    let [near, far, old, hidden, deleted, _] = &mut cards[..] else {
        unreachable!()
    };
    old.status = CardStatus::Superseded;
    old.superseded_by = Some(near.id.clone());
    for (node, pointer) in [
        (&left, &*near),
        (&right, far),
        (&left, old),
        (&left, hidden),
        (&left, deleted),
    ] {
        assert_eq!(s.apply_pointer(node, pointer).await.unwrap(), Applied::Done);
    }
    s.set_hidden(&hidden.id, true).await.unwrap();
    deleted.deleted = true;
    s.apply_pointer(&left, deleted).await.unwrap();

    let unknown = CardId::parse(&format!("dc-{t}")).unwrap();
    let [near, far, old, hidden, deleted, waits] = &cards[..] else {
        unreachable!()
    };
    let asked = [near, far, near, hidden, deleted, waits].map(|p| p.id.clone());
    let asked: Vec<CardId> = asked.into_iter().chain([unknown]).collect();
    let mut found = s.get_cards(&asked).await.unwrap();
    found.sort_by(|a, b| a.pointer.id.cmp(&b.pointer.id));
    let mut right_ones = Vec::new();
    for id in [&near.id, &far.id, &hidden.id] {
        right_ones.push(s.get_card(id).await.unwrap().unwrap());
    }
    right_ones.sort_by(|a, b| a.pointer.id.cmp(&b.pointer.id));
    assert_eq!(found, right_ones);
    assert!(s.get_cards(&[]).await.unwrap().is_empty());

    let query = axis(dim, 6);
    let near_in = async |nodes: &[NodeId]| s.search_nodes(&query, nodes).await.unwrap();
    let ids = |hits: &[Hit]| hits.iter().map(|h| h.id.clone()).collect::<Vec<_>>();
    let hits = near_in(&[left.clone(), empty.clone()]).await;
    assert_eq!(ids(&hits), [near.id.clone(), old.id.clone()]);
    assert!((hits[0].score - 1.0).abs() < 1e-3 && hits[1].score < 0.9);
    assert_eq!(
        (&hits[0].hash, hits[0].staged, hits[0].status),
        (&near.hash, false, Some(CardStatus::Active))
    );
    assert_eq!(hits[1].status, Some(CardStatus::Superseded));
    let hits = near_in(&[right, left.clone()]).await;
    assert_eq!(ids(&hits), [near, far, old].map(|p| p.id.clone()));
    assert!(near_in(&[empty]).await.is_empty() && near_in(&[]).await.is_empty());
    // The same for cards by their ids. One that is asked for twice comes once.
    assert_eq!(s.search_cards(&query, &asked).await.unwrap(), hits[..2]);
    assert_eq!(
        s.search_cards(&query, &[old.id.clone()]).await.unwrap(),
        hits[2..]
    );
    assert!(s.search_cards(&query, &[]).await.unwrap().is_empty());
    // Without a direction every card is equally far away.
    let nothing = vec![0.0; dim];
    let hits = s.search_nodes(&nothing, &[left]).await.unwrap();
    assert_eq!(hits.len(), 2);
    assert!(hits.iter().all(|h| h.score == 0.0));
}

/// A person takes a pointer out of the main branch, and later puts it back.
async fn removal(s: &dyn Store, dim: usize) {
    let t = tag();
    let n = NodeId::parse(&format!("n-{t}")).unwrap();
    let old = content(&t, "Taken out", &format!("Taken out {t}"));
    let mut new = old.clone();
    new.why = "A new source.".into();
    let mut open = old.clone();
    open.why = "Another source, in an open pull request.".into();
    for (c, pr) in [(&old, None), (&new, None), (&open, Some("pr-1"))] {
        let mut v = CardVersion::staged(c.clone(), axis(dim, 5), Utc::now());
        v.pr = pr.map(str::to_string);
        s.put_version(v).await.unwrap();
    }
    let pointer = |c: &CardContent| Pointer::new(c.id.clone(), c.hash(), CardStatus::Active);
    s.apply_pointer(&n, &pointer(&old)).await.unwrap();
    s.apply_pointer(&n, &pointer(&new)).await.unwrap();
    let count = s.card_count().await.unwrap();

    let long_ago = Utc::now() - chrono::Duration::days(30);
    s.remove_card(&old.id, long_ago).await.unwrap();
    assert!(s.get_card(&old.id).await.unwrap().is_none());
    assert!(s.cards_in_node(&n).await.unwrap().is_empty());
    assert_eq!(s.card_count().await.unwrap(), count - 1);
    let readers = s
        .search_vector(&axis(dim, 5), 50, SearchScope::default())
        .await
        .unwrap();
    assert!(!readers.iter().any(|h| h.id == old.id));
    // The cleanup finds the text that nothing needs any more. What an open
    // pull request brings stays as it is.
    let staged = s
        .staged_before(long_ago + chrono::Duration::days(1))
        .await
        .unwrap();
    for c in [&old, &new] {
        assert!(staged.contains(&(c.hash(), None)));
    }
    assert!(!staged.iter().any(|(h, _)| h == &open.hash()));
    let waits = s.get_version(&open.hash()).await.unwrap().unwrap();
    assert_eq!(waits.pr.as_deref(), Some("pr-1"));

    // It comes back.
    let back = pointer(&new);
    assert_eq!(s.apply_pointer(&n, &back).await.unwrap(), Applied::Done);
    let card = s.get_card(&new.id).await.unwrap().unwrap();
    assert_eq!((card.content, card.hidden), (new.clone(), false));
    // Nothing happens to a card that nobody knows.
    let nobody = CardId::parse("dc-none").unwrap();
    s.remove_card(&nobody, Utc::now()).await.unwrap();
    assert_eq!(s.card_count().await.unwrap(), count);
}

async fn replaced_cards_and_old_versions(s: &dyn Store, dim: usize) {
    let t = tag();
    let n = NodeId::parse(&format!("n-{t}")).unwrap();
    let new = content(&t, "New", "The newest text").id;
    let mut old = Vec::new();
    for title in ["First", "Second", "Third"] {
        let c = content(&t, title, &format!("{title} text {t}"));
        let v = CardVersion::staged(c.clone(), axis(dim, 5), Utc::now());
        let mut p = Pointer::new(c.id.clone(), v.hash.clone(), CardStatus::Superseded);
        p.superseded_by = Some(new.clone());
        s.put_version(v).await.unwrap();
        s.apply_pointer(&n, &p).await.unwrap();
        old.push((c, p));
    }
    old.sort_by(|(_, a), (_, b)| a.id.cmp(&b.id));
    let (first, _) = &old[0];
    let replaced = s.replaced_by(&new).await.unwrap();
    let ids = |cards: &[CardRecord]| -> Vec<CardId> {
        cards.iter().map(|c| c.content.id.clone()).collect()
    };
    let all: Vec<CardId> = old.iter().map(|(c, _)| c.id.clone()).collect();
    assert_eq!(ids(&replaced), all);
    assert_eq!((&replaced[0].content, &replaced[0].node), (first, &n));
    assert!(s.replaced_by(&first.id).await.unwrap().is_empty());

    // Only cards that still exist and still name it.
    let (mut deleted, mut free) = (old[1].1.clone(), old[2].1.clone());
    deleted.deleted = true;
    s.apply_pointer(&n, &deleted).await.unwrap();
    free.superseded_by = None;
    s.apply_pointer(&n, &free).await.unwrap();
    let left = s.replaced_by(&new).await.unwrap();
    assert_eq!(ids(&left), [first.id.clone()]);

    // Old texts of a card go, also when there are several. The merged text and
    // a text that waits stay, and so do the texts of other cards.
    let (card, pointer) = &old[2];
    let mut versions = vec![pointer.hash.clone()];
    for text in ["changed", "changed again", "waits"] {
        let mut c = card.clone();
        c.what = format!("{text} {t}");
        let v = CardVersion::staged(c, axis(dim, 6), Utc::now());
        versions.push(v.hash.clone());
        s.put_version(v).await.unwrap();
        if text != "waits" {
            let hash = versions.last().unwrap().clone();
            let next = Pointer::new(card.id.clone(), hash, CardStatus::Active);
            s.apply_pointer(&n, &next).await.unwrap();
        }
    }
    s.drop_old_versions(&card.id).await.unwrap();
    s.drop_old_versions(&first.id).await.unwrap();
    let mut there = Vec::new();
    for hash in &versions {
        there.push(s.get_version(hash).await.unwrap().is_some());
    }
    assert_eq!(there, [false, false, true, true]);
    let now = s.get_card(&card.id).await.unwrap().unwrap();
    assert_eq!(now.pointer.hash, versions[2]);
    assert!(s.get_card(&first.id).await.unwrap().is_some());

    // One of them is deleted. A card that left the main branch is not, and the
    // store never had the new one.
    s.remove_card(&first.id, Utc::now()).await.unwrap();
    let mut asked = all.clone();
    asked.extend([new.clone(), deleted.id.clone()]);
    let gone = s.deleted_cards(&asked).await.unwrap();
    assert_eq!(gone, std::slice::from_ref(&deleted.id));
    assert!(s.deleted_cards(&[]).await.unwrap().is_empty());
}

async fn text_search(s: &dyn Store, dim: usize) {
    let t = tag();
    let n = NodeId::parse(&format!("n-{t}")).unwrap();
    let texts = [
        (
            "Timeout",
            format!("The payment gateway timeout is ten seconds zq{t} aq{t}"),
        ),
        ("Vendor", format!("We chose a new logistics vendor zq{t}")),
        ("決済", format!("決済APIのタイムアウトを変更 zq{t}")),
    ];
    let mut ids = Vec::new();
    for (i, (title, what)) in texts.iter().enumerate() {
        let c = content(&t, title, what);
        let v = CardVersion::staged(c.clone(), axis(dim, 10 + i), Utc::now());
        s.put_version(v.clone()).await.unwrap();
        s.apply_pointer(&n, &Pointer::new(c.id.clone(), v.hash, CardStatus::Active))
            .await
            .unwrap();
        ids.push(c.id);
    }
    let scope = SearchScope::default();
    let first = |hits: Vec<Hit>| hits.into_iter().find(|h| ids.contains(&h.id)).map(|h| h.id);
    assert_eq!(
        first(
            s.search_text(&format!("payment gateway timeout zq{t}"), 20, &[], scope)
                .await
                .unwrap()
        ),
        Some(ids[0].clone())
    );
    assert_eq!(
        first(
            s.search_text(&format!("logistics vendor zq{t}"), 20, &[], scope)
                .await
                .unwrap()
        ),
        Some(ids[1].clone())
    );
    assert_eq!(
        first(
            s.search_text("決済APIのタイムアウト", 20, &[], scope)
                .await
                .unwrap()
        ),
        Some(ids[2].clone())
    );
    assert!(
        s.search_text("qqqqzzzzxxxx-no-such-word", 20, &[], scope)
            .await
            .unwrap()
            .is_empty()
    );
    // The score is the share of the question that a text has. A word that no
    // text has is a part of the question too.
    let score = async |question: String| {
        let hits = s.search_text(&question, 20, &[], scope).await.unwrap();
        let hit = hits.iter().find(|h| h.id == ids[0]);
        hit.expect("it has some of the words").score
    };
    let question = format!("payment gateway timeout zq{t}");
    let all = score(question.clone()).await;
    assert!((0.5..2.0).contains(&all), "{all}");
    let one = score(format!("zq{t}")).await;
    assert!((0.5..2.0).contains(&one), "{one}");
    let unknown = ["a", "b", "c", "d"].map(|w| format!(" xq{t}{w}"));
    let some = score(question + &unknown.concat()).await;
    assert!(some < all / 2.0, "{some} of {all}");
    assert!(
        s.search_text(&format!("zq{t}"), 2, &[], scope)
            .await
            .unwrap()
            .len()
            <= 2
    );

    // Cards that the caller names come too, with the score that they have in a
    // longer answer. They need a word of the question, and only the merged text
    // of a visible card counts.
    let question = format!("aq{t} zq{t}");
    let all = s.search_text(&question, 20, &[], scope).await.unwrap();
    let of = |id: &CardId| all.iter().find(|h| h.id == *id).unwrap().clone();
    let other = content(&t, "Other", "Nothing about it");
    for (c, state) in [(&other, "merged"), (&content(&t, "Vendor", &question), "")] {
        let v = CardVersion::staged(c.clone(), axis(dim, 13), Utc::now());
        s.put_version(v.clone()).await.unwrap();
        if state == "merged" {
            let pointer = Pointer::new(c.id.clone(), v.hash, CardStatus::Active);
            s.apply_pointer(&n, &pointer).await.unwrap();
        }
    }
    s.set_hidden(&ids[2], true).await.unwrap();
    let unknown = CardId::parse(&format!("dc-{t}")).unwrap();
    let mut also = ids.clone();
    also.extend([ids[1].clone(), other.id, unknown]);
    for scope in [
        scope,
        SearchScope {
            staged: true,
            hidden: false,
        },
    ] {
        let named = async |k, also: &[CardId]| {
            let hits = s.search_text(&question, k, also, scope).await.unwrap();
            let hits = hits.into_iter().filter(|h| !h.staged);
            hits.map(|h| (h.id, h.hash)).collect::<Vec<_>>()
        };
        let both = [&ids[0], &ids[1]].map(|id| (id.clone(), of(id).hash));
        assert_eq!(named(2, &also).await, both, "{scope:?}");
        assert_eq!(named(0, &also).await, both, "{scope:?}");
        assert_eq!(named(0, &also[1..]).await, both[1..], "{scope:?}");
        assert!(named(0, &[]).await.is_empty());
    }
    let hits = s.search_text(&question, 1, &also, scope).await.unwrap();
    assert_eq!(hits.len(), 2);
    for hit in hits {
        assert!((hit.score - of(&hit.id).score).abs() < 0.2, "{hit:?}");
    }
}

/// Check the scores of the word search. The store must be empty.
///
/// All texts are equally long. So a score is only the share of the question's
/// words that the text has, and a rare word counts more.
pub async fn word_scores(s: &dyn Store, dim: usize) {
    let n = NodeId::parse("scores").unwrap();
    let put = async |title: &str, word: &str, merged: bool| {
        let v = CardVersion::staged(content("scores", title, word), axis(dim, 1), Utc::now());
        s.put_version(v.clone()).await.unwrap();
        let pointer = Pointer::new(v.content.id, v.hash, CardStatus::Active);
        if merged {
            s.apply_pointer(&n, &pointer).await.unwrap();
        }
        pointer.id
    };
    let mut cards = Vec::new();
    for i in 0..60 {
        let word = match i {
            0..16 => "alpha",
            16..20 => "bravo",
            _ => "other",
        };
        cards.push(put(&format!("Card{i:02}"), word, true).await);
    }
    // How much a word counts that `with` of `texts` texts have.
    let weight = |texts: f32, with: f32| (1.0 + (texts - with + 0.5) / (with + 0.5)).ln();
    let check = async |question: &str, card: usize, scope: SearchScope, right: f32| {
        let hits = s.search_text(question, 60, &[], scope).await.unwrap();
        let score = hits.iter().find(|h| h.id == cards[card]).unwrap().score;
        let place = format!("{question}, card {card}, {scope:?}: {score}, not {right}");
        assert!((score - right).abs() < 0.01, "{place}");
    };
    let scope = SearchScope::default();
    let (alpha, bravo, none) = (weight(60.0, 16.0), weight(60.0, 4.0), weight(60.0, 0.0));
    check("alpha", 0, scope, 1.0).await;
    check("alpha bravo", 0, scope, alpha / (alpha + bravo)).await;
    check("alpha bravo", 16, scope, bravo / (alpha + bravo)).await;
    check("alpha cable", 0, scope, alpha / (alpha + none)).await;

    // No score tells that a word is in a hidden text, in one that waits for its
    // pull request, or in an old one. Nor how many hidden texts there are.
    for i in 62..121 {
        let hidden = put(&format!("Card{i}"), "other", true).await;
        s.set_hidden(&hidden, true).await.unwrap();
    }
    let hidden = put("Card60", "cable", true).await;
    s.set_hidden(&hidden, true).await.unwrap();
    put("Card61", "cable", false).await;
    put("Card59", "cable", true).await;
    put("Card59", "other", true).await;
    check("alpha cable", 0, scope, alpha / (alpha + none)).await;
    let scope = SearchScope {
        staged: true,
        hidden: true,
    };
    let (alpha, cable) = (weight(121.0, 16.0), weight(121.0, 2.0));
    check("alpha cable", 0, scope, alpha / (alpha + cable)).await;
}

async fn sources(s: &dyn Store) {
    let t = tag();
    let event = Event {
        source: "slack".into(),
        kind: EventKind::Chat,
        id: t.clone(),
        time: Utc::now(),
        people: vec![],
        lang: None,
        team: None,
        title: None,
        content: format!("text {t}"),
        links: vec![],
        hints: None,
        submitted_by: None,
    };
    let doc = SourceDoc {
        key: event.key(),
        content_hash: event.content_hash(),
        event: Some(event.clone()),
        outcome: SourceOutcome::Carded {
            cards: vec![],
            pr: Some("pr-9".into()),
        },
        at: Utc::now(),
    };
    s.put_source(doc.clone()).await.unwrap();
    assert_eq!(
        s.get_source(&doc.key).await.unwrap().unwrap().event,
        Some(event.clone())
    );
    assert_eq!(
        s.find_source_by_hash(&doc.content_hash)
            .await
            .unwrap()
            .unwrap()
            .key,
        doc.key
    );
    // Replace: the text is removed, so the hash lookup no longer finds it.
    s.put_source(SourceDoc {
        event: None,
        outcome: SourceOutcome::Rejected,
        ..doc.clone()
    })
    .await
    .unwrap();
    assert_eq!(
        s.get_source(&doc.key).await.unwrap().unwrap().outcome,
        SourceOutcome::Rejected
    );
    assert!(
        s.find_source_by_hash(&doc.content_hash)
            .await
            .unwrap()
            .is_none()
    );
    assert!(s.get_source("none:none").await.unwrap().is_none());
    s.delete_source(&doc.key).await.unwrap();
    assert!(s.get_source(&doc.key).await.unwrap().is_none());

    // Two processes write the same document. The second one has read an old one.
    let other = SourceDoc {
        outcome: SourceOutcome::Rejected,
        ..doc.clone()
    };
    let replace = async |new: &SourceDoc, known| s.replace_source(new.clone(), known).await;
    assert!(!replace(&doc, Some(&other)).await.unwrap(), "nothing there");
    assert!(replace(&doc, None).await.unwrap());
    assert!(!replace(&other, None).await.unwrap());
    assert!(!replace(&other, Some(&other)).await.unwrap());
    let there = async || s.get_source(&doc.key).await.unwrap();
    assert_eq!(there().await.as_ref(), Some(&doc));
    assert!(replace(&other, Some(&doc)).await.unwrap());
    assert_eq!(there().await.as_ref(), Some(&other));
    // At the same time: one of them wins.
    for known in [Some(&other), None] {
        if known.is_none() {
            s.delete_source(&doc.key).await.unwrap();
        }
        let once = || replace(&doc, known);
        let (a, b, c, d) = tokio::join!(once(), once(), once(), once());
        let won = [a, b, c, d].into_iter().filter(|w| *w.as_ref().unwrap());
        assert_eq!(won.count(), 1);
        s.put_source(other.clone()).await.unwrap();
    }
}

async fn nodes(s: &dyn Store) {
    let t = tag();
    let mut n = node(&format!("n-{t}"));
    s.put_node(&n).await.unwrap();
    n.title = "Renamed".into();
    n.owner = Some("agent-1".into());
    s.put_node(&n).await.unwrap();
    assert_eq!(
        s.nodes().await.unwrap().into_iter().find(|x| x.id == n.id),
        Some(n.clone())
    );
    s.remove_node(&n.id).await.unwrap();
    assert!(!s.nodes().await.unwrap().iter().any(|x| x.id == n.id));
}

async fn holds(s: &dyn Store) {
    let t = tag();
    // One time for both, so that a slow store does not change their order.
    let now = Utc::now();
    let mk = |i: i64| Hold {
        id: format!("h-{t}-{i}"),
        reason: HoldReason::Confidential,
        detail: "insider 0.8".into(),
        owner: "payments-team".into(),
        team: "payments".into(),
        event: None,
        sources: vec!["harness:confirm-held".into()],
        cards: vec![content(&t, "held", "held text")],
        level: Some("L1".into()),
        order_read: false,
        joins: false,
        created: now + ChronoDuration::milliseconds(i),
        expires: now + ChronoDuration::hours(72),
    };
    let first = mk(1);
    s.put_hold(mk(2)).await.unwrap();
    s.put_hold(first.clone()).await.unwrap();
    let mine: Vec<String> = s
        .list_holds()
        .await
        .unwrap()
        .into_iter()
        .filter(|h| h.id.contains(&t))
        .map(|h| h.id)
        .collect();
    assert_eq!(mine, [format!("h-{t}-1"), format!("h-{t}-2")]);
    let ids = async |owners: Option<&[String]>| {
        let mut ids = s.hold_ids(owners).await.unwrap();
        ids.retain(|id| id.contains(&t));
        ids
    };
    assert_eq!(ids(None).await, mine, "the oldest one is the first one");
    assert_eq!(s.get_hold(&first.id).await.unwrap(), Some(first.clone()));

    // Each one is found by its owner, its events, its cards, and by what gave
    // something to these cards.
    let event = Event {
        source: "chat".into(),
        kind: EventKind::Chat,
        id: format!("e-{t}\0"),
        time: now,
        people: vec![],
        lang: None,
        team: Some("payments".into()),
        title: None,
        content: "held".into(),
        links: vec![],
        hints: None,
        submitted_by: None,
    };
    let mut card = content(&format!("{t}-other"), "other", "other text");
    card.links = vec![
        Link::source(&format!("chat:s-{t}")),
        Link::new("confirmed-by", format!("emp-{t}")),
        Link::new("issue", format!("PAY-{t}")),
    ];
    let other = Hold {
        id: format!("h-{t}-3"),
        owner: format!("lead-{t}"),
        event: Some(event.clone()),
        sources: vec![format!("chat:q-{t}")],
        cards: vec![card.clone()],
        order_read: true,
        joins: true,
        ..mk(3)
    };
    s.put_hold(other.clone()).await.unwrap();
    // The ids of some owners only, and also these in the order of their age.
    let [id1, id2, id3] = [1, 2, 3].map(|i| format!("h-{t}-{i}"));
    let (team, lead) = ("payments-team".to_string(), other.owner.clone());
    assert_eq!(ids(None).await, [&id1, &id2, &id3].map(String::clone));
    assert_eq!(ids(Some(std::slice::from_ref(&lead))).await, [id3.clone()]);
    assert_eq!(ids(Some(&[lead.clone(), team])).await, [id1, id2, id3]);
    assert!(ids(Some(&[])).await.is_empty());
    assert!(ids(Some(&[format!("nobody-{t}")])).await.is_empty());
    let about = async |name: &str| s.holds_about(&[name.into(), "-".into()]).await.unwrap();
    let names = [
        other.owner.as_str(),
        &event.key(),
        &other.sources[0],
        card.id.as_str(),
        &format!("chat:s-{t}"),
        &format!("emp-{t}"),
    ];
    for name in names {
        assert_eq!(about(name).await, std::slice::from_ref(&other), "{name}");
    }
    assert!(about(&format!("PAY-{t}")).await.is_empty());
    assert!(s.holds_about(&[]).await.unwrap().is_empty());
    // The oldest first, each one once.
    let both = [
        other.owner.clone(),
        other.sources[0].clone(),
        first.cards[0].id.to_string(),
    ];
    let both = s.holds_about(&both).await.unwrap();
    let both: Vec<&str> = both.iter().map(|h| h.id.as_str()).collect();
    assert_eq!(both, [&format!("h-{t}-1"), &format!("h-{t}-2"), &other.id]);
    // The names go with the item.
    let changed = Hold {
        owner: format!("board-{t}"),
        cards: vec![],
        ..other.clone()
    };
    s.put_hold(changed.clone()).await.unwrap();
    assert!(about(card.id.as_str()).await.is_empty());
    assert_eq!(about(&changed.owner).await, std::slice::from_ref(&changed));
    s.remove_hold(&other.id).await.unwrap();
    assert!(about(&changed.owner).await.is_empty());

    s.remove_hold(&format!("h-{t}-1")).await.unwrap();
    assert!(s.get_hold(&format!("h-{t}-1")).await.unwrap().is_none());
    s.remove_hold(&format!("h-{t}-2")).await.unwrap();
}

/// The record of an open pull request.
pub fn record(id: &str) -> PrRecord {
    PrRecord {
        id: id.into(),
        branch: format!("ygg/batch-{id}"),
        kind: PrKind::Ingest,
        team: Some("payments".into()),
        author: None,
        title: "batch".into(),
        state: PrState::Open,
        level: "L0".into(),
        reasons: vec![],
        raised: None,
        ops: vec![],
        staged: vec![],
        sources: vec!["slack:1".into()],
        reviews: vec![Review {
            approver: "ai:main".parse().unwrap(),
            by: "model".into(),
            approve: true,
            reason: "ok".into(),
            prompt_version: Some("p1".into()),
            at: Utc::now(),
            level: Some("L1".into()),
        }],
        created: Utc::now(),
        waiting_since: Utc::now(),
        merged_commit: None,
        applied: false,
        replaced_by: None,
        rebuilds: 0,
        misses: 0,
        head: "abc".into(),
        earlier_heads: vec!["aaa".into()],
        flags: ["unverified".to_string()].into(),
    }
}

async fn pull_requests(s: &dyn Store) {
    let t = tag();
    let mut r = record(&format!("pr-{t}"));
    s.put_pr(&r).await.unwrap();
    assert_eq!(s.get_pr(&r.id).await.unwrap().unwrap(), r);
    let pending = |list: Vec<PrRecord>| list.iter().any(|x| x.id == r.id);
    assert!(pending(s.list_prs(true).await.unwrap()));
    r.state = PrState::Merged;
    s.put_pr(&r).await.unwrap();
    assert!(
        pending(s.list_prs(true).await.unwrap()),
        "merged but not applied is still pending"
    );
    r.applied = true;
    s.put_pr(&r).await.unwrap();
    assert!(!pending(s.list_prs(true).await.unwrap()));
    assert!(pending(s.list_prs(false).await.unwrap()));

    // The oldest first. The new one of a rebuild has the time of the old one.
    let t = tag();
    let earlier = r.created - ChronoDuration::minutes(5);
    let ids = [format!("{t}11"), format!("{t}9"), format!("{t}10")];
    for (id, created) in [
        (&ids[2], r.created),
        (&ids[1], r.created),
        (&ids[0], earlier),
    ] {
        let id = id.clone();
        s.put_pr(&PrRecord {
            id,
            created,
            ..r.clone()
        })
        .await
        .unwrap();
    }
    let all = s.list_prs(false).await.unwrap().into_iter().map(|r| r.id);
    let mine: Vec<String> = all.filter(|id| ids.contains(id)).collect();
    assert_eq!(mine, ids);

    // A record is found by its events, by the cards that it writes, and by the
    // cards that those name. Also when it is finished.
    let card = |name: &str| content(&format!("{t}-{name}"), name, name).id;
    let mut pointer = Pointer::new(
        card("new"),
        content(&t, "new", "new").hash(),
        CardStatus::Active,
    );
    pointer.supersedes = vec![card("old")];
    pointer.see_also = vec![card("near")];
    pointer.conflicts_with = vec![card("against")];
    pointer.superseded_by = Some(card("newer"));
    let node = NodeId::parse("eng").unwrap();
    r.id = format!("pr-{t}");
    r.sources = vec![format!("chat:{t}")];
    r.ops = vec![
        Op::MoveCard {
            card: card("moved"),
            from: node.clone(),
            to: node.clone(),
        },
        Op::PutCard { node, pointer },
    ];
    s.put_pr(&r).await.unwrap();
    let about = async |name: &str| s.prs_about(&["-".into(), name.into()]).await.unwrap();
    assert_eq!(about(&r.sources[0]).await, std::slice::from_ref(&r));
    for name in ["new", "old", "near", "against", "newer"] {
        assert_eq!(
            about(card(name).as_str()).await,
            std::slice::from_ref(&r),
            "{name}"
        );
    }
    assert!(about(card("moved").as_str()).await.is_empty());
    assert!(s.prs_about(&[]).await.unwrap().is_empty());
    r.ops.clear();
    r.sources.push(format!("chat:later-{t}"));
    s.put_pr(&r).await.unwrap();
    assert!(about(card("new").as_str()).await.is_empty());
    for key in &r.sources {
        assert_eq!(about(key).await, std::slice::from_ref(&r), "{key}");
    }
}

async fn audit(s: &dyn Store) {
    let t = tag();
    let actor = format!("emp-{t}");
    for (i, action) in ["read.find", "read.get_card", "admin.emergency_stop"]
        .into_iter()
        .enumerate()
    {
        s.audit(AuditEntry {
            id: format!("{t}-{i}"),
            at: Utc::now() + ChronoDuration::milliseconds(i as i64),
            actor: actor.clone(),
            action: action.into(),
            target: format!("target-{i}"),
            detail: json!({"i": i}),
        })
        .await
        .unwrap();
    }
    let q = |action: Option<&str>, limit: Option<usize>| AuditQuery {
        actor: Some(actor.clone()),
        action: action.map(str::to_string),
        target: None,
        since: None,
        limit,
    };
    let all = s.audit_query(&q(None, None)).await.unwrap();
    assert_eq!(
        all.iter().map(|e| e.action.as_str()).collect::<Vec<_>>(),
        ["admin.emergency_stop", "read.get_card", "read.find"]
    );
    assert_eq!(
        s.audit_query(&q(Some("read."), None)).await.unwrap().len(),
        2
    );
    assert_eq!(s.audit_query(&q(None, Some(1))).await.unwrap().len(), 1);
    let by_target = AuditQuery {
        target: Some("target-1".into()),
        ..q(None, None)
    };
    assert_eq!(
        s.audit_query(&by_target).await.unwrap()[0].detail,
        json!({"i": 1})
    );
    let future = AuditQuery {
        since: Some(Utc::now() + ChronoDuration::hours(1)),
        ..q(None, None)
    };
    assert!(s.audit_query(&future).await.unwrap().is_empty());

    // Only what is about reads goes, and only when it is old.
    let old = Utc::now() - ChronoDuration::days(400);
    for (action, at) in [("read.find", old), ("merge", old)] {
        s.audit(AuditEntry {
            id: format!("{t}-old-{action}"),
            at,
            actor: actor.clone(),
            action: action.into(),
            target: String::new(),
            detail: json!({}),
        })
        .await
        .unwrap();
    }
    let year = Utc::now() - ChronoDuration::days(365);
    assert!(s.drop_reads_before(year).await.unwrap() >= 1);
    let left = s.audit_query(&q(None, None)).await.unwrap();
    assert_eq!(
        left.iter().map(|e| e.action.as_str()).collect::<Vec<_>>(),
        [
            "merge",
            "admin.emergency_stop",
            "read.get_card",
            "read.find"
        ]
    );
    assert_eq!(s.drop_reads_before(year).await.unwrap(), 0);
}

async fn kv_counters_leases(s: &dyn Store) {
    let t = tag();
    let ns = format!("ns-{t}");
    assert!(s.kv_get(&ns, "a").await.unwrap().is_none());
    s.kv_put(&ns, "b", json!({"x": 1})).await.unwrap();
    s.kv_put(&ns, "a", json!(true)).await.unwrap();
    s.kv_put(&ns, "a", json!(false)).await.unwrap();
    assert_eq!(s.kv_get(&ns, "a").await.unwrap(), Some(json!(false)));
    assert_eq!(
        s.kv_list(&ns).await.unwrap(),
        [
            ("a".to_string(), json!(false)),
            ("b".to_string(), json!({"x": 1}))
        ]
    );
    s.kv_delete(&ns, "a").await.unwrap();
    assert_eq!(s.kv_list(&ns).await.unwrap().len(), 1);

    let key = format!("reads:{t}");
    assert_eq!(s.incr(&key, 2, Duration::from_secs(60)).await.unwrap(), 2);
    assert_eq!(s.incr(&key, 3, Duration::from_secs(60)).await.unwrap(), 5);

    let lease = format!("lease-{t}");
    assert!(
        s.try_lease(&lease, "a", Duration::from_secs(60))
            .await
            .unwrap()
    );
    assert!(
        !s.try_lease(&lease, "b", Duration::from_secs(60))
            .await
            .unwrap()
    );
    assert!(
        s.try_lease(&lease, "a", Duration::from_secs(60))
            .await
            .unwrap(),
        "the holder can renew"
    );
}
