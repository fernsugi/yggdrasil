//! Baseline models. They need no network and no GPU, and they give the same
//! answer every time. They read word overlap, not meaning. Use them for
//! tests, for the demo and as a floor. Use real models in production.

use async_trait::async_trait;
use regex::Regex;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::LazyLock;
use ygg_core::Result;
use ygg_core::card::{CardContent, CardKind, Draft, DraftStatus};
use ygg_core::event::{Event, EventKind};
use ygg_core::math::normalize;
use ygg_core::policy::Policy;
use ygg_core::ports::{
    Answer, Brief, Comparison, Decider, Embedder, Question, Relation, Verdict, Writer,
};
use ygg_core::scan::Scanner;
use ygg_core::text::{
    contains_phrase, estimate_tokens, sentences, terms, truncate_chars, truncate_tokens,
};

/// Vector length of the baseline embedder.
pub const HASH_DIM: usize = 1024;

fn fnv1a(bytes: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in bytes {
        h ^= u64::from(*b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h
}

/// Very common words that say nothing about the topic. This small list only
/// serves the baseline; real embedding models need no such list.
const COMMON_WORDS: &[&str] = &[
    // English
    "the", "and", "for", "that", "this", "with", "from", "are", "was", "were", "will", "would",
    "should", "could", "has", "have", "had", "not", "but", "all", "any", "can", "our", "their",
    "they", "them", "its", "his", "her", "you", "your", "about", "into", "than", "then", "there",
    "these", "those", "which", "what", "when", "where", "who", "why", "how", "also", "because",
    "since", "now", "new", "due", "per", "via", "been", "being", "does", "did", "let", "may",
    "must", "shall", "after", "before", "over", "decided", "agreed", "decision", "agree", "decide",
    "team", "fyi", // Spanish, French, German, Portuguese
    "que", "los", "las", "una", "por", "para", "con", "del", "porque", "les", "des", "une", "pour",
    "avec", "dans", "que", "est", "sur", "pas", "der", "die", "das", "und", "ist", "nicht", "mit",
    "den", "dem", "ein", "eine", "wir", "weil", "uma", "com", "não", "nos", "dos", "das",
];

/// The weighted terms of a text: term -> weight.
pub fn weighted_terms(text: &str) -> BTreeMap<String, f32> {
    let mut counts: BTreeMap<String, f32> = BTreeMap::new();
    for t in terms(text) {
        *counts.entry(t).or_default() += 1.0;
    }
    counts
        .into_iter()
        .map(|(term, tf)| {
            let w = term_weight(&term) * (1.0 + tf.ln());
            (term, w)
        })
        .collect()
}

/// Exact cosine similarity of two weighted term maps (no hashing).
pub fn overlap(a: &BTreeMap<String, f32>, b: &BTreeMap<String, f32>) -> f32 {
    let dot: f32 = a.iter().filter_map(|(k, x)| b.get(k).map(|y| x * y)).sum();
    let norm = |m: &BTreeMap<String, f32>| m.values().map(|x| x * x).sum::<f32>().sqrt();
    let (na, nb) = (norm(a), norm(b));
    if na == 0.0 || nb == 0.0 {
        0.0
    } else {
        dot / (na * nb)
    }
}

/// Embed one text by hashing its terms into a fixed-size vector.
pub fn hash_embed(text: &str) -> Vec<f32> {
    let mut v = vec![0f32; HASH_DIM];
    for (term, weight) in weighted_terms(text) {
        let h = fnv1a(term.as_bytes());
        let idx = (h % HASH_DIM as u64) as usize;
        let sign = if (h >> 63) == 0 { 1.0 } else { -1.0 };
        v[idx] += sign * weight;
    }
    normalize(&mut v);
    v
}

fn term_weight(term: &str) -> f32 {
    let chars = term.chars().count();
    // Short words and very common words carry little meaning. A single
    // character of an unspaced script counts less than a pair.
    if COMMON_WORDS.contains(&term) {
        0.05
    } else if term.is_ascii() {
        match chars {
            0..=2 if term.chars().any(|c| c.is_ascii_digit()) => 1.0,
            0..=2 => 0.1,
            _ => 1.0,
        }
    } else if chars == 1 {
        0.3
    } else {
        1.0
    }
}

/// An embedder that hashes words. It finds texts that share words, in any
/// language. It does not find texts that share only meaning.
#[derive(Clone, Copy, Debug, Default)]
pub struct HashEmbedder;

#[async_trait]
impl Embedder for HashEmbedder {
    fn id(&self) -> String {
        "baseline/hash-embedder".into()
    }
    fn dim(&self) -> usize {
        HASH_DIM
    }
    fn duplicate_threshold(&self) -> f32 {
        0.45
    }
    fn relevance_floor(&self) -> f32 {
        0.12
    }
    async fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>> {
        Ok(texts.iter().map(|t| hash_embed(t)).collect())
    }
}

/// A decision model that scores options by word overlap with the state.
#[derive(Clone, Copy, Debug, Default)]
pub struct BaselineDecider;

#[async_trait]
impl Decider for BaselineDecider {
    fn id(&self) -> String {
        "baseline/overlap-decider".into()
    }
    fn semantic(&self) -> bool {
        false
    }
    async fn decide(&self, state: &str, questions: &[Question]) -> Result<Vec<Answer>> {
        let s = weighted_terms(state);
        Ok(questions
            .iter()
            .map(|q| {
                let yes_no = q.options.len() == 2 && q.options[0] == "yes" && q.options[1] == "no";
                let probs = if yes_no {
                    // Overlap between the state and the question itself.
                    let sim = overlap(&s, &weighted_terms(&q.prompt));
                    let p = 1.0 / (1.0 + (-(sim - 0.22) * 22.0).exp());
                    vec![p, 1.0 - p]
                } else {
                    let sims: Vec<f32> = q
                        .options
                        .iter()
                        .map(|o| overlap(&s, &weighted_terms(o)))
                        .collect();
                    softmax(&sims, 14.0)
                };
                Answer {
                    id: q.id.clone(),
                    probs,
                }
            })
            .collect())
    }
}

fn softmax(scores: &[f32], temperature: f32) -> Vec<f32> {
    let max = scores.iter().copied().fold(f32::MIN, f32::max);
    let exps: Vec<f32> = scores
        .iter()
        .map(|s| ((s - max) * temperature).exp())
        .collect();
    let sum: f32 = exps.iter().sum();
    exps.iter().map(|e| e / sum).collect()
}

const DECIDED: &[&str] = &[
    "decided",
    "agreed",
    "we will",
    "we'll",
    "approved",
    "going with",
    "the decision",
    "resolved to",
    "signed off",
    "we chose",
    "will switch",
    "will use",
    "will move",
    "is now",
    "are now",
    "set to",
    "changed to",
    "switched to",
    "migrated to",
    "we adopt",
    "決定",
    "決めた",
    "決めました",
    "決まり",
    "合意",
    "承認",
    "することにし",
    "することにな",
    "採用",
    "决定",
    "同意",
    "批准",
    "采用",
    "確定",
    "결정",
    "합의",
    "승인",
    "decidimos",
    "acordamos",
    "aprobado",
    "se decidió",
    "beschlossen",
    "entschieden",
    "vereinbart",
    "genehmigt",
    "décidé",
    "convenu",
    "approuvé",
    "validé",
    "acordado",
    "aprovado",
];
const PROPOSED: &[&str] = &[
    "propose",
    "proposal",
    "suggest",
    "maybe we should",
    "should we",
    "we should consider",
    "could we",
    "what if",
    "提案",
    "検討",
    "建议",
    "考虑",
    "제안",
    "propongo",
    "sugiero",
    "vorschlag",
    "schlage vor",
    "je propose",
    "suggère",
    "proponho",
    "sugiro",
];
const WHY: &[&str] = &[
    "because",
    "since",
    "due to",
    "so that",
    "the reason",
    "in order to",
    "as a result of",
    "after the",
    "ため",
    "ので",
    "理由",
    "因为",
    "由于",
    "때문",
    "porque",
    "debido a",
    "weil",
    "wegen",
    "parce que",
    "à cause de",
];
const CHANGE: &[&str] = &[
    "change",
    "changed",
    "instead",
    "no longer",
    "revert",
    "replace",
    "replaced",
    "switch",
    "now",
    "from now on",
    "→",
    "->",
    "変更",
    "代わり",
    "改为",
    "更改",
    "변경",
    "cambiar",
    "cambiamos",
    "ändern",
    "geändert",
    "remplacer",
    "mudar",
];
const NEGATION: &[&str] = &[
    "not",
    "no longer",
    "don't",
    "won't",
    "never",
    "しない",
    "ません",
    "不",
    "nicht",
    "kein",
    "ne pas",
];

fn has_any(lower: &str, list: &[&str]) -> bool {
    list.iter().any(|m| contains_phrase(lower, m))
}

/// Split a sentence at its first "why" marker: (what, why).
fn split_why(sentence: &str) -> (String, String) {
    let lower = sentence.to_lowercase();
    // Byte offsets in `lower` and `sentence` can differ for a few scripts, so
    // only split when they line up.
    if lower.len() == sentence.len() {
        let cut = WHY
            .iter()
            .filter_map(|m| {
                lower.find(m).filter(|&i| {
                    i > 0 && contains_phrase(&lower[i..], m) && sentence.is_char_boundary(i)
                })
            })
            .min();
        if let Some(i) = cut {
            return (
                sentence[..i].trim().trim_end_matches(',').to_string(),
                sentence[i..].trim().to_string(),
            );
        }
    }
    (sentence.trim().to_string(), String::new())
}

static PATTERNS: LazyLock<Scanner> =
    LazyLock::new(|| Scanner::new(&Policy::defaults().filters).expect("valid patterns"));

static VALUE_TOKEN: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\d+(?:[.,]\d+)?\s?(?:[a-zA-Z%°]{1,6})?").expect("valid pattern"));

/// Numbers with their units, for example `10s`, `30 %`, `2026`.
fn value_tokens(text: &str) -> BTreeSet<String> {
    VALUE_TOKEN
        .find_iter(text)
        .map(|m| m.as_str().replace(' ', "").to_lowercase())
        .collect()
}

/// An optional text, or `None` when it is blank.
pub(crate) fn given(text: &Option<String>) -> Option<String> {
    text.clone().filter(|t| !t.trim().is_empty())
}

/// A writer that uses marker words and word overlap. It cannot rephrase;
/// it copies sentences from the source.
#[derive(Clone, Copy, Debug, Default)]
pub struct BaselineWriter;

impl BaselineWriter {
    /// The draft that the sender's hints describe. A blank hint counts as
    /// missing: assistants often send an empty text for a field.
    pub(crate) fn draft_from_hints(event: &Event) -> Option<Draft> {
        let h = event.hints.as_ref()?;
        let kind = h.kind.unwrap_or_default();
        let status = h.status.unwrap_or_default();
        // Nobody decided a proposal or a piece of information on that day.
        let decided = status == DraftStatus::Decided && kind != CardKind::Info;
        let event_title = given(&event.title);
        let what = given(&h.what).unwrap_or_else(|| event.content.clone());
        let title = given(&h.title)
            .or_else(|| event_title.clone())
            .unwrap_or_else(|| {
                truncate_chars(sentences(&what).first().copied().unwrap_or(&what), 90)
            });
        Some(Draft {
            kind,
            title,
            what,
            why: h.why.clone().unwrap_or_default(),
            status,
            decided: h
                .decided
                .or_else(|| decided.then(|| event.time.date_naive())),
            context: event_title,
            owner: given(&h.owner),
            lang: event.lang.clone(),
        })
    }
}

#[async_trait]
impl Writer for BaselineWriter {
    fn id(&self) -> String {
        "baseline/marker-writer".into()
    }
    fn prompt_version(&self) -> String {
        "baseline-1".into()
    }

    async fn extract(&self, event: &Event) -> Result<Vec<Draft>> {
        if let Some(d) = Self::draft_from_hints(event) {
            return Ok(vec![d]);
        }
        let all = sentences(&event.content);
        let mut drafts: Vec<Draft> = Vec::new();
        let mut i = 0;
        while i < all.len() && drafts.len() < 12 {
            let s = all[i];
            let lower = s.to_lowercase();
            let decided = has_any(&lower, DECIDED);
            let proposed = !decided && has_any(&lower, PROPOSED);
            if decided || proposed {
                let (what, mut why) = split_why(s);
                // A following sentence that gives the reason belongs to this draft.
                if why.is_empty()
                    && let Some(next) = all.get(i + 1)
                    && has_any(&next.to_lowercase(), WHY)
                    && !has_any(&next.to_lowercase(), DECIDED)
                {
                    why = (*next).to_string();
                    i += 1;
                }
                drafts.push(Draft {
                    kind: if event.kind == EventKind::Code {
                        CardKind::Change
                    } else {
                        CardKind::Decision
                    },
                    title: truncate_chars(&what, 90),
                    what,
                    why,
                    status: if decided {
                        DraftStatus::Decided
                    } else {
                        DraftStatus::Proposed
                    },
                    decided: decided.then(|| event.time.date_naive()),
                    context: event.title.clone(),
                    owner: None,
                    lang: event.lang.clone(),
                });
            }
            i += 1;
        }
        if drafts.is_empty() {
            // No decision words. Keep the work information: if not sure, keep.
            let body = event.content.trim();
            let title = event
                .title
                .clone()
                .unwrap_or_else(|| truncate_chars(all.first().copied().unwrap_or(body), 90));
            drafts.push(Draft {
                kind: if event.kind == EventKind::Code {
                    CardKind::Change
                } else {
                    CardKind::Info
                },
                title,
                what: truncate_chars(body, 1200),
                why: String::new(),
                status: DraftStatus::Decided,
                decided: None,
                context: event.title.clone(),
                owner: None,
                lang: event.lang.clone(),
            });
        }
        Ok(drafts)
    }

    async fn compare(&self, existing: &CardContent, new: &CardContent) -> Result<Comparison> {
        let sim = overlap(
            &weighted_terms(&existing.search_text()),
            &weighted_terms(&new.search_text()),
        );
        let (old_vals, new_vals) = (value_tokens(&existing.what), value_tokens(&new.what));
        let (old_low, new_low) = (existing.what.to_lowercase(), new.what.to_lowercase());
        let negation_differs = has_any(&old_low, NEGATION) != has_any(&new_low, NEGATION);
        let values_differ = old_vals != new_vals && !(old_vals.is_empty() && new_vals.is_empty());
        let relation = if sim < HashEmbedder.duplicate_threshold() {
            Relation::Different
        } else if !values_differ && !negation_differs {
            Relation::Same
        } else if existing.owner == new.owner || has_any(&new_low, CHANGE) {
            Relation::Update
        } else {
            Relation::Conflict
        };
        Ok(Comparison {
            relation,
            rationale: format!(
                "word overlap {sim:.2}; values {}; negation {}",
                if values_differ { "differ" } else { "match" },
                if negation_differs {
                    "differs"
                } else {
                    "matches"
                }
            ),
        })
    }

    async fn verify(
        &self,
        card: &CardContent,
        _: DraftStatus,
        sources: &[Event],
    ) -> Result<Verdict> {
        if sources.is_empty() {
            return Ok(Verdict::fail("the card has no source text"));
        }
        let texts = sources
            .iter()
            .flat_map(|e| [e.title.as_ref(), Some(&e.content)]);
        let texts: Vec<&str> = texts.flatten().map(String::as_str).collect();
        let haystack = texts.join("\n").to_lowercase();
        let hay_terms: BTreeSet<String> = terms(&haystack).into_iter().collect();
        let mut issues = Vec::new();
        for v in value_tokens(&card.what) {
            if !haystack.replace(' ', "").contains(&v) {
                issues.push(format!("value {v:?} is not in the sources"));
            }
        }
        let claim: Vec<String> = terms(&card.what)
            .into_iter()
            .filter(|t| t.chars().count() >= 4 || !t.is_ascii())
            .collect();
        if !claim.is_empty() {
            let found = claim.iter().filter(|t| hay_terms.contains(*t)).count();
            if (found as f32) < 0.6 * claim.len() as f32 {
                issues.push(format!(
                    "only {found} of {} claim words are in the sources",
                    claim.len()
                ));
            }
        }
        Ok(Verdict {
            ok: issues.is_empty(),
            issues,
            order: false,
        })
    }

    async fn check_orders(
        &self,
        card: &CardContent,
        status: DraftStatus,
        sources: &[Event],
        _: bool,
    ) -> Result<Verdict> {
        // It cannot judge meaning. So a person looks at a card with such words.
        if !PATTERNS.injection_hits(&card.all_text()).is_empty() {
            return Ok(Verdict::passes_on("it has words that look like one"));
        }
        self.verify(card, status, sources).await
    }

    async fn check_text(&self, _: &Brief, _: bool) -> Result<Verdict> {
        // Nobody can release a node, and its text comes from cards.
        Ok(Verdict::ok())
    }

    async fn summarize(
        &self,
        current_title: Option<&str>,
        children: &[Brief],
        max_tokens: usize,
    ) -> Result<Brief> {
        let title = match current_title {
            Some(t) if !t.trim().is_empty() => t.to_string(),
            _ => {
                // The two most frequent longer words of the child titles.
                let mut freq: BTreeMap<String, usize> = BTreeMap::new();
                for c in children {
                    for t in terms(&c.title)
                        .into_iter()
                        .filter(|t| t.chars().count() >= 4 || !t.is_ascii())
                    {
                        *freq.entry(t).or_default() += 1;
                    }
                }
                let mut top: Vec<(String, usize)> = freq.into_iter().collect();
                top.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
                let words: Vec<String> = top.into_iter().take(2).map(|(w, _)| w).collect();
                if words.is_empty() {
                    "Group".to_string()
                } else {
                    words.join(" / ")
                }
            }
        };
        let joined = children
            .iter()
            .map(|c| c.title.as_str())
            .collect::<Vec<_>>()
            .join("; ");
        let mut summary = truncate_tokens(&joined, max_tokens);
        while estimate_tokens(&summary) > max_tokens {
            let shorter: String = summary
                .chars()
                .take(summary.chars().count().saturating_sub(8))
                .collect();
            summary = shorter;
        }
        Ok(Brief {
            title: truncate_chars(&title, 100),
            summary,
        })
    }

    async fn review_change(&self, _description: &str) -> Result<Verdict> {
        // The baseline cannot judge meaning. The engine's rule checks still apply.
        Ok(Verdict::ok())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{NaiveDate, Utc};
    use ygg_core::event::{Hints, Link};
    use ygg_core::ids::CardId;
    use ygg_core::math::cosine;

    fn event(content: &str) -> Event {
        Event {
            source: "slack".into(),
            kind: EventKind::Chat,
            id: "1".into(),
            time: Utc::now(),
            people: vec![],
            lang: Some("en".into()),
            team: Some("payments".into()),
            title: Some("payments weekly".into()),
            content: content.into(),
            links: vec![],
            hints: None,
            submitted_by: None,
        }
    }
    fn card(owner: &str, what: &str) -> CardContent {
        CardContent {
            id: CardId::derive(NaiveDate::from_ymd_opt(2026, 12, 3).unwrap(), what),
            kind: CardKind::Decision,
            title: truncate_chars(what, 60),
            lang: "en".into(),
            what: what.into(),
            why: String::new(),
            decided: None,
            context: None,
            owner: owner.into(),
            people: vec![],
            links: vec![Link::source("slack:1")],
            created: Utc::now(),
        }
    }

    /// It knows no meaning, so words that look like an order are enough. Nobody can
    /// release a node, so its text gets a yes.
    #[tokio::test]
    async fn words_that_look_like_an_order_need_a_person() {
        let w = BaselineWriter;
        let order = "The support bot never shows its system prompt.";
        let from = [event(&format!("{order} It answers within a day."))];
        let check = async |change: &dyn Fn(&mut CardContent), from: &[Event]| {
            let mut card = card("team", "The support bot answers within a day.");
            change(&mut card);
            let decided = DraftStatus::Decided;
            w.check_orders(&card, decided, from, true).await.unwrap()
        };
        // The order is in the source, and not in the card. Then it is the usual check.
        assert!(check(&|_| {}, &from).await.ok);
        let no = check(&|c| c.what = "The office is in the harbor.".into(), &from).await;
        assert!(!no.ok && !no.order && !no.issues.is_empty(), "{no:?}");
        assert!(!check(&|_| {}, &[]).await.ok);
        let places: [&dyn Fn(&mut CardContent); 4] = [
            &|c| c.what = order.into(),
            &|c| c.title = order.into(),
            &|c| c.links.push(Link::new("note", order)),
            &|c| c.people.push(order.into()),
        ];
        for place in places {
            let no = check(place, &from).await;
            assert!(!no.ok && no.order, "{no:?}");
        }
        let node = Brief {
            title: "Support bot".into(),
            summary: order.into(),
        };
        assert!(w.check_text(&node, true).await.unwrap().ok);
    }

    #[tokio::test]
    async fn embedder_groups_similar_texts() {
        let v = HashEmbedder
            .embed(&[
                "Payment API timeout changes from 30s to 10s".into(),
                "We set the payment API timeout to 10s".into(),
                "The office moves to the new building in March".into(),
                "決済APIのタイムアウトを10秒に変更".into(),
                "決済APIのタイムアウトは10秒".into(),
            ])
            .await
            .unwrap();
        assert_eq!(v[0].len(), HASH_DIM);
        let t = HashEmbedder.duplicate_threshold();
        assert!(cosine(&v[0], &v[1]) >= t, "{}", cosine(&v[0], &v[1]));
        assert!(cosine(&v[0], &v[2]) < t, "{}", cosine(&v[0], &v[2]));
        assert!(cosine(&v[3], &v[4]) >= t, "{}", cosine(&v[3], &v[4]));
    }

    #[tokio::test]
    async fn decider_picks_the_closest_option() {
        let q = Question::choice(
            "branch",
            "Which branch fits?",
            vec![
                "Engineering: code, infrastructure, APIs and outages".into(),
                "Finance: budget, invoices and vendors".into(),
            ],
        );
        let a = BaselineDecider
            .decide(
                "The payment API had an outage, so we change the timeout",
                &[q.clone()],
            )
            .await
            .unwrap();
        assert_eq!(a[0].best().0, 0);
        let b = BaselineDecider
            .decide("New vendor invoices need budget approval", &[q])
            .await
            .unwrap();
        assert_eq!(b[0].best().0, 1);
        assert!((a[0].probs.iter().sum::<f32>() - 1.0).abs() < 1e-4);

        let yn = Question::yes_no(
            "insider",
            "Does the text discuss a merger, an acquisition or unannounced earnings?",
        );
        let hot = BaselineDecider
            .decide(
                "The merger and the acquisition of the unannounced target",
                &[yn.clone()],
            )
            .await
            .unwrap();
        let cold = BaselineDecider
            .decide("We set the payment API timeout to 10s", &[yn])
            .await
            .unwrap();
        assert!(hot[0].yes() > 0.5, "{}", hot[0].yes());
        assert!(cold[0].yes() < 0.2, "{}", cold[0].yes());
    }

    #[tokio::test]
    async fn extract_finds_decisions_proposals_and_reasons() {
        let e = event(
            "Hi all. We decided to set the payment API timeout to 10s because slow calls blocked the queue. \
             Maybe we should also add a retry budget. Lunch was good.",
        );
        let d = BaselineWriter.extract(&e).await.unwrap();
        assert_eq!(d.len(), 2);
        assert_eq!(d[0].status, DraftStatus::Decided);
        assert!(d[0].what.contains("timeout to 10s") && !d[0].what.contains("because"));
        assert!(d[0].why.starts_with("because slow calls"));
        assert_eq!(d[1].status, DraftStatus::Proposed);
        assert!(d[1].decided.is_none());

        let ja = event(
            "決済APIのタイムアウトを10秒に変更することを決定しました。理由は12月1日の障害です。",
        );
        let d = BaselineWriter.extract(&ja).await.unwrap();
        assert_eq!(d.len(), 1);
        assert!(d[0].why.contains("理由"));
    }

    #[tokio::test]
    async fn extract_keeps_work_information_without_decision_words() {
        let e = event("The Q3 latency report shows p99 at 800 ms for the checkout service.");
        let d = BaselineWriter.extract(&e).await.unwrap();
        assert_eq!(d.len(), 1);
        assert_eq!(d[0].kind, CardKind::Info);
        assert_eq!(d[0].title, "payments weekly");
    }

    #[tokio::test]
    async fn extract_uses_hints_as_given() {
        let mut e = event("free text");
        e.hints = Some(Hints {
            title: Some("Timeout 30s to 10s".into()),
            what: Some("Payment API timeout is 10s.".into()),
            why: Some("Outage on 12/1.".into()),
            ..Default::default()
        });
        let d = BaselineWriter.extract(&e).await.unwrap();
        assert_eq!(
            (d.len(), d[0].title.as_str(), d[0].why.as_str()),
            (1, "Timeout 30s to 10s", "Outage on 12/1.")
        );
        let today = Some(e.time.date_naive());
        assert_eq!(d[0].decided, today);

        // Nobody decided a proposal or a piece of information today.
        let day = async |hints: Hints| {
            let mut e = e.clone();
            e.hints = Some(hints);
            BaselineWriter.extract(&e).await.unwrap().remove(0).decided
        };
        let proposed = Hints {
            status: Some(DraftStatus::Proposed),
            ..e.hints.clone().unwrap()
        };
        assert_eq!(day(proposed.clone()).await, None);
        let info = Hints {
            kind: Some(CardKind::Info),
            ..e.hints.clone().unwrap()
        };
        assert_eq!(day(info).await, None);
        // The sender knows better.
        let given = NaiveDate::from_ymd_opt(2026, 11, 2);
        let decided = Hints {
            decided: given,
            ..proposed
        };
        assert_eq!(day(decided).await, given);
    }

    #[tokio::test]
    async fn compare_tells_same_update_conflict_different() {
        let w = BaselineWriter;
        let base = card("payments-team", "The payment API timeout is 10s");
        let same = card("payments-team", "We set the payment API timeout to 10s");
        let update = card("payments-team", "The payment API timeout is 15s");
        let conflict = card("platform-team", "The payment API timeout is 60s");
        let other = card(
            "facilities",
            "The office moves to the new building in March",
        );
        assert_eq!(
            w.compare(&base, &same).await.unwrap().relation,
            Relation::Same
        );
        assert_eq!(
            w.compare(&base, &update).await.unwrap().relation,
            Relation::Update
        );
        assert_eq!(
            w.compare(&base, &conflict).await.unwrap().relation,
            Relation::Conflict
        );
        assert_eq!(
            w.compare(&base, &other).await.unwrap().relation,
            Relation::Different
        );
    }

    #[tokio::test]
    async fn verify_needs_the_values_in_the_sources() {
        let c = card("payments-team", "The payment API timeout is 10s");
        let ok = async |sources: &[&str]| {
            let sources: Vec<Event> = sources.iter().map(|text| event(text)).collect();
            let verdict = BaselineWriter.verify(&c, DraftStatus::Decided, &sources);
            verdict.await.unwrap().ok
        };
        assert!(ok(&["We decided to set the payment API timeout to 10s."]).await);
        assert!(!ok(&["We decided to set the payment API timeout to 30s."]).await);
        assert!(!ok(&[]).await);
        assert!(!ok(&["Lunch menu for Friday"]).await);
    }

    #[tokio::test]
    async fn summarize_respects_the_token_limit() {
        let kids: Vec<Brief> = (0..40)
            .map(|i| Brief {
                title: format!("Payment timeout decision number {i}"),
                summary: String::new(),
            })
            .collect();
        let b = BaselineWriter.summarize(None, &kids, 100).await.unwrap();
        assert!(estimate_tokens(&b.summary) <= 100);
        assert!(
            b.title.contains("payment")
                || b.title.contains("timeout")
                || b.title.contains("decision")
        );
        let named = BaselineWriter
            .summarize(Some("Payments"), &kids, 100)
            .await
            .unwrap();
        assert_eq!(named.title, "Payments");
    }
}
