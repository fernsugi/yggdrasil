//! The word search: which texts it looks at, and how it scores them.
//!
//! The score is BM25 with one count per text. A match inside a longer word
//! counts half.
//!
//! To look for a word in a text takes about a microsecond. There is no time to
//! do that for each text with a word of the question, for nearly every text has
//! "the". So:
//!
//! * A small store looks at each text that has a term. Its hits are exact.
//! * A larger one first reads a sample, which tells how common each term is. A
//!   rare term chooses all texts that have it. The others choose texts only
//!   together, up to three at a time. A term in more than half of the texts
//!   chooses none, but it counts for the score.
//!
//! So a large store finds a text with a rare term of the question, and nearly
//! always one with many of its terms. It can miss a text that has only a few of
//! them, all common.

use super::words::Term;
use super::{Answer, WordSearch};
use sqlx::postgres::{PgConnection, PgPool};
use sqlx::{Postgres, QueryBuilder};
use ygg_core::Result;
use ygg_core::ports::SearchScope;

/// The time for the chosen texts of one search. All times are microseconds of
/// one processor core, measured on a busy server with texts of 160 to 2,600
/// characters.
const TIME: f64 = 100_000.0;
/// To use the index once, and for each text in the store.
const INDEX: f64 = 2_000.0;
const INDEX_TEXT: f64 = 0.036;
/// To read one chosen text, and for each term and character.
const READ: f64 = 5.0;
const READ_CHARACTER: f64 = 0.002;

/// Pages of the table in the sample. A page holds about five texts.
const SAMPLE_PAGES: f64 = 200.0;
/// A term in a larger share of the texts chooses none.
const COMMON: f64 = 0.5;
/// Terms that can choose texts together: the rarest of those that are not rare.
const TOGETHER: usize = 10;
/// Most terms in one combination.
const COMBINATION: u32 = 3;
/// The combinations must find this many of the best texts, or thirty for each
/// hit that the caller wants.
const ENOUGH: f64 = 1_000.0;

/// The planner takes a look into a text for nearly free, so it would read all
/// texts instead of the index. And to compile such a statement takes longer
/// than to run it.
const BEGIN: &str = "begin; set local cpu_operator_cost = 0.05; set local jit = off";

/// A large store gives a few thousand texts. For them the server must not read
/// all cards, and to start more processes takes longer than it saves.
const FEW: &str = "set local enable_hashjoin = off; set local enable_mergejoin = off; \
                   set local max_parallel_workers_per_gather = 0";

/// The text of a version `v`. The server stores a long text apart and would
/// fetch it again for each term. `offset 0` makes it one step of its own.
const TEXT: &str = "cross join lateral (select v.search_text || '' as text offset 0) t";

/// Card, version, status of a merged card, and score.
type Row = (String, String, Option<String>, f64);

/// What a sample of the store tells.
struct Sample {
    /// About how many texts the store has.
    texts: f64,
    /// Their average length.
    len: f64,
    /// The terms that each text of the sample has. One bit per term.
    seen: Vec<u64>,
}

/// Texts to look at: those that have all these terms.
#[derive(Debug, PartialEq)]
struct Arm {
    /// One bit per term.
    terms: u64,
    /// The part of the store that is read. 1 is all of it.
    part: f64,
}

/// The texts with the best scores, best first.
pub(super) async fn by_words(
    pool: &PgPool,
    index: WordSearch,
    terms: &[Term],
    k: i64,
    scope: SearchScope,
) -> Result<Vec<Row>> {
    let mut tx = pool.begin_with(BEGIN).answer().await?;
    // pg_trgm has no index for fewer than three characters. For one such term
    // the server reads all texts, and it is faster to look at them only once.
    let sample = if index == WordSearch::Trgm && terms.iter().any(|t| t.needle.chars().count() < 3)
    {
        None
    } else {
        Some(sample(&mut tx, terms, scope).await?)
            .filter(|sample| sample.time(1.0, terms.len()) > TIME)
    };
    let arms = match &sample {
        Some(sample) => {
            sqlx::raw_sql(FEW).execute(&mut *tx).answer().await?;
            choose(sample, terms.len(), ENOUGH.max(30.0 * k as f64))
        }
        None => (0..terms.len()).map(Arm::one).collect(),
    };
    let rows = statement(terms, &arms, sample.as_ref(), k, scope)
        .build_query_as()
        // The text differs per query, so a cached plan has no use.
        .persistent(false)
        .fetch_all(&mut *tx)
        .answer()
        .await?;
    tx.commit().answer().await?;
    Ok(rows)
}

/// Read some pages of the store. A store that fits into the sample gives none.
async fn sample(conn: &mut PgConnection, terms: &[Term], scope: SearchScope) -> Result<Sample> {
    // The size comes from the file, so old statistics of the server do no harm.
    let mut q: QueryBuilder<Postgres> = QueryBuilder::new(
        "with size as (select pg_relation_size('ygg_card_versions')::float8 \
           / current_setting('block_size')::float8 as pages) \
         select (select pages from size), coalesce(avg(char_length(text)), 1)::float8, \
           coalesce(array_agg(0::bigint",
    );
    for (i, t) in terms.iter().enumerate() {
        q.push(" | case when strpos(text, ");
        q.push_bind(&t.needle).push(") = 0 then 0 else ");
        q.push_bind(1i64 << i).push(" end");
    }
    q.push(format_args!(
        "), '{{}}') from ygg_card_versions v tablesample system ((select \
           case when pages > {SAMPLE_PAGES} then 100 * {SAMPLE_PAGES} / pages else 0 end from size)) \
         repeatable (0) {TEXT} where {}",
        states(scope)
    ));
    let (pages, len, seen): (f64, f64, Vec<i64>) = q
        .build_query_as()
        .persistent(false)
        .fetch_one(conn)
        .answer()
        .await?;
    Ok(Sample {
        texts: seen.len() as f64 * pages / SAMPLE_PAGES,
        len,
        seen: seen.into_iter().map(i64::cast_unsigned).collect(),
    })
}

impl Sample {
    /// The number of texts in the sample that have all these terms.
    fn count(&self, terms: u64) -> f64 {
        self.seen.iter().filter(|t| *t & terms == terms).count() as f64
    }

    /// The share of the texts that have a term. A term that is not in the
    /// sample can still be in the store, so this is never 0.
    fn share(&self, term: usize) -> f64 {
        (self.count(1 << term) + 0.5) / (self.seen.len() as f64 + 1.0)
    }

    /// The time to find this share of the texts and to look for all terms in them.
    fn time(&self, share: f64, terms: usize) -> f64 {
        let read = READ + READ_CHARACTER * self.len * terms as f64;
        INDEX + self.texts * (INDEX_TEXT + share * read)
    }
}

impl Arm {
    fn one(term: usize) -> Self {
        Self {
            terms: 1 << term,
            part: 1.0,
        }
    }

    /// The end of the part. Hashes are spread evenly over the texts, so a range
    /// of them is a fair part of the store, and it is the same one each time.
    fn end(&self) -> Option<String> {
        let end = (self.part * f64::from(u32::MAX)) as u32;
        (self.part < 1.0).then(|| format!("sha256:{end:08x}"))
    }
}

/// Choose the texts to look at in a large store.
///
/// Which terms the best texts have is not known before the search. But when
/// each text has its terms by chance, the sample tells how many texts there are
/// for each set of terms. The sets with the best scores that have `enough`
/// texts together are wanted. Each step takes the combination that finds the
/// most of them in its time.
fn choose(sample: &Sample, terms: usize, enough: f64) -> Vec<Arm> {
    let mut rarest: Vec<(usize, f64)> = (0..terms).map(|t| (t, sample.share(t))).collect();
    rarest.sort_by(|a, b| a.1.total_cmp(&b.1));

    // Rare terms choose alone. Those that the sample does not have are always rare.
    let mut arms = Vec::new();
    let mut others = Vec::new();
    let mut used = 0.0;
    for (term, share) in rarest {
        let time = sample.time(share, terms);
        if sample.count(1 << term) == 0.0 || used + time <= TIME / 2.0 {
            arms.push(Arm::one(term));
            used += time;
        } else {
            others.push((term, share));
        }
    }
    // When all terms are common, the rarest one chooses.
    let less_common = others.iter().filter(|(_, share)| *share <= COMMON).count();
    let least = usize::from(arms.is_empty());
    others.truncate(less_common.clamp(least, TOGETHER));

    // Each set of the other terms: its score, and how many texts have these and no more.
    let mut sets: Vec<(u64, f64, f64)> = (1..1u32 << others.len())
        .map(|set| {
            let (mut bits, mut score, mut texts) = (0, 0.0, sample.texts);
            for (i, (term, share)) in others.iter().enumerate() {
                if set & (1 << i) == 0 {
                    texts *= 1.0 - share;
                } else {
                    bits |= 1 << term;
                    score -= share.ln();
                    texts *= share;
                }
            }
            (bits, score, texts)
        })
        .collect();
    let combinations: Vec<(u64, f64)> = sets
        .iter()
        .filter(|(bits, ..)| bits.count_ones() <= COMBINATION)
        .map(|&(bits, score, _)| {
            // Some terms are together more often than by chance.
            let together = sample.count(bits) / sample.seen.len() as f64;
            (bits, sample.time(together.max((-score).exp()), terms))
        })
        .collect();
    sets.sort_by(|a, b| b.1.total_cmp(&a.1));
    let mut texts = 0.0;
    sets.retain(|set| {
        let wanted = texts < enough;
        texts += set.2;
        wanted
    });

    // They get half of the time also after many unknown words, and in a store
    // where to use the index takes longer than all of it.
    let index = sample.time(0.0, terms);
    let end = TIME.max(used + index + TIME / 2.0);
    // Each set counts the same: a text that answers the question can have any of them.
    while !sets.is_empty() {
        let best = combinations
            .iter()
            .map(|&(bits, time)| {
                let found = sets.iter().filter(|set| set.0 & bits == bits).count();
                (found as f64 / time, bits, time)
            })
            .max_by(|a, b| a.0.total_cmp(&b.0));
        let Some((_, bits, time)) = best else { break };
        // The last one can take too long. Then it reads a part of the store.
        let part = ((end - used - index) / (time - index)).min(1.0);
        if part <= 0.0 {
            break;
        }
        arms.push(Arm { terms: bits, part });
        used += time;
        sets.retain(|set| set.0 & bits != bits);
    }
    arms
}

/// The statement for the hits: the texts to look at with their terms (`cand`),
/// the rarity of the terms (`stat`), and the cards of the best texts.
///
/// Both backends get the same `like` conditions, and the server checks each
/// index hit against the text. So they give the same hits and scores.
///
/// Without a sample, the rarity of a term is measured on the texts that the
/// search looks at. With one it is the rarity in the whole store.
fn statement(
    terms: &[Term],
    arms: &[Arm],
    sample: Option<&Sample>,
    k: i64,
    scope: SearchScope,
) -> QueryBuilder<Postgres> {
    let mut q = QueryBuilder::new(
        "with cand as materialized ( \
           select v.card_id, v.hash, v.state, char_length(text)::float8 as len",
    );
    for (i, t) in terms.iter().enumerate() {
        q.push(", (case when strpos(text, ");
        q.push_bind(&t.needle).push(") = 0 then 0 ");
        if t.whole != t.needle {
            q.push("when strpos(text, ");
            q.push_bind(&t.whole).push(") = 0 then 0.5 ");
        }
        q.push("else 1 end)::float8 as w").push(i);
    }
    if sample.is_none() {
        q.push(format_args!(" from ygg_card_versions v {TEXT}"));
        visible(&mut q, scope);
        for (n, arm) in arms.iter().enumerate() {
            q.push(if n == 0 { " and (" } else { " or " });
            condition(&mut q, terms, arm);
        }
        q.push(")");
    } else {
        // Each arm finds its texts in a step of its own. With one condition for
        // all arms, the server would look for the terms of all arms in each text.
        for (n, arm) in arms.iter().enumerate() {
            q.push(if n == 0 { " from (" } else { " union " });
            q.push("select v.ctid as place from ygg_card_versions v where ");
            condition(&mut q, terms, arm);
        }
        q.push(format_args!(
            ") chosen join ygg_card_versions v on v.ctid = chosen.place {TEXT} where {}",
            states(scope)
        ));
    }
    // `materialized`: the planner expects one candidate and would compute
    // the statistics again for each one.
    // `count(*)` makes it one row also when the sample gives all numbers.
    q.push("), stat as materialized (select count(*), ");
    match sample {
        None => q.push("greatest(avg(len), 1)"),
        Some(s) => q.push_bind(s.len),
    };
    q.push(" as avg_len");
    for i in 0..terms.len() {
        // A term that chose alone has all its texts here, so they are counted.
        let counted = arms.contains(&Arm::one(i));
        let known = sample.filter(|_| !counted).map(|s| s.texts * s.share(i));
        let number = |q: &mut QueryBuilder<Postgres>| {
            match known {
                None => q.push(format_args!("count(*) filter (where w{i} > 0)")),
                Some(n) => q.push_bind(n),
            };
        };
        q.push(", ln(1 + greatest(");
        match sample {
            None => q.push("count(*)"),
            Some(s) => q.push_bind(s.texts),
        };
        q.push(" - ");
        number(&mut q);
        q.push(" + 0.5, 0.5)::float8 / (");
        number(&mut q);
        q.push(" + 0.5)::float8) as r").push(i);
    }
    q.push(
        " from cand) select v.card_id, v.hash, c.status, v.score from ( \
           select card_id, hash, state, (0",
    );
    for i in 0..terms.len() {
        q.push(format_args!(" + w{i} * r{i}"));
    }
    // To look up a card takes as long as to look for some terms. So this comes
    // last, best text first, until there are enough hits.
    q.push(
        ") * 2.2 / (1 + 1.2 * (0.25 + 0.75 * len / avg_len)) as score \
         from cand cross join stat order by score desc, card_id, hash) v",
    );
    visible(&mut q, scope);
    q.push(" order by v.score desc, v.card_id, v.hash limit ");
    q.push_bind(k);
    q
}

/// The states of the versions that a search can find.
fn states(scope: SearchScope) -> &'static str {
    if scope.staged {
        "v.state in ('active', 'staged')"
    } else {
        "v.state = 'active'"
    }
}

/// Of the versions `v`, those that a search can find, with their card `c`.
fn visible(q: &mut QueryBuilder<Postgres>, scope: SearchScope) {
    q.push(
        " left join ygg_cards c on v.state = 'active' and c.id = v.card_id and c.hash = v.hash \
            and not c.deleted \
          where ((v.state = 'active' and c.id is not null and (not c.hidden or ",
    );
    q.push_bind(scope.hidden).push("))");
    if scope.staged {
        q.push(" or v.state = 'staged'");
    }
    q.push(")");
}

/// The condition for the texts of an arm. The terms hold letters, digits and
/// marks only: nothing to escape.
fn condition(q: &mut QueryBuilder<Postgres>, terms: &[Term], arm: &Arm) {
    let mut and = "(";
    for (i, t) in terms.iter().enumerate() {
        if arm.terms >> i & 1 == 1 {
            q.push(and).push("v.search_text like ");
            q.push_bind(format!("%{}%", t.needle));
            and = " and ";
        }
    }
    if let Some(end) = arm.end() {
        q.push(" and v.hash < ").push_bind(end);
    }
    q.push(")");
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A store with a sample of a thousand texts. The function gives the terms of each.
    fn store(texts: f64, terms: impl Fn(u64) -> u64) -> Sample {
        Sample {
            texts,
            len: 600.0,
            seen: (0..1000).map(terms).collect(),
        }
    }

    /// The bit of a term that is in one text of `n`.
    fn every(n: u64, term: usize) -> impl Fn(u64) -> u64 {
        move |text| u64::from(text % n == 0) << term
    }

    #[test]
    fn terms_choose_together_when_one_alone_has_too_many_texts() {
        let (a, b) = (every(5, 0), every(7, 1));
        let arms = choose(&store(300_000.0, |i| a(i) | b(i)), 2, ENOUGH);
        assert_eq!(
            arms,
            [Arm {
                terms: 0b11,
                part: 1.0
            }]
        );
    }

    #[test]
    fn a_word_that_the_sample_does_not_have_always_chooses() {
        let (a, b) = (every(5, 0), every(7, 1));
        let arms = choose(&store(300_000.0, |i| a(i) | b(i)), 64, ENOUGH);
        assert!((2..64).all(|term| arms.contains(&Arm::one(term))));
        assert!(
            arms.iter().any(|arm| arm.terms == 0b11),
            "the other words still have time"
        );
    }

    #[test]
    fn a_common_word_chooses_only_when_there_is_no_other() {
        let rare = every(1000, 2);
        let store = store(300_000.0, |i| 0b11 | rare(i));
        assert_eq!(choose(&store, 3, ENOUGH), [Arm::one(2)]);
        let arms = choose(&store, 2, ENOUGH);
        assert_eq!(arms.len(), 1);
        assert!(arms[0].part < 0.1, "it reads only a part of the store");
    }

    #[test]
    fn the_chosen_texts_fit_into_the_time() {
        // Twenty terms, in one text of 3 to one text of 22.
        let terms = |i| (0..20).fold(0, |bits, t| bits | every(3 + t as u64, t)(i));
        for texts in [5_000.0, 30_000.0, 300_000.0] {
            let store = store(texts, terms);
            let index = store.time(0.0, 20);
            let time: f64 = choose(&store, 20, ENOUGH)
                .iter()
                .map(|arm| {
                    let share = store.count(arm.terms) / 1000.0;
                    index + arm.part * (store.time(share, 20) - index)
                })
                .sum();
            assert!(time > TIME / 2.0 && time < TIME * 1.05, "{texts}: {time}");
        }
        // To use the index once takes longer here. The search still reads something.
        assert_eq!(choose(&store(30e6, terms), 20, ENOUGH).len(), 1);
    }

    #[test]
    fn a_part_of_the_store_is_a_range_of_hashes() {
        assert_eq!(Arm::one(0).end(), None);
        let half = Arm {
            terms: 1,
            part: 0.5,
        };
        assert_eq!(half.end().as_deref(), Some("sha256:7fffffff"));
    }
}
