//! The PostgreSQL content store.
//!
//! * Search by meaning: pgvector with an HNSW index and cosine distance.
//! * Search by words: PGroonga when the server has it, else pg_trgm.
//! * Several processes can use one database. Each call is one statement or
//!   one transaction. Time always comes from the injected clock.
//! * Row-level security protects the text from direct readers. The tables
//!   belong to the user that this store connects as, and only that user sees
//!   everything. Members of the role `ygg_reader` see merged cards that are
//!   not hidden, not deleted and not quarantined, and nothing else. PGroonga
//!   has a function that goes around this, `pgroonga_command`. The store takes
//!   the right to call it from the public, or logs how to do it.
//!
//! What differs from the memory store:
//!
//! * Times in columns (staging time, audit time) are kept to the microsecond.
//! * All vectors must have the length that the store was opened for.
//! * The HNSW index is approximate: a very close neighbour can be missed.
//! * Word search in a large store looks only at the texts that can be among the
//!   best. See `search.rs` for what it can miss.
//! * Word search ignores the width and the case of letters in every script, and
//!   finds words inside longer words. It uses the first 64 terms of a query. In
//!   scripts without spaces a term is a pair of characters: a text that shares
//!   only one character with a longer query is not a hit.
//!
//! What pg_trgm cannot do: its index needs three characters. A shorter term
//! is still found, but the search then reads the text of all cards. Most
//! Chinese, Japanese, Korean and Thai searches use pairs of characters, so
//! they get slower as the store grows. Use PGroonga for them. Neither backend
//! knows word forms or synonyms: that is the work of the search by meaning.

mod schema;
mod search;
mod words;

use crate::has_one;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use schema::Prepared;
pub use schema::check_vector_length;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use sqlx::postgres::{PgConnectOptions, PgConnection, PgPool, PgPoolOptions};
use sqlx::{Connection, Postgres, QueryBuilder};
use std::sync::Arc;
use std::time::Duration;
use ygg_core::card::{CardContent, CardRecord, CardStatus, CardVersion, Pointer, VersionState};
use ygg_core::ids::{CardId, ContentHash, NodeId, from_store};
use ygg_core::ports::{
    Applied, AuditEntry, AuditQuery, Clock, Hit, Hold, PrRecord, PrState, SearchScope, SourceDoc,
    Store,
};
use ygg_core::tree::NodeMeta;
use ygg_core::{Error, Result};

/// How long to wait for a connection, a new one or a free one.
const ACQUIRE_TIMEOUT: Duration = Duration::from_secs(10);
/// How long to wait for the answer to one statement, with the wait for a
/// connection. The server stops a statement after 30 seconds, so this counts
/// only when the server or the network is gone and no answer will come.
const ANSWER_TIMEOUT: Duration = Duration::from_secs(45);
/// How long a connection may need to say that it is ready for work.
const PING_TIMEOUT: Duration = Duration::from_secs(3);
/// How long a connection without work stays open.
const IDLE_TIMEOUT: Duration = Duration::from_secs(10 * 60);
/// How long a connection lives. New ones find a new server after a failover.
const MAX_LIFETIME: Duration = Duration::from_secs(30 * 60);
/// Neighbours that one HNSW search looks at. More is slower and more exact.
/// The search by meaning has the same number as its inner limit.
const HNSW_EF_SEARCH: usize = 200;
/// First key of the advisory locks that put changes of one card in a row.
const CARD_LOCK: i32 = 0x7967_6763;

/// Which backend finds cards by words.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WordSearch {
    /// PGroonga when the server has it, else pg_trgm.
    #[default]
    Auto,
    /// PGroonga. Its index works for every script. An error when it is missing.
    Pgroonga,
    /// pg_trgm. Its index works for terms of three characters and more.
    Trgm,
}

/// Settings of the PostgreSQL store.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PgConfig {
    /// Name of the environment variable that holds the connection URL. The
    /// URL can hold a password, so it never stands in the config itself. Add
    /// `?sslmode=verify-full` to the URL to insist on TLS with a checked certificate.
    pub url_env: String,
    /// Most open connections of this process.
    #[serde(default = "default_max_connections")]
    pub max_connections: u32,
    /// Schema for the tables. It is made when it is missing. Without this,
    /// the default schema of the database user is used.
    #[serde(default)]
    pub schema: Option<String>,
    /// Which backend finds cards by words.
    #[serde(default)]
    pub word_search: WordSearch,
    /// Open the store also when it holds vectors of another length. The caller
    /// must see to that: no vector fits before [`Store::forget_vectors`]. Not in
    /// the config, where it would only hide a mistake.
    #[serde(skip)]
    pub any_length: bool,
}

fn default_max_connections() -> u32 {
    10
}

impl PgConfig {
    /// Settings with the default values.
    pub fn new(url_env: impl Into<String>) -> Self {
        Self {
            url_env: url_env.into(),
            max_connections: default_max_connections(),
            schema: None,
            word_search: WordSearch::Auto,
            any_length: false,
        }
    }

    /// Check the settings.
    pub fn validate(&self) -> Result<()> {
        if self.url_env.contains("://") {
            // Do not repeat the value: it can hold a password.
            return Err(Error::invalid(
                "url_env must be the name of an environment variable, not the URL itself",
            ));
        }
        if self.max_connections == 0 {
            return Err(Error::invalid("max_connections must be at least 1"));
        }
        if let Some(s) = &self.schema
            && (s.is_empty() || s.len() > 63 || s.contains('\0'))
        {
            return Err(Error::invalid("schema must have 1 to 63 bytes"));
        }
        Ok(())
    }

    /// Check the connection URL (the value of the variable `url_env`) without
    /// a connection. The error never repeats the URL.
    pub fn check_url(&self, url: &str) -> Result<()> {
        connect_options(url).map(|_| ())
    }
}

/// The settings that a connection URL can have after the `?`.
const URL_SETTINGS: [&str; 18] = [
    "sslmode",
    "ssl-mode",
    "sslrootcert",
    "ssl-root-cert",
    "ssl-ca",
    "sslcert",
    "ssl-cert",
    "sslkey",
    "ssl-key",
    "statement-cache-capacity",
    "host",
    "hostaddr",
    "port",
    "dbname",
    "user",
    "password",
    "application_name",
    "options",
];

/// Read a connection URL. The driver takes every scheme and only logs a
/// setting that it does not know, with its value. So look at both here.
fn connect_options(url: &str) -> Result<PgConnectOptions> {
    let bad = |why: String| Error::invalid(format!("the PostgreSQL URL is not valid: {why}"));
    let url = url.trim();
    if !(url.starts_with("postgres://") || url.starts_with("postgresql://")) {
        return Err(bad(
            "it must look like postgres://user:password@host:5432/database".into(),
        ));
    }
    let parsed = url::Url::parse(url).map_err(|e| bad(e.to_string()))?;
    // A / ? or # in the password ends the host part too early: the rest of the
    // password looks like a database or a setting, and must not be shown.
    let unknown = |name: &str| !URL_SETTINGS.contains(&name) && !name.starts_with("options[");
    let query = parsed.query().unwrap_or_default();
    if parsed.fragment().is_some()
        || parsed.path().contains('@')
        || (query.contains('@') && parsed.query_pairs().any(|(name, _)| unknown(&name)))
    {
        return Err(bad(
            "write the special characters in the user and the password as %XX, for example / as %2F, ? as %3F and # as %23".into(),
        ));
    }
    for (name, _) in parsed.query_pairs() {
        if unknown(&name) {
            return Err(bad(format!(
                "the setting {name:?} after the ? is not known"
            )));
        }
    }
    let options: PgConnectOptions = url.parse().map_err(|e: sqlx::Error| bad(e.to_string()))?;
    Ok(options.application_name("yggdrasil"))
}

/// The PostgreSQL store.
pub struct PgStore {
    pool: PgPool,
    clock: Arc<dyn Clock>,
    dim: usize,
    words: WordSearch,
}

impl PgStore {
    /// Connect to `url`, bring the tables up to date and open the store.
    /// `dim` is the vector length of the embedding model. When the store holds
    /// vectors of another length, that is an error, unless
    /// [`PgConfig::any_length`] is set.
    pub async fn connect(
        url: &str,
        config: &PgConfig,
        clock: Arc<dyn Clock>,
        dim: usize,
    ) -> Result<Self> {
        config.validate()?;
        let options = connect_options(url)?;
        let mut conn = tokio::time::timeout(ACQUIRE_TIMEOUT, PgConnection::connect_with(&options))
            .await
            .map_err(|_| Error::external("PostgreSQL does not answer"))?
            .map_err(connect_err)?;
        let prepared = schema::prepare(&mut conn, config, dim).await;
        // The work is committed or rolled back by now.
        let _ = conn.close().await;
        let Prepared { search_path, words } = prepared?;

        let search_path: Arc<str> = search_path.into();
        let pool = PgPoolOptions::new()
            .max_connections(config.max_connections)
            .acquire_timeout(ACQUIRE_TIMEOUT)
            .idle_timeout(IDLE_TIMEOUT)
            .max_lifetime(MAX_LIFETIME)
            // In place of the check of the pool, which has no time limit.
            .test_before_acquire(false)
            .before_acquire(|conn, _| Box::pin(ready(conn)))
            .after_release(|conn, _| Box::pin(ready(conn)))
            .after_connect(move |conn, _| {
                let path = search_path.clone();
                Box::pin(async move {
                    sqlx::query(
                        "select set_config('search_path', $1, false), \
                                set_config('hnsw.ef_search', $2, false), \
                                set_config('default_transaction_isolation', 'read committed', false), \
                                set_config('statement_timeout', '30s', false), \
                                set_config('lock_timeout', '10s', false), \
                                set_config('idle_in_transaction_session_timeout', '60s', false)",
                    )
                    .bind(&*path)
                    .bind(HNSW_EF_SEARCH.to_string())
                    .execute(conn)
                    .await?;
                    Ok(())
                })
            })
            .connect_with(options)
            .answer()
            .await?;
        Ok(Self {
            pool,
            clock,
            dim,
            words,
        })
    }

    /// The word search in use: `Pgroonga` or `Trgm`.
    pub fn word_search(&self) -> WordSearch {
        self.words
    }

    /// Close all connections. Waits for the calls that still run.
    pub async fn close(&self) {
        self.pool.close().await;
    }

    fn check_vector(&self, v: &[f32]) -> Result<()> {
        if v.len() != self.dim {
            return Err(Error::invalid(format!(
                "the vector has length {}, the store was made for {}",
                v.len(),
                self.dim
            )));
        }
        if v.iter().any(|x| !x.is_finite()) {
            return Err(Error::invalid(
                "the vector holds a value that is not a number",
            ));
        }
        Ok(())
    }

    /// Search the merged cards by meaning. `exact` reads all of them and does
    /// not use the index.
    async fn nearest_active(
        &self,
        query: &[f32],
        k: usize,
        hidden: bool,
        exact: bool,
    ) -> Result<Vec<Hit>> {
        // The inner query of the second form is what the HNSW index can answer.
        // It has its own limit, so that the planner sees the short read. The
        // first form does not sort by the bare distance, so it cannot use the
        // index. A zero vector has no direction and its distance is "not a
        // number": it counts as 1, which is a similarity of 0.
        let sql = if exact {
            "select v.card_id, v.hash, c.status, v.embedding <=> $1::real[]::vector as distance \
             from ygg_card_versions v join ygg_cards c on c.id = v.card_id and c.hash = v.hash \
             where v.state = 'active' and v.embedding is not null \
               and not c.deleted and (not c.hidden or $2) \
             order by coalesce(nullif(v.embedding <=> $1::real[]::vector, 'NaN'), 1), v.card_id \
             limit $3"
        } else {
            "with near as materialized ( \
               select card_id, hash, embedding <=> $1::real[]::vector as distance \
               from ygg_card_versions where state = 'active' and embedding is not null \
               order by embedding <=> $1::real[]::vector limit 200) \
             select near.card_id, near.hash, c.status, near.distance \
             from near join ygg_cards c on c.id = near.card_id and c.hash = near.hash \
             where not c.deleted and (not c.hidden or $2) \
             order by near.distance, near.card_id limit $3"
        };
        let rows: Vec<(String, String, String, f64)> = sqlx::query_as(sql)
            .bind(query)
            .bind(hidden)
            .bind(limit(k))
            .fetch_all(&self.pool)
            .answer()
            .await?;
        rows.into_iter()
            .map(|(id, hash, status, distance)| hit(id, hash, similarity(distance), Some(status)))
            .collect()
    }

    /// Compare the merged cards of these nodes, or these cards, with a query by
    /// meaning. They are few, so no index of vectors is needed.
    async fn nearest_of(&self, query: &[f32], nodes: &[&str], cards: &[&str]) -> Result<Vec<Hit>> {
        if query.is_empty() || (nodes.is_empty() && cards.is_empty()) {
            return Ok(vec![]);
        }
        self.check_vector(query)?;
        let rows: Vec<(String, String, String, f64)> = sqlx::query_as(
            "select v.card_id, v.hash, c.status, \
               coalesce(nullif(v.embedding <=> $1::real[]::vector, 'NaN'), 1) as distance \
             from ygg_cards c join ygg_card_versions v on v.hash = c.hash and v.card_id = c.id \
             where (c.node = any($2) or c.id = any($3)) and not c.deleted and not c.hidden \
               and v.state = 'active' and v.embedding is not null \
             order by distance, v.card_id",
        )
        .bind(query)
        .bind(nodes)
        .bind(cards)
        .fetch_all(&self.pool)
        .answer()
        .await?;
        rows.into_iter()
            .map(|(id, hash, status, distance)| hit(id, hash, similarity(distance), Some(status)))
            .collect()
    }

    async fn doc<T: DeserializeOwned>(&self, sql: &'static str, id: &str) -> Result<Option<T>> {
        let doc: Option<String> = sqlx::query_scalar(sql)
            .bind(id)
            .fetch_optional(&self.pool)
            .answer()
            .await?;
        doc.map(|d| from_json(&d)).transpose()
    }

    async fn docs<T: DeserializeOwned>(&self, sql: &'static str) -> Result<Vec<T>> {
        let docs: Vec<String> = sqlx::query_scalar(sql)
            .fetch_all(&self.pool)
            .answer()
            .await?;
        docs.iter().map(|d| from_json(d)).collect()
    }

    /// The documents that have one of these names. The statement also gives the
    /// ones from before the column `names`: the caller looks at them itself.
    async fn docs_about<T: DeserializeOwned>(
        &self,
        sql: &'static str,
        names: &[String],
    ) -> Result<Vec<T>> {
        let docs: Vec<String> = sqlx::query_scalar(sql)
            .bind(plain(names.iter().cloned()))
            .fetch_all(&self.pool)
            .answer()
            .await?;
        docs.iter().map(|d| from_json(d)).collect()
    }

    /// Run a statement that has one text value and gives no rows.
    async fn run(&self, sql: &'static str, id: &str) -> Result<()> {
        sqlx::query(sql)
            .bind(id)
            .execute(&self.pool)
            .answer()
            .await?;
        Ok(())
    }

    /// Delete some counters whose time is over. Skips rows that others use.
    async fn drop_old_counters(&self, now: DateTime<Utc>) {
        let done = sqlx::query(
            "delete from ygg_counters where key in (select key from ygg_counters \
             where expires <= $1 order by expires limit 1000 for update skip locked)",
        )
        .bind(now)
        .execute(&self.pool)
        .answer()
        .await;
        if let Err(e) = done {
            tracing::warn!(error = %e, "old counters were not deleted");
        }
    }
}

/// Wait for the answer of the database, but not for ever.
trait Answer<T> {
    /// The result, with the error in our kinds.
    fn answer(self) -> impl Future<Output = Result<T>> + Send;
}

impl<T, F> Answer<T> for F
where
    F: Future<Output = Result<T, sqlx::Error>> + Send,
{
    async fn answer(self) -> Result<T> {
        match tokio::time::timeout(ANSWER_TIMEOUT, self).await {
            Ok(done) => done.map_err(db_err),
            Err(_) => Err(Error::external("PostgreSQL does not answer")),
        }
    }
}

/// Check that a connection is ready for work. A dead one must not block a
/// caller or keep its place in the pool: the pool replaces it after the error.
async fn ready(conn: &mut PgConnection) -> Result<bool, sqlx::Error> {
    match tokio::time::timeout(PING_TIMEOUT, conn.ping()).await {
        Ok(done) => done.map(|()| true),
        Err(_) => Err(sqlx::Error::Io(std::io::ErrorKind::TimedOut.into())),
    }
}

/// Map an error of the first connection. A server that says no is not away:
/// waiting does not help.
fn connect_err(e: sqlx::Error) -> Error {
    let text = format!("connect to PostgreSQL: {e}");
    let code = e.as_database_error().and_then(|d| d.code());
    match code.as_deref() {
        // The login, or the rules of the server for it.
        Some(c) if c.starts_with("28") => Error::Denied(text),
        // No such database.
        Some("3D000") => Error::NotFound(text),
        _ => Error::External(text),
    }
}

/// Map a database error. Bad input is the fault of the caller; a deadlock or
/// a serialization failure can be tried again; the rest is an outside failure.
fn db_err(e: sqlx::Error) -> Error {
    let code = match &e {
        sqlx::Error::Database(d) => d.code().map(|c| c.into_owned()).unwrap_or_default(),
        sqlx::Error::PoolTimedOut => {
            return Error::external(
                "PostgreSQL gave no connection in time: it is down, or all connections are busy",
            );
        }
        _ => String::new(),
    };
    let text = format!("PostgreSQL: {e}");
    match code.as_str() {
        "40001" | "40P01" => Error::Conflict(text),
        // Data that a column cannot hold, or a key that is too long for an index.
        "54000" => Error::Invalid(text),
        c if c.starts_with("22") => Error::Invalid(text),
        _ => Error::External(text),
    }
}

fn to_json<T: Serialize>(value: &T) -> Result<String> {
    Ok(serde_json::to_string(value)?)
}

fn from_json<T: DeserializeOwned>(text: &str) -> Result<T> {
    from_store(text.as_bytes())
        .map_err(|e| Error::internal(format!("a stored document cannot be read: {e}")))
}

/// Read an enum that is stored as its lowercase name.
fn from_name<T: DeserializeOwned>(name: String) -> Result<T> {
    serde_json::from_value(serde_json::Value::String(name))
        .map_err(|e| Error::internal(format!("a stored value cannot be read: {e}")))
}

fn state_name(state: VersionState) -> &'static str {
    match state {
        VersionState::Staged => "staged",
        VersionState::Active => "active",
        VersionState::Retired => "retired",
    }
}

fn limit(k: usize) -> i64 {
    i64::try_from(k).unwrap_or(i64::MAX)
}

/// `now` plus a time to live. A very long one means "never".
fn deadline(now: DateTime<Utc>, ttl: Duration) -> DateTime<Utc> {
    chrono::Duration::from_std(ttl)
        .ok()
        .and_then(|ttl| now.checked_add_signed(ttl))
        .unwrap_or(DateTime::<Utc>::MAX_UTC)
}

/// Cosine similarity from cosine distance. A zero vector gives "not a
/// number" in pgvector; like the memory store, that counts as 0.
fn similarity(distance: f64) -> f32 {
    if distance.is_nan() {
        0.0
    } else {
        (1.0 - distance) as f32
    }
}

/// A hit. Merged cards have a status, staged versions have none.
fn hit(id: String, hash: String, score: f32, status: Option<String>) -> Result<Hit> {
    Ok(Hit {
        id: CardId::parse(&id)?,
        hash: ContentHash::parse(&hash)?,
        score,
        staged: status.is_none(),
        status: status.map(from_name::<CardStatus>).transpose()?,
    })
}

/// The columns of a merged card. No text: somebody deleted it by hand.
type CardRow = (Option<String>, String, String, bool);

fn record((content, pointer, node, hidden): CardRow) -> Result<CardRecord> {
    let pointer: Pointer = from_json(&pointer)?;
    Ok(CardRecord {
        content: card_text(content.as_deref(), &pointer.id),
        pointer,
        node: NodeId::parse(&node)?,
        hidden,
    })
}

/// The text of a card. One that somebody broke by hand must not stop the
/// answers about all other cards.
fn card_text(json: Option<&str>, id: &CardId) -> CardContent {
    json.and_then(|json| serde_json::from_str::<CardContent>(json).ok())
        .filter(|text| text.id == *id)
        .unwrap_or_else(|| CardContent::missing(id.clone()))
}

/// PostgreSQL text cannot hold the NUL character. The audit log must not
/// lose an entry because of it.
fn no_nul(s: &str) -> String {
    s.replace('\0', "\u{fffd}")
}

/// The names of a row, or the names to look for.
fn plain(names: impl IntoIterator<Item = String>) -> Vec<String> {
    names.into_iter().map(|name| no_nul(&name)).collect()
}

#[async_trait]
impl Store for PgStore {
    async fn put_version(&self, v: CardVersion) -> Result<()> {
        if v.hash != v.content.hash() {
            return Err(Error::invalid("version hash does not match its content"));
        }
        let vector = Some(&v.embedding).filter(|e| !e.is_empty());
        if let Some(vector) = vector {
            self.check_vector(vector)?;
        }
        // A vector can be of the wrong text, when somebody changed that by hand.
        sqlx::query(
            "insert into ygg_card_versions \
             (hash, card_id, content, search_text, embedding, state, pr, staged_at) \
             values ($1, $2, $3::json, $4, $5::real[]::vector, $6, $7, $8) \
             on conflict (hash) do update set \
             content = excluded.content, search_text = excluded.search_text, \
             embedding = excluded.embedding \
             where ygg_card_versions.content::text <> excluded.content::text \
               or (ygg_card_versions.embedding is null and excluded.embedding is not null)",
        )
        .bind(v.hash.as_str())
        .bind(v.content.id.as_str())
        .bind(to_json(&v.content)?)
        .bind(words::searchable(&v.content.search_text()))
        .bind(vector)
        .bind(state_name(v.state))
        .bind(&v.pr)
        .bind(v.staged_at)
        .execute(&self.pool)
        .answer()
        .await?;
        Ok(())
    }

    async fn get_version(&self, hash: &ContentHash) -> Result<Option<CardVersion>> {
        type Row = (
            String,
            String,
            Option<Vec<f32>>,
            String,
            Option<String>,
            DateTime<Utc>,
        );
        let row: Option<Row> = sqlx::query_as(
            "select card_id, content::text, embedding::real[], state, pr, staged_at \
             from ygg_card_versions where hash = $1",
        )
        .bind(hash.as_str())
        .fetch_optional(&self.pool)
        .answer()
        .await?;
        row.map(|(card, content, embedding, state, pr, staged_at)| {
            Ok(CardVersion {
                hash: hash.clone(),
                content: card_text(Some(&content), &CardId::parse(&card)?),
                embedding: embedding.unwrap_or_default(),
                state: from_name(state)?,
                pr,
                staged_at,
            })
        })
        .transpose()
    }

    async fn set_version_pr(&self, hash: &ContentHash, pr: Option<&str>) -> Result<()> {
        sqlx::query("update ygg_card_versions set pr = $2 where hash = $1 and state = 'staged'")
            .bind(hash.as_str())
            .bind(pr)
            .execute(&self.pool)
            .answer()
            .await?;
        Ok(())
    }

    async fn discard_version(&self, hash: &ContentHash) -> Result<()> {
        self.run(
            "delete from ygg_card_versions where hash = $1 and state = 'staged'",
            hash.as_str(),
        )
        .await
    }

    async fn drop_old_versions(&self, id: &CardId) -> Result<()> {
        self.run(
            "delete from ygg_card_versions where card_id = $1 and state = 'retired'",
            id.as_str(),
        )
        .await
    }

    async fn staged_before(
        &self,
        before: DateTime<Utc>,
    ) -> Result<Vec<(ContentHash, Option<String>)>> {
        let rows: Vec<(String, Option<String>)> = sqlx::query_as(
            "select hash, pr from ygg_card_versions \
             where state = 'staged' and staged_at < $1 order by hash",
        )
        .bind(before)
        .fetch_all(&self.pool)
        .answer()
        .await?;
        rows.into_iter()
            .map(|(hash, pr)| Ok((ContentHash::parse(&hash)?, pr)))
            .collect()
    }

    async fn has_versions(&self) -> Result<bool> {
        sqlx::query_scalar(schema::HAS_VERSIONS)
            .fetch_one(&self.pool)
            .answer()
            .await
    }

    async fn forget_vectors(&self) -> Result<()> {
        schema::forget_vectors(&self.pool, self.words, self.dim).await
    }

    async fn without_vector(&self, limit: usize) -> Result<Vec<(ContentHash, CardContent)>> {
        let rows: Vec<(String, String, String)> = sqlx::query_as(
            "select hash, card_id, content::text from ygg_card_versions \
             where embedding is null order by hash limit $1",
        )
        .bind(self::limit(limit))
        .fetch_all(&self.pool)
        .answer()
        .await?;
        rows.into_iter()
            .map(|(hash, card, content)| {
                let text = card_text(Some(&content), &CardId::parse(&card)?);
                Ok((ContentHash::parse(&hash)?, text))
            })
            .collect()
    }

    async fn count_without_vector(&self) -> Result<u64> {
        let n: i64 =
            sqlx::query_scalar("select count(*) from ygg_card_versions where embedding is null")
                .fetch_one(&self.pool)
                .answer()
                .await?;
        Ok(n.unsigned_abs())
    }

    async fn set_vector(&self, hash: &ContentHash, vector: Vec<f32>) -> Result<()> {
        self.check_vector(&vector)?;
        sqlx::query(
            "update ygg_card_versions set embedding = $2::real[]::vector \
             where hash = $1 and embedding is null",
        )
        .bind(hash.as_str())
        .bind(vector)
        .execute(&self.pool)
        .answer()
        .await?;
        Ok(())
    }

    async fn count_zero_vectors(&self) -> Result<u64> {
        let sql = "select count(*) from ygg_card_versions where vector_norm(embedding) = 0";
        let n: i64 = sqlx::query_scalar(sql)
            .fetch_one(&self.pool)
            .answer()
            .await?;
        Ok(n.unsigned_abs())
    }

    async fn forget_zero_vectors(&self) -> Result<()> {
        let sql = "update ygg_card_versions set embedding = null where vector_norm(embedding) = 0";
        sqlx::query(sql).execute(&self.pool).answer().await?;
        Ok(())
    }

    async fn apply_pointer(&self, node: &NodeId, pointer: &Pointer) -> Result<Applied> {
        let id = pointer.id.as_str();
        let mut tx = self.pool.begin().answer().await?;
        // The card can have no row yet, so there is no row to lock.
        sqlx::query("select pg_advisory_xact_lock($1, hashtext($2))")
            .bind(CARD_LOCK)
            .bind(id)
            .execute(&mut *tx)
            .answer()
            .await?;
        if pointer.deleted {
            sqlx::query("delete from ygg_card_versions where card_id = $1")
                .bind(id)
                .execute(&mut *tx)
                .answer()
                .await?;
        } else {
            let owner: Option<String> = sqlx::query_scalar(
                "select card_id from ygg_card_versions where hash = $1 for update",
            )
            .bind(pointer.hash.as_str())
            .fetch_optional(&mut *tx)
            .answer()
            .await?;
            match owner {
                None => return Ok(Applied::MissingContent),
                Some(owner) if owner != id => {
                    return Err(Error::invalid(format!(
                        "hash {} belongs to card {owner}, not {id}",
                        pointer.hash
                    )));
                }
                Some(_) => {}
            }
            sqlx::query(
                "update ygg_card_versions set state = 'retired' \
                 where card_id = $1 and state = 'active' and hash <> $2",
            )
            .bind(id)
            .bind(pointer.hash.as_str())
            .execute(&mut *tx)
            .answer()
            .await?;
            // Skip the write when only the pointer changed: it would write the vector again.
            sqlx::query(
                "update ygg_card_versions set state = 'active', pr = null \
                 where hash = $1 and (state <> 'active' or pr is not null)",
            )
            .bind(pointer.hash.as_str())
            .execute(&mut *tx)
            .answer()
            .await?;
        }
        // `hidden` is not in the list: an emergency quarantine stays.
        sqlx::query(
            "insert into ygg_cards (id, hash, node, status, pointer, deleted) \
             values ($1, $2, $3, $4, $5::json, $6) \
             on conflict (id) do update set hash = excluded.hash, node = excluded.node, \
             status = excluded.status, pointer = excluded.pointer, deleted = excluded.deleted",
        )
        .bind(id)
        .bind(pointer.hash.as_str())
        .bind(node.as_str())
        .bind(pointer.status.as_str())
        .bind(to_json(pointer)?)
        .bind(pointer.deleted)
        .execute(&mut *tx)
        .answer()
        .await?;
        tx.commit().answer().await?;
        Ok(Applied::Done)
    }

    async fn remove_card(&self, id: &CardId, at: DateTime<Utc>) -> Result<()> {
        let mut tx = self.pool.begin().answer().await?;
        sqlx::query("select pg_advisory_xact_lock($1, hashtext($2))")
            .bind(CARD_LOCK)
            .bind(id.as_str())
            .execute(&mut *tx)
            .answer()
            .await?;
        sqlx::query("delete from ygg_cards where id = $1")
            .bind(id.as_str())
            .execute(&mut *tx)
            .answer()
            .await?;
        sqlx::query(
            "update ygg_card_versions set state = 'staged', pr = null, staged_at = $2 \
             where card_id = $1 and state <> 'staged'",
        )
        .bind(id.as_str())
        .bind(at)
        .execute(&mut *tx)
        .answer()
        .await?;
        tx.commit().answer().await
    }

    async fn get_card(&self, id: &CardId) -> Result<Option<CardRecord>> {
        let row: Option<CardRow> = sqlx::query_as(
            "select v.content::text, c.pointer::text, c.node, c.hidden \
             from ygg_cards c left join ygg_card_versions v on v.hash = c.hash \
             where c.id = $1 and not c.deleted",
        )
        .bind(id.as_str())
        .fetch_optional(&self.pool)
        .answer()
        .await?;
        row.map(record).transpose()
    }

    async fn get_cards(&self, ids: &[CardId]) -> Result<Vec<CardRecord>> {
        let ids: Vec<&str> = ids.iter().map(CardId::as_str).collect();
        let rows: Vec<CardRow> = sqlx::query_as(
            "select v.content::text, c.pointer::text, c.node, c.hidden \
             from ygg_cards c left join ygg_card_versions v on v.hash = c.hash \
             where c.id = any($1) and not c.deleted order by c.id",
        )
        .bind(ids)
        .fetch_all(&self.pool)
        .answer()
        .await?;
        rows.into_iter().map(record).collect()
    }

    async fn deleted_cards(&self, ids: &[CardId]) -> Result<Vec<CardId>> {
        let ids: Vec<&str> = ids.iter().map(CardId::as_str).collect();
        let deleted: Vec<String> =
            sqlx::query_scalar("select id from ygg_cards where id = any($1) and deleted")
                .bind(ids)
                .fetch_all(&self.pool)
                .answer()
                .await?;
        deleted.iter().map(|id| CardId::parse(id)).collect()
    }

    async fn cards_in_node(&self, node: &NodeId) -> Result<Vec<CardRecord>> {
        let rows: Vec<CardRow> = sqlx::query_as(
            "select v.content::text, c.pointer::text, c.node, c.hidden \
             from ygg_cards c left join ygg_card_versions v on v.hash = c.hash \
             where c.node = $1 and not c.deleted order by c.id",
        )
        .bind(node.as_str())
        .fetch_all(&self.pool)
        .answer()
        .await?;
        rows.into_iter().map(record).collect()
    }

    async fn replaced_by(&self, id: &CardId) -> Result<Vec<CardRecord>> {
        let rows: Vec<CardRow> = sqlx::query_as(
            "select v.content::text, c.pointer::text, c.node, c.hidden \
             from ygg_cards c left join ygg_card_versions v on v.hash = c.hash \
             where c.pointer ->> 'superseded_by' = $1 and not c.deleted order by c.id",
        )
        .bind(id.as_str())
        .fetch_all(&self.pool)
        .answer()
        .await?;
        rows.into_iter().map(record).collect()
    }

    async fn card_count(&self) -> Result<u64> {
        let n: i64 = sqlx::query_scalar("select count(*) from ygg_cards where not deleted")
            .fetch_one(&self.pool)
            .answer()
            .await?;
        Ok(n.unsigned_abs())
    }

    async fn set_hidden(&self, id: &CardId, hidden: bool) -> Result<()> {
        let done = sqlx::query("update ygg_cards set hidden = $2 where id = $1")
            .bind(id.as_str())
            .bind(hidden)
            .execute(&self.pool)
            .answer()
            .await?;
        if done.rows_affected() == 0 {
            return Err(Error::not_found(format!("card {id}")));
        }
        Ok(())
    }

    async fn search_vector(&self, query: &[f32], k: usize, scope: SearchScope) -> Result<Vec<Hit>> {
        if k == 0 || query.is_empty() {
            return Ok(vec![]);
        }
        self.check_vector(query)?;
        // The index cannot answer a query without a direction, and it gives a
        // limited number of neighbours.
        let exact = k > HNSW_EF_SEARCH || query.iter().all(|x| *x == 0.0);
        let mut hits = self.nearest_active(query, k, scope.hidden, exact).await?;
        if !exact && (hits.len() < k || hits.iter().any(|h| h.score < 0.0)) {
            // Hidden cards can take the places of others, and zero vectors
            // are not in the index: they count as 0, before the cards that
            // point the other way. Then only a full read gives the rest.
            hits = self.nearest_active(query, k, scope.hidden, true).await?;
        }
        if scope.staged {
            let rows: Vec<(String, String, f64)> = sqlx::query_as(
                "select card_id, hash, \
                   coalesce(nullif(embedding <=> $1::real[]::vector, 'NaN'), 1) as distance \
                 from ygg_card_versions where state = 'staged' and embedding is not null \
                 order by distance, card_id, hash limit $2",
            )
            .bind(query)
            .bind(limit(k))
            .fetch_all(&self.pool)
            .answer()
            .await?;
            for (id, hash, distance) in rows {
                hits.push(hit(id, hash, similarity(distance), None)?);
            }
        }
        hits.sort_by(|a, b| {
            b.score
                .total_cmp(&a.score)
                .then_with(|| a.id.cmp(&b.id))
                .then_with(|| a.hash.cmp(&b.hash))
        });
        hits.truncate(k);
        Ok(hits)
    }

    async fn search_nodes(&self, query: &[f32], nodes: &[NodeId]) -> Result<Vec<Hit>> {
        let nodes: Vec<&str> = nodes.iter().map(NodeId::as_str).collect();
        self.nearest_of(query, &nodes, &[]).await
    }

    async fn search_cards(&self, query: &[f32], cards: &[CardId]) -> Result<Vec<Hit>> {
        let cards: Vec<&str> = cards.iter().map(CardId::as_str).collect();
        self.nearest_of(query, &[], &cards).await
    }

    async fn search_text(
        &self,
        query: &str,
        k: usize,
        also: &[CardId],
        scope: SearchScope,
    ) -> Result<Vec<Hit>> {
        let terms = words::query_terms(query);
        if terms.is_empty() || (k == 0 && also.is_empty()) {
            return Ok(vec![]);
        }
        let also: Vec<&str> = also.iter().map(CardId::as_str).collect();
        let rows = search::by_words(&self.pool, self.words, &terms, limit(k), &also, scope).await?;
        rows.into_iter()
            .map(|(id, hash, status, score)| hit(id, hash, score as f32, status))
            .collect()
    }

    async fn put_source(&self, doc: SourceDoc) -> Result<()> {
        sqlx::query(
            "insert into ygg_sources (key, content_hash, has_text, doc) \
             values ($1, $2, $3, $4::json) on conflict (key) do update set \
             content_hash = excluded.content_hash, has_text = excluded.has_text, doc = excluded.doc",
        )
        .bind(&doc.key)
        .bind(&doc.content_hash)
        .bind(doc.event.is_some())
        .bind(to_json(&doc)?)
        .execute(&self.pool)
        .answer()
        .await?;
        Ok(())
    }

    async fn replace_source(&self, doc: SourceDoc, known: Option<&SourceDoc>) -> Result<bool> {
        let mut tx = self.pool.begin().answer().await?;
        let there: Option<String> =
            sqlx::query_scalar("select doc::text from ygg_sources where key = $1 for update")
                .bind(&doc.key)
                .fetch_optional(&mut *tx)
                .answer()
                .await?;
        let there: Option<SourceDoc> = there.map(|d| from_json(&d)).transpose()?;
        if there.as_ref() != known {
            return Ok(false);
        }
        // Nothing can lock a row that is not there yet. The first one wins.
        let sql = if known.is_some() {
            "update ygg_sources set content_hash = $2, has_text = $3, doc = $4::json where key = $1"
        } else {
            "insert into ygg_sources (key, content_hash, has_text, doc) \
             values ($1, $2, $3, $4::json) on conflict (key) do nothing"
        };
        let done = sqlx::query(sql)
            .bind(&doc.key)
            .bind(&doc.content_hash)
            .bind(doc.event.is_some())
            .bind(to_json(&doc)?)
            .execute(&mut *tx)
            .answer()
            .await?;
        tx.commit().answer().await?;
        Ok(done.rows_affected() == 1)
    }

    async fn get_source(&self, key: &str) -> Result<Option<SourceDoc>> {
        self.doc("select doc::text from ygg_sources where key = $1", key)
            .await
    }

    async fn find_source_by_hash(&self, content_hash: &str) -> Result<Option<SourceDoc>> {
        self.doc(
            "select doc::text from ygg_sources where content_hash = $1 and has_text \
             order by key limit 1",
            content_hash,
        )
        .await
    }

    async fn delete_source(&self, key: &str) -> Result<()> {
        self.run("delete from ygg_sources where key = $1", key)
            .await
    }

    async fn put_node(&self, node: &NodeMeta) -> Result<()> {
        sqlx::query(
            "insert into ygg_nodes (id, doc) values ($1, $2::json) \
             on conflict (id) do update set doc = excluded.doc",
        )
        .bind(node.id.as_str())
        .bind(to_json(node)?)
        .execute(&self.pool)
        .answer()
        .await?;
        Ok(())
    }

    async fn remove_node(&self, id: &NodeId) -> Result<()> {
        self.run("delete from ygg_nodes where id = $1", id.as_str())
            .await
    }

    async fn nodes(&self) -> Result<Vec<NodeMeta>> {
        self.docs("select doc::text from ygg_nodes order by id")
            .await
    }

    async fn put_hold(&self, hold: Hold) -> Result<()> {
        sqlx::query(
            "insert into ygg_holds (id, names, owner, created, doc) \
             values ($1, $2, $3, $4, $5::json) \
             on conflict (id) do update set names = excluded.names, owner = excluded.owner, \
             created = excluded.created, doc = excluded.doc",
        )
        .bind(&hold.id)
        .bind(plain(hold.names()))
        .bind(no_nul(&hold.owner))
        .bind(hold.created)
        .bind(to_json(&hold)?)
        .execute(&self.pool)
        .answer()
        .await?;
        Ok(())
    }

    async fn get_hold(&self, id: &str) -> Result<Option<Hold>> {
        self.doc("select doc::text from ygg_holds where id = $1", id)
            .await
    }

    async fn list_holds(&self) -> Result<Vec<Hold>> {
        let mut holds: Vec<Hold> = self.docs("select doc::text from ygg_holds").await?;
        holds.sort_by(Hold::by_age);
        Ok(holds)
    }

    async fn hold_ids(&self, owners: Option<&[String]>) -> Result<Vec<String>> {
        let rows: Vec<(String, Option<DateTime<Utc>>)> = sqlx::query_as(
            "select id, created from ygg_holds \
             where $1::text[] is null or owner is null or owner = any($1)",
        )
        .bind(owners.map(|o| plain(o.iter().cloned())))
        .fetch_all(&self.pool)
        .answer()
        .await?;
        let mut ids = Vec::new();
        for (id, created) in rows {
            let created = match created {
                Some(created) => Some(created),
                // From before the column: the item itself tells it.
                None => {
                    let hold = self.get_hold(&id).await?;
                    let mine = |h: &Hold| owners.is_none_or(|o| o.contains(&h.owner));
                    hold.filter(mine).map(|h| h.created)
                }
            };
            ids.extend(created.map(|created| (created, id)));
        }
        ids.sort();
        Ok(ids.into_iter().map(|(_, id)| id).collect())
    }

    async fn holds_about(&self, names: &[String]) -> Result<Vec<Hold>> {
        let sql = "select doc::text from ygg_holds where names && $1 or names is null";
        let mut holds: Vec<Hold> = self.docs_about(sql, names).await?;
        holds.retain(|h| has_one(&h.names(), names));
        holds.sort_by(Hold::by_age);
        Ok(holds)
    }

    async fn remove_hold(&self, id: &str) -> Result<()> {
        self.run("delete from ygg_holds where id = $1", id).await
    }

    async fn put_pr(&self, record: &PrRecord) -> Result<()> {
        let pending = match record.state {
            PrState::Open => true,
            PrState::Merged => !record.applied,
            PrState::Closed => false,
        };
        sqlx::query(
            "insert into ygg_prs (id, pending, names, doc) values ($1, $2, $3, $4::json) \
             on conflict (id) do update set \
             pending = excluded.pending, names = excluded.names, doc = excluded.doc",
        )
        .bind(&record.id)
        .bind(pending)
        .bind(plain(record.names()))
        .bind(to_json(record)?)
        .execute(&self.pool)
        .answer()
        .await?;
        Ok(())
    }

    async fn get_pr(&self, id: &str) -> Result<Option<PrRecord>> {
        self.doc("select doc::text from ygg_prs where id = $1", id)
            .await
    }

    async fn list_prs(&self, pending: bool) -> Result<Vec<PrRecord>> {
        let mut prs: Vec<PrRecord> = self
            .docs(if pending {
                "select doc::text from ygg_prs where pending"
            } else {
                "select doc::text from ygg_prs"
            })
            .await?;
        prs.sort_by(PrRecord::by_age);
        Ok(prs)
    }

    async fn prs_about(&self, names: &[String]) -> Result<Vec<PrRecord>> {
        let sql = "select doc::text from ygg_prs where names && $1 or names is null";
        let mut prs: Vec<PrRecord> = self.docs_about(sql, names).await?;
        prs.retain(|r| has_one(&r.names(), names));
        prs.sort_by(PrRecord::by_age);
        Ok(prs)
    }

    async fn audit(&self, entry: AuditEntry) -> Result<()> {
        sqlx::query(
            "insert into ygg_audit (id, at, actor, action, target, detail) \
             values ($1, $2, $3, $4, $5, $6::json)",
        )
        .bind(no_nul(&entry.id))
        .bind(entry.at)
        .bind(no_nul(&entry.actor))
        .bind(no_nul(&entry.action))
        .bind(no_nul(&entry.target))
        .bind(to_json(&entry.detail)?)
        .execute(&self.pool)
        .answer()
        .await?;
        Ok(())
    }

    async fn drop_reads_before(&self, before: DateTime<Utc>) -> Result<u64> {
        let mut dropped = 0;
        loop {
            // In small steps: after a long time there can be millions of them.
            let done = sqlx::query(
                "delete from ygg_audit where seq in (\
                   select seq from ygg_audit where at < $1 and action like 'read.%' \
                   order by at limit 10000)",
            )
            .bind(before)
            .execute(&self.pool)
            .answer()
            .await?;
            dropped += done.rows_affected();
            if done.rows_affected() == 0 {
                return Ok(dropped);
            }
        }
    }

    async fn audit_query(&self, query: &AuditQuery) -> Result<Vec<AuditEntry>> {
        let mut q: QueryBuilder<Postgres> = QueryBuilder::new(
            "select id, at, actor, action, target, detail::text from ygg_audit where true",
        );
        if let Some(actor) = &query.actor {
            q.push(" and actor = ").push_bind(no_nul(actor));
        }
        if let Some(action) = &query.action {
            q.push(" and starts_with(action, ")
                .push_bind(no_nul(action))
                .push(")");
        }
        if let Some(target) = &query.target {
            q.push(" and target = ").push_bind(no_nul(target));
        }
        if let Some(since) = query.since {
            q.push(" and at >= ").push_bind(since);
        }
        q.push(" order by seq desc limit ")
            .push_bind(limit(query.limit.unwrap_or(100)));
        // A plan for each question: a rare action needs another way than a common one.
        let rows: Vec<(String, DateTime<Utc>, String, String, String, String)> = q
            .build_query_as()
            .persistent(false)
            .fetch_all(&self.pool)
            .answer()
            .await?;
        rows.into_iter()
            .map(|(id, at, actor, action, target, detail)| {
                Ok(AuditEntry {
                    id,
                    at,
                    actor,
                    action,
                    target,
                    detail: from_json(&detail)?,
                })
            })
            .collect()
    }

    async fn kv_get(&self, ns: &str, key: &str) -> Result<Option<serde_json::Value>> {
        let value: Option<String> =
            sqlx::query_scalar("select value::text from ygg_kv where ns = $1 and key = $2")
                .bind(ns)
                .bind(key)
                .fetch_optional(&self.pool)
                .answer()
                .await?;
        value.map(|v| from_json(&v)).transpose()
    }

    async fn kv_put(&self, ns: &str, key: &str, value: serde_json::Value) -> Result<()> {
        sqlx::query(
            "insert into ygg_kv (ns, key, value) values ($1, $2, $3::json) \
             on conflict (ns, key) do update set value = excluded.value",
        )
        .bind(ns)
        .bind(key)
        .bind(to_json(&value)?)
        .execute(&self.pool)
        .answer()
        .await?;
        Ok(())
    }

    async fn kv_delete(&self, ns: &str, key: &str) -> Result<()> {
        sqlx::query("delete from ygg_kv where ns = $1 and key = $2")
            .bind(ns)
            .bind(key)
            .execute(&self.pool)
            .answer()
            .await?;
        Ok(())
    }

    async fn kv_list(&self, ns: &str) -> Result<Vec<(String, serde_json::Value)>> {
        let rows: Vec<(String, String)> =
            sqlx::query_as("select key, value::text from ygg_kv where ns = $1 order by key")
                .bind(ns)
                .fetch_all(&self.pool)
                .answer()
                .await?;
        rows.into_iter()
            .map(|(key, value)| Ok((key, from_json(&value)?)))
            .collect()
    }

    async fn incr(&self, key: &str, by: u64, ttl: Duration) -> Result<u64> {
        let now = self.clock.now();
        let by = i64::try_from(by).map_err(|_| Error::invalid("the counter step is too large"))?;
        let (total, fresh): (i64, bool) = sqlx::query_as(
            "insert into ygg_counters as c (key, value, expires) values ($1, $2, $4) \
             on conflict (key) do update set \
               value = excluded.value + case when c.expires > $3 then c.value else 0 end, \
               expires = case when c.expires > $3 then c.expires else excluded.expires end \
             returning value, value = $2",
        )
        .bind(key)
        .bind(by)
        .bind(now)
        .bind(deadline(now, ttl))
        .fetch_one(&self.pool)
        .answer()
        .await?;
        // A new count is a good moment to clean up: it happens once per key and `ttl`.
        if fresh {
            self.drop_old_counters(now).await;
        }
        Ok(total.unsigned_abs())
    }

    async fn try_lease(&self, name: &str, holder: &str, ttl: Duration) -> Result<bool> {
        let now = self.clock.now();
        let got: Option<bool> = sqlx::query_scalar(
            "insert into ygg_leases as l (name, holder, expires) values ($1, $2, $3) \
             on conflict (name) do update set holder = excluded.holder, expires = excluded.expires \
             where l.holder = excluded.holder or l.expires <= $4 \
             returning true",
        )
        .bind(name)
        .bind(holder)
        .bind(deadline(now, ttl))
        .bind(now)
        .fetch_optional(&self.pool)
        .answer()
        .await?;
        Ok(got.is_some())
    }
}
