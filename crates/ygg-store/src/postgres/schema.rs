//! Tables, indexes, extensions and row-level security.
//!
//! [`prepare`] runs each time a store is opened. All of it happens in one
//! transaction that holds an advisory lock, so processes that start at the
//! same time wait for each other, and a failure leaves nothing half done.

use super::{PgConfig, WordSearch, db_err};
use sqlx::postgres::PgPool;
use sqlx::{AssertSqlSafe, Connection, PgConnection};
use std::time::{Duration, Instant};
use ygg_core::{Error, Result};

/// Lock for schema work. One for the whole database, because extensions are shared.
const SCHEMA_LOCK: i64 = 0x7967_6764_7261_7369;

/// Group role for direct readers of the database, for example a reporting tool.
pub(super) const READER_ROLE: &str = "ygg_reader";

/// How long a start may look for texts in the word index of PGroonga. It has
/// looked for the newest ones by then.
const LONGEST_LOOK: Duration = Duration::from_secs(3);

/// Longest vector that pgvector can store.
const MAX_DIM: usize = 16_000;
/// Longest vector that pgvector can put into an HNSW index.
const MAX_INDEXED_DIM: usize = 2_000;

/// One step of the schema. Never change a step that was released: add a new one.
struct Migration {
    version: i32,
    name: &'static str,
    /// The SQL. `{dim}` stands for the vector length.
    sql: &'static str,
}

/// All steps, in order. Versions count up from 1.
///
/// Text ids use the "C" collation, so their order is the byte order in every
/// database. Documents are `json` and not `jsonb`, because `jsonb` changes
/// some numbers and refuses the NUL character.
const MIGRATIONS: &[Migration] = &[
    Migration {
        version: 1,
        name: "tables",
        sql: r#"
create table ygg_meta (
    key text collate "C" primary key,
    value text not null
);
create table ygg_card_versions (
    hash text collate "C" primary key,
    card_id text collate "C" not null,
    content json not null,
    search_text text collate "C" not null,
    embedding vector({dim}) not null,
    state text not null check (state in ('staged', 'active', 'retired')),
    pr text,
    staged_at timestamptz not null
);
create index ygg_card_versions_card on ygg_card_versions (card_id);
create index ygg_card_versions_staged on ygg_card_versions (staged_at) where state = 'staged';
create table ygg_cards (
    id text collate "C" primary key,
    hash text collate "C" not null,
    node text collate "C" not null,
    status text not null,
    pointer json not null,
    deleted boolean not null,
    hidden boolean not null default false
);
create index ygg_cards_node on ygg_cards (node);
create table ygg_sources (
    key text collate "C" primary key,
    content_hash text collate "C" not null,
    has_text boolean not null,
    doc json not null
);
create index ygg_sources_hash on ygg_sources (content_hash, key) where has_text;
create table ygg_nodes (
    id text collate "C" primary key,
    doc json not null
);
create table ygg_holds (
    id text collate "C" primary key,
    doc json not null
);
create table ygg_prs (
    id text collate "C" primary key,
    pending boolean not null,
    doc json not null
);
create index ygg_prs_pending on ygg_prs (id) where pending;
create table ygg_audit (
    seq bigint generated always as identity primary key,
    id text not null,
    at timestamptz not null,
    actor text collate "C" not null,
    action text collate "C" not null,
    target text collate "C" not null,
    detail json not null
);
create index ygg_audit_at on ygg_audit (at);
create index ygg_audit_actor on ygg_audit using hash (actor);
create index ygg_audit_target on ygg_audit using hash (target);
create table ygg_kv (
    ns text collate "C" not null,
    key text collate "C" not null,
    value json not null,
    primary key (ns, key)
);
create table ygg_counters (
    key text collate "C" primary key,
    value bigint not null,
    expires timestamptz not null
);
create index ygg_counters_expires on ygg_counters (expires);
create table ygg_leases (
    name text collate "C" primary key,
    holder text not null,
    expires timestamptz not null
);
"#,
    },
    Migration {
        version: 2,
        name: "audit log is append-only",
        sql: r#"
create function ygg_audit_append_only() returns trigger language plpgsql as $$
begin
    raise exception 'the audit log is append-only';
end $$;
create trigger ygg_audit_append_only before update or delete or truncate on ygg_audit
    for each statement execute function ygg_audit_append_only();
"#,
    },
    Migration {
        version: 3,
        name: "row-level security",
        // The owner of the tables is not limited by this. Everyone else sees
        // nothing, also after a grant, until a policy allows it.
        sql: r#"
alter table ygg_card_versions enable row level security;
alter table ygg_cards enable row level security;
alter table ygg_sources enable row level security;
alter table ygg_nodes enable row level security;
alter table ygg_holds enable row level security;
alter table ygg_prs enable row level security;
alter table ygg_audit enable row level security;
alter table ygg_kv enable row level security;
alter table ygg_counters enable row level security;
alter table ygg_leases enable row level security;
"#,
    },
    Migration {
        version: 4,
        name: "find the cards that a card replaced",
        sql: r#"
create index ygg_cards_superseded_by on ygg_cards ((pointer ->> 'superseded_by'))
    where pointer ->> 'superseded_by' is not null;
"#,
    },
    Migration {
        version: 5,
        name: "old entries about reads can go",
        // They say who asked what. The policy says how long that is kept.
        sql: r#"
create or replace function ygg_audit_append_only() returns trigger language plpgsql as $$
begin
    if tg_level = 'ROW' then
        if old.action like 'read.%' then
            return old;
        end if;
    end if;
    raise exception 'the audit log is append-only';
end $$;
drop trigger ygg_audit_append_only on ygg_audit;
create trigger ygg_audit_append_only before update or truncate on ygg_audit
    for each statement execute function ygg_audit_append_only();
create trigger ygg_audit_no_delete before delete on ygg_audit
    for each row execute function ygg_audit_append_only();
create index ygg_audit_reads on ygg_audit (at) where action like 'read.%';
"#,
    },
    Migration {
        version: 6,
        name: "find what has to do with a card or an event",
        // Held items have long texts, but there are not many. Records are kept
        // for ever, so they need an index. A row from before this step has no
        // names until it is written again.
        sql: r#"
alter table ygg_holds add column names text[] collate "C";
alter table ygg_prs add column names text[] collate "C";
create index ygg_prs_names on ygg_prs using gin (names) with (fastupdate = off);
create index ygg_prs_no_names on ygg_prs (id) where names is null;
"#,
    },
    Migration {
        version: 7,
        name: "find the newest entries about an action",
        // Without it, a rare action means a look at the whole audit log.
        sql: r#"
create index ygg_audit_action on ygg_audit (action, seq);
"#,
    },
    Migration {
        version: 8,
        name: "list held items without their texts",
        // A row from before this step has none of the two until it is written
        // again.
        sql: r#"
alter table ygg_holds
    add column owner text collate "C",
    add column created timestamptz;
"#,
    },
    Migration {
        version: 9,
        name: "a text can wait for its vector",
        sql: r#"
alter table ygg_card_versions alter column embedding drop not null;
"#,
    },
    Migration {
        version: 10,
        name: "find the hidden cards",
        // Each search leaves them out. They are few, and the cards are many.
        sql: r#"
create index ygg_cards_hidden on ygg_cards (id) where hidden;
"#,
    },
];

/// Is there a text?
pub(super) const HAS_VERSIONS: &str = "select exists (select 1 from ygg_card_versions)";

/// What the reader role may see: the text of merged cards that are not
/// hidden, not deleted and not quarantined. The policy on the versions reads
/// `ygg_cards` as the reader, so the policy on the cards also counts there.
const READER_SQL: &str = r#"
drop policy if exists ygg_reader_cards on ygg_cards;
drop policy if exists ygg_reader_versions on ygg_card_versions;
create policy ygg_reader_cards on ygg_cards for select to ygg_reader
    using (not hidden and not deleted and status <> 'quarantined');
create policy ygg_reader_versions on ygg_card_versions for select to ygg_reader
    using (state = 'active' and exists (
        select 1 from ygg_cards c
        where c.id = ygg_card_versions.card_id and c.hash = ygg_card_versions.hash
          and not c.hidden and not c.deleted and c.status <> 'quarantined'));
grant select on ygg_cards, ygg_card_versions to ygg_reader;
"#;

/// What [`prepare`] found and decided.
pub(super) struct Prepared {
    /// The search path for every connection of the pool.
    pub search_path: String,
    /// The word search in use. Never `Auto`.
    pub words: WordSearch,
}

/// Check that this store can hold vectors of a length.
pub fn check_vector_length(dim: usize) -> Result<()> {
    if (1..=MAX_DIM).contains(&dim) {
        return Ok(());
    }
    Err(Error::invalid(format!(
        "vector length {dim} is not possible: PostgreSQL can store 1 to {MAX_DIM}"
    )))
}

/// Bring the schema up to date and check that this store fits to it.
pub(super) async fn prepare(
    conn: &mut PgConnection,
    config: &PgConfig,
    dim: usize,
) -> Result<Prepared> {
    check_vector_length(dim)?;
    // Each statement must see what the last holder of the lock committed.
    sqlx::query(
        "select set_config('default_transaction_isolation', 'read committed', false), \
                set_config('client_min_messages', 'warning', false), \
                set_config('lock_timeout', '120s', false)",
    )
    .execute(&mut *conn)
    .await
    .map_err(db_err)?;
    // An index can take long to build. Limits of the server or the role are for
    // normal statements. `transaction_timeout` is new in PostgreSQL 17.
    sqlx::query(
        "select set_config(name, '0', false) from pg_settings \
         where name in ('statement_timeout', 'transaction_timeout')",
    )
    .execute(&mut *conn)
    .await
    .map_err(db_err)?;
    let mut tx = conn.begin().await.map_err(db_err)?;
    sqlx::query("select pg_advisory_xact_lock($1)")
        .bind(SCHEMA_LOCK)
        .execute(&mut *tx)
        .await
        .map_err(|e| step_err("wait for another process that prepares the database", e))?;

    let encoding: String = scalar(&mut tx, "select current_setting('server_encoding')").await?;
    if encoding != "UTF8" {
        return Err(Error::invalid(format!(
            "the database uses the encoding {encoding}. Yggdrasil needs UTF8 to hold every language"
        )));
    }

    // Extensions go into the default schema of the connection, not into ours,
    // because other users of the database share them.
    extension(&mut tx, "vector").await.map_err(|e| {
        step_err(
            "the store needs the pgvector extension (install pgvector 0.5 or newer, then run \
             CREATE EXTENSION vector as a superuser)",
            e,
        )
    })?;
    let words = choose_words(&mut tx, config.word_search).await?;

    let schema = match config.schema.as_deref() {
        Some(name) => {
            let quoted: String = sqlx::query_scalar("select quote_ident($1)")
                .bind(name)
                .fetch_one(&mut *tx)
                .await
                .map_err(db_err)?;
            let exists: bool =
                sqlx::query_scalar("select exists (select 1 from pg_namespace where nspname = $1)")
                    .bind(name)
                    .fetch_one(&mut *tx)
                    .await
                    .map_err(db_err)?;
            if !exists {
                run(&mut tx, format!("create schema {quoted}"))
                    .await
                    .map_err(|e| step_err(&format!("create the schema {quoted}"), e))?;
            }
            quoted
        }
        None => scalar::<Option<String>>(&mut tx, "select quote_ident(current_schema())")
            .await?
            .ok_or_else(|| {
                Error::invalid(
                    "the database connection has no default schema: set `schema` in the store config",
                )
            })?,
    };
    let mut path = vec![schema.clone()];
    let ext_schemas: Vec<String> = sqlx::query_scalar(
        "select distinct quote_ident(n.nspname) from pg_extension e \
         join pg_namespace n on n.oid = e.extnamespace \
         where e.extname in ('vector', 'pg_trgm', 'pgroonga') order by 1",
    )
    .fetch_all(&mut *tx)
    .await
    .map_err(db_err)?;
    path.extend(ext_schemas.into_iter().filter(|s| *s != schema));
    let search_path = path.join(", ");
    sqlx::query("select set_config('search_path', $1, true)")
        .bind(&search_path)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

    migrate(&mut tx, &schema, dim).await?;
    let dim = check_dim(&mut tx, &schema, dim, config.any_length).await?;
    // Without the owner role every read would be empty without an error.
    if scalar::<bool>(&mut tx, "select row_security_active('ygg_card_versions')").await? {
        return Err(Error::invalid(format!(
            "the database user is not the owner of the tables in schema {schema}, so row-level \
             security would hide all cards. Connect as the owner"
        )));
    }
    if words == WordSearch::Pgroonga {
        close_pgroonga(&mut tx).await?;
    }
    indexes(&mut tx, words, dim).await?;
    reader_role(&mut tx, &schema).await?;
    tx.commit().await.map_err(db_err)?;
    Ok(Prepared { search_path, words })
}

/// Run the steps that this schema does not have yet.
async fn migrate(conn: &mut PgConnection, schema: &str, dim: usize) -> Result<()> {
    run(
        conn,
        "create table if not exists ygg_migrations (version integer primary key, \
         name text not null, applied_at timestamptz not null default now())",
    )
    .await
    .map_err(|e| step_err(&format!("create tables in schema {schema}"), e))?;
    let done: i32 = scalar(conn, "select coalesce(max(version), 0) from ygg_migrations").await?;
    let newest = MIGRATIONS.last().map_or(0, |m| m.version);
    if done > newest {
        return Err(Error::invalid(format!(
            "the tables in schema {schema} are from a newer Yggdrasil (schema version {done}, this \
             program knows {newest}). Use the newer program"
        )));
    }
    for m in MIGRATIONS.iter().filter(|m| m.version > done) {
        run(conn, m.sql.replace("{dim}", &dim.to_string()))
            .await
            .map_err(|e| step_err(&format!("migration {} ({})", m.version, m.name), e))?;
        sqlx::query("insert into ygg_migrations (version, name) values ($1, $2)")
            .bind(m.version)
            .bind(m.name)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?;
        tracing::info!(
            schema,
            version = m.version,
            name = m.name,
            "database migrated"
        );
    }
    Ok(())
}

/// Record the vector length on the first start and compare it on every other.
/// Gives the length that the store has. While there is no text, that is `dim`.
async fn check_dim(
    conn: &mut PgConnection,
    schema: &str,
    dim: usize,
    any_length: bool,
) -> Result<usize> {
    sqlx::query("insert into ygg_meta (key, value) values ('dim', $1) on conflict do nothing")
        .bind(dim.to_string())
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
    let stored: String = scalar(conn, "select value from ygg_meta where key = 'dim'").await?;
    if stored == dim.to_string() {
        return Ok(dim);
    }
    if !scalar::<bool>(conn, HAS_VERSIONS).await? {
        new_column(conn, dim).await?;
        return Ok(dim);
    }
    if any_length {
        return stored.parse().map_err(Error::internal);
    }
    Err(Error::invalid(format!(
        "the store in schema {schema} holds vectors of length {stored}, but the embedding model \
         gives vectors of length {dim}. Use the embedding model that made them, or forget them"
    )))
}

/// Take all vectors away, and make place for vectors of this length.
///
/// The new column is empty without a write to any row, so this is quick also in
/// a large store. The indexes of the old one go with it.
async fn new_column(conn: &mut PgConnection, dim: usize) -> Result<()> {
    let sql = format!(
        "alter table ygg_card_versions drop column embedding; \
         alter table ygg_card_versions add column embedding vector({dim}); \
         update ygg_meta set value = '{dim}' where key = 'dim'"
    );
    run(conn, sql)
        .await
        .map_err(|e| step_err("make a new column for the vectors", e))
}

/// Take all vectors away. From now on they have this length.
pub(super) async fn forget_vectors(pool: &PgPool, words: WordSearch, dim: usize) -> Result<()> {
    let mut tx = pool.begin().await.map_err(db_err)?;
    // An index of many texts can take longer than a normal statement may.
    run(&mut tx, "set local statement_timeout = 0")
        .await
        .map_err(db_err)?;
    sqlx::query("select pg_advisory_xact_lock($1)")
        .bind(SCHEMA_LOCK)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
    new_column(&mut tx, dim).await?;
    indexes(&mut tx, words, dim).await?;
    tx.commit().await.map_err(db_err)
}

/// Keep the text in the PGroonga index private. PGroonga has its own copy of
/// the text, and `pgroonga_command` reads it without a look at table rights or
/// row-level security. By default every database user may call it. This takes
/// the right from the public. The store does not need the function.
async fn close_pgroonga(conn: &mut PgConnection) -> Result<()> {
    let open = "select p.oid::regprocedure::text from pg_proc p \
                join pg_depend d on d.classid = 'pg_proc'::regclass and d.objid = p.oid \
                join pg_extension e on d.refclassid = 'pg_extension'::regclass and d.refobjid = e.oid \
                where e.extname = 'pgroonga' and p.proname = 'pgroonga_command' \
                and has_function_privilege('public', p.oid, 'execute')";
    let functions: Vec<String> = sqlx::query_scalar(open)
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
    if functions.is_empty() {
        return Ok(());
    }
    let sql = format!(
        "revoke execute on function {} from public",
        functions.join(", ")
    );
    // Only the owner of the extension can do it. For others the server gives a
    // warning or an error, so look again after it.
    let mut save = conn.begin().await.map_err(db_err)?;
    match run(&mut save, sql.clone()).await {
        Ok(()) => save.commit().await.map_err(db_err)?,
        Err(_) => save.rollback().await.map_err(db_err)?,
    }
    let left: Vec<String> = sqlx::query_scalar(open)
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
    if left.is_empty() {
        tracing::info!("the public can no longer call pgroonga_command: it reads all card text");
    } else {
        tracing::warn!(
            "every user of this database can read all card text, also staged and hidden text, \
             with pgroonga_command. As the owner of the PGroonga extension, run: {sql}"
        );
    }
    Ok(())
}

const PGROONGA_INDEX: &str = "ygg_card_versions_pgroonga";

/// Make the search indexes that are missing. One without the options of today is
/// from an earlier version: it is made again, once. A look first keeps a normal
/// start free of table locks.
async fn indexes(conn: &mut PgConnection, words: WordSearch, dim: usize) -> Result<()> {
    let have: Vec<(String, Vec<String>)> = sqlx::query_as(
        "select c.relname::text, coalesce(c.reloptions, '{}') from pg_class c \
         join pg_namespace n on n.oid = c.relnamespace \
         where c.relkind = 'i' and n.nspname = current_schema()",
    )
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;
    // Name, method with its column, and the options that the search needs.
    let mut want: Vec<(&str, &str, &[(&str, &str)])> = vec![
        (
            "ygg_card_versions_no_vector",
            "btree (hash) where embedding is null",
            &[],
        ),
        (
            "ygg_card_versions_zero_vector",
            "btree (hash) where vector_norm(embedding) = 0",
            &[],
        ),
    ];
    if dim <= MAX_INDEXED_DIM {
        want.push((
            "ygg_card_versions_meaning",
            "hnsw (embedding vector_cosine_ops) where state = 'active'",
            &[],
        ));
    } else {
        tracing::warn!(
            dim,
            "vectors longer than {MAX_INDEXED_DIM} cannot have an HNSW index: search by meaning \
             reads all cards"
        );
    }
    match words {
        // PGroonga serves `like` too. This index has each three characters in a
        // row, like that of pg_trgm, so it finds a word inside a longer one. A
        // normalizer would take the spaces away. Then ` hr ` would be in every
        // text with "through". The store folds the text itself.
        WordSearch::Pgroonga => want.push((
            PGROONGA_INDEX,
            "pgroonga (search_text)",
            &[
                (
                    "tokenizer",
                    r#"TokenNgram("n", 3, "unify_alphabet", false, "unify_symbol", false, "unify_digit", false)"#,
                ),
                ("normalizers", ""),
            ],
        )),
        WordSearch::Trgm => {
            if extension_ready(conn, "pg_trgm").await? {
                // A search uses the index many times. With `fastupdate` it reads
                // the list of all new texts each time.
                want.push((
                    "ygg_card_versions_trgm",
                    "gin (search_text gin_trgm_ops)",
                    &[("fastupdate", "off")],
                ));
            }
        }
        WordSearch::Auto => return Err(Error::internal("the word search was not chosen")),
    }
    for (name, using, options) in want {
        let made = have.iter().any(|(index, set)| {
            index == name
                && options
                    .iter()
                    .all(|(key, value)| set.contains(&format!("{key}={value}")))
        });
        // The other indexes are in the write-ahead log.
        if made && (name != PGROONGA_INDEX || knows_the_texts(conn).await?) {
            continue;
        }
        tracing::info!("make the index {name}: in a large store this takes minutes");
        let mut sql = format!(
            "drop index if exists {name}; create index {name} on ygg_card_versions using {using}"
        );
        if !options.is_empty() {
            let options: Vec<String> = options
                .iter()
                .map(|(key, value)| format!("{key} = '{value}'"))
                .collect();
            sql += &format!(" with ({})", options.join(", "));
        }
        run(conn, sql)
            .await
            .map_err(|e| step_err(&format!("make the index {name}"), e))?;
    }
    Ok(())
}

/// Does the word index of PGroonga know the texts of the cards? PGroonga keeps it
/// in files of its own, which are not in the write-ahead log. So after a crash, a
/// restore or a failover it can be broken, or have none of the newer texts. A
/// search would miss these cards without a word. This looks for the texts of the
/// newest cards, whose ids start with the day, and for some others through the
/// index.
async fn knows_the_texts(conn: &mut PgConnection) -> Result<bool> {
    let some = "(select hash, left(search_text, 64) from ygg_card_versions \
                  where state = 'active' order by card_id desc limit 30) \
                union all \
                (select hash, left(search_text, 64) from ygg_card_versions \
                  where hash > (select 'sha256:' || md5(random()::text)) order by hash limit 70)";
    let texts: Vec<(String, String)> = sqlx::query_as(some)
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
    let started = Instant::now();
    // A broken index gives an error. It must not end the work on the schema.
    let mut save = conn.begin().await.map_err(db_err)?;
    run(&mut save, "set local enable_seqscan = off")
        .await
        .map_err(db_err)?;
    let mut problem = None;
    for (hash, start) in texts {
        // The text has no wildcards of `like`: they are not letters. Another
        // process can delete it at any time. Then the index is right.
        let found: std::result::Result<bool, sqlx::Error> = sqlx::query_scalar(
            "select exists (select 1 from (select hash from ygg_card_versions \
             where search_text like '%' || $1 || '%' offset 0) found where hash = $2) \
             or not exists (select 1 from ygg_card_versions where hash = $2)",
        )
        .bind(start)
        .bind(&hash)
        .fetch_one(&mut *save)
        .await;
        problem = match found {
            Ok(true) => None,
            Ok(false) => Some(format!("it does not know the text {hash}")),
            Err(e) => Some(e.to_string()),
        };
        if problem.is_some() || started.elapsed() > LONGEST_LOOK {
            break;
        }
    }
    save.rollback().await.map_err(db_err)?;
    if let Some(problem) = &problem {
        tracing::warn!(
            "the index {PGROONGA_INDEX} is not whole, so it is made again: {problem}. A crash of \
             the database, a restore or a failover can do that"
        );
    }
    Ok(problem.is_none())
}

/// Choose the word search and install its extension.
async fn choose_words(conn: &mut PgConnection, wish: WordSearch) -> Result<WordSearch> {
    if wish != WordSearch::Trgm {
        match extension(conn, "pgroonga").await {
            Ok(()) => {
                tracing::info!("word search uses PGroonga");
                return Ok(WordSearch::Pgroonga);
            }
            Err(e) if wish == WordSearch::Pgroonga => {
                return Err(step_err(
                    "word_search: pgroonga needs the PGroonga extension",
                    e,
                ));
            }
            Err(e) => tracing::info!(reason = %e, "PGroonga cannot be used"),
        }
    }
    match extension(conn, "pg_trgm").await {
        Ok(()) => tracing::info!(
            "word search uses pg_trgm: terms of one or two characters, which means most \
             Chinese, Japanese, Korean and Thai searches, read all cards without an index"
        ),
        Err(e) if wish == WordSearch::Trgm => {
            return Err(step_err("word_search: trgm needs the pg_trgm extension", e));
        }
        Err(e) => tracing::warn!(
            reason = %e,
            "pg_trgm cannot be used: word search reads all cards without an index"
        ),
    }
    Ok(WordSearch::Trgm)
}

/// Install an extension when it is missing. A failure does not end the transaction.
async fn extension(conn: &mut PgConnection, name: &str) -> Result<(), sqlx::Error> {
    if extension_ready_raw(conn, name).await? {
        return Ok(());
    }
    let mut save = conn.begin().await?;
    match run(&mut save, format!("create extension if not exists {name}")).await {
        Ok(()) => save.commit().await,
        Err(e) => {
            save.rollback().await?;
            Err(e)
        }
    }
}

async fn extension_ready_raw(conn: &mut PgConnection, name: &str) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar("select exists (select 1 from pg_extension where extname = $1)")
        .bind(name)
        .fetch_one(conn)
        .await
}

async fn extension_ready(conn: &mut PgConnection, name: &str) -> Result<bool> {
    extension_ready_raw(conn, name).await.map_err(db_err)
}

/// Make the reader role when this user may, and give it its policies.
/// The store works without it, so a missing right is only logged.
async fn reader_role(conn: &mut PgConnection, schema: &str) -> Result<()> {
    let role_exists = "select exists (select 1 from pg_roles where rolname = 'ygg_reader')";
    if !scalar::<bool>(conn, role_exists).await? {
        // Roles belong to the whole server, so another database can win the race.
        let mut save = conn.begin().await.map_err(db_err)?;
        match run(&mut save, "create role ygg_reader nologin").await {
            Ok(()) => save.commit().await.map_err(db_err)?,
            Err(e) => {
                save.rollback().await.map_err(db_err)?;
                if !scalar::<bool>(conn, role_exists).await? {
                    tracing::warn!(
                        reason = %e,
                        "the role {READER_ROLE} for direct readers was not made. To use it, run \
                         CREATE ROLE {READER_ROLE} NOLOGIN as an administrator and restart"
                    );
                    return Ok(());
                }
            }
        }
    }
    let ready: bool = scalar(
        conn,
        "select count(*) = 2 from pg_policies where schemaname = current_schema() \
         and policyname in ('ygg_reader_cards', 'ygg_reader_versions')",
    )
    .await?;
    if !ready {
        run(
            conn,
            format!("{READER_SQL}grant usage on schema {schema} to {READER_ROLE};"),
        )
        .await
        .map_err(|e| step_err(&format!("give rights to the role {READER_ROLE}"), e))?;
    }
    Ok(())
}

/// Run SQL text from this file. Outside values must be quoted by the caller.
async fn run(conn: &mut PgConnection, sql: impl Into<String>) -> Result<(), sqlx::Error> {
    sqlx::raw_sql(AssertSqlSafe(sql.into()))
        .execute(conn)
        .await
        .map(|_| ())
}

async fn scalar<T>(conn: &mut PgConnection, sql: &'static str) -> Result<T>
where
    T: Send + Unpin + for<'r> sqlx::Decode<'r, sqlx::Postgres> + sqlx::Type<sqlx::Postgres>,
{
    sqlx::query_scalar(sql)
        .fetch_one(conn)
        .await
        .map_err(db_err)
}

/// Map an error of the setup. A right or an extension that is missing does not
/// come by waiting, so this is not the error of a server that is away.
fn step_err(what: &str, e: sqlx::Error) -> Error {
    let text = format!("{what}: {e}");
    let code = e.as_database_error().and_then(|d| d.code());
    match code.as_deref() {
        Some("42501") => Error::Denied(text),
        // The server does not have the extension: before version 16 it says
        // that a file is missing. 42 is all that is wrong with a statement.
        Some(c) if c.starts_with("42") || c.starts_with("0A") || c == "58P01" => {
            Error::Invalid(text)
        }
        _ => Error::External(text),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn migrations_count_up_from_one() {
        for (i, m) in MIGRATIONS.iter().enumerate() {
            assert_eq!(m.version as usize, i + 1, "{}", m.name);
        }
    }

    #[test]
    fn every_table_with_data_has_row_level_security() {
        let sql: String = MIGRATIONS.iter().map(|m| m.sql).collect();
        for table in sql.lines().filter_map(|l| {
            l.strip_prefix("create table ")
                .and_then(|l| l.split(' ').next())
        }) {
            if table != "ygg_meta" {
                let want = format!("alter table {table} enable row level security;");
                assert!(sql.contains(&want), "{table}");
            }
        }
    }
}
