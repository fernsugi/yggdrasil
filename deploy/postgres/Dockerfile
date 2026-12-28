# PostgreSQL with PGroonga (word search in every language) and pgvector
# (search by meaning).
#
# Licenses: PostgreSQL, pgvector and PGroonga use the PostgreSQL License.
# PGroonga needs the Groonga library, which is LGPL-2.1. It runs only inside
# the database server; yggd does not link to it. To leave it out, do this
# before the first start: use the image pgvector/pgvector, take the `command`
# of postgres out of compose.yaml, and set `word_search: trgm` in the yggd
# config.
ARG PG_MAJOR=17
FROM groonga/pgroonga:latest-debian-${PG_MAJOR}
ARG PG_MAJOR=17
RUN apt-get update \
    && apt-get install -y --no-install-recommends postgresql-${PG_MAJOR}-pgvector \
    && rm -rf /var/lib/apt/lists/*
