#!/usr/bin/env bash
# Real servers for the adapter tests, in Docker: PostgreSQL with PGroonga and
# pgvector, a Gitea (or Forgejo) server, and the NATS server program.
#
#   scripts/test-servers.sh start
#   set -a; . target/test-servers/env; set +a
#   cargo test --workspace
#   scripts/test-servers.sh stop
#
# Without these servers the adapter tests print "skipped" and pass. With
# YGG_REQUIRE_INTEGRATION=1 a missing server is a failure.
#
# FORGE_IMAGE picks another forge, for example
#   FORGE_IMAGE=codeberg.org/forgejo/forgejo:15-rootless scripts/test-servers.sh start
set -euo pipefail
cd "$(dirname "$0")/.."

forge_image="${FORGE_IMAGE:-gitea/gitea:1.27.3-rootless}"
postgres_port="${YGG_TEST_POSTGRES_PORT:-55432}"
forge_port="${YGG_TEST_FORGE_PORT:-53000}"
dir=target/test-servers

stop() {
  docker rm -f -v ygg-test-postgres ygg-test-forge >/dev/null 2>&1 || true
  rm -rf "$dir"
}

# Try a command once a second, for two minutes.
wait_for() {
  local what="$1"; shift
  for _ in $(seq 1 120); do
    if "$@" >/dev/null 2>&1; then echo "$what is ready"; return; fi
    sleep 1
  done
  echo "$what did not start" >&2
  docker logs --tail 50 "$what" >&2 || true
  exit 1
}

# A registry can be down for a moment.
again() {
  for pause in 5 15 30 60; do
    if "$@"; then return; fi
    echo "'$*' did not work, once more in $pause seconds" >&2
    sleep "$pause"
  done
  "$@"
}

start() {
  stop
  mkdir -p "$dir"

  again docker build -q -t yggdrasil-postgres deploy/postgres
  again docker pull -q "$forge_image"
  again docker pull -q nats:2-alpine
  # No password: the server listens on this machine only and holds test data.
  docker run -d --name ygg-test-postgres -p "127.0.0.1:$postgres_port:5432" \
    -e POSTGRES_HOST_AUTH_METHOD=trust -e POSTGRES_DB=ygg_test yggdrasil-postgres >/dev/null

  docker run -d --name ygg-test-forge -p "127.0.0.1:$forge_port:3000" \
    -e GITEA__security__INSTALL_LOCK=true -e GITEA__database__DB_TYPE=sqlite3 \
    -e GITEA__server__ROOT_URL="http://127.0.0.1:$forge_port/" \
    -e GITEA__service__DISABLE_REGISTRATION=true -e GITEA__repository__DEFAULT_BRANCH=main \
    "$forge_image" >/dev/null

  # The queue tests start and stop their own servers, so they need the program.
  local nats
  nats="$(docker create nats:2-alpine)"
  docker cp -q "$nats:/usr/local/bin/nats-server" "$dir/nats-server"
  docker rm "$nats" >/dev/null
  "$dir/nats-server" --version

  # -h: the real server, not the one that only runs the first setup.
  wait_for ygg-test-postgres docker exec ygg-test-postgres pg_isready -h 127.0.0.1 -U postgres -d ygg_test
  wait_for ygg-test-forge curl -fsS "http://127.0.0.1:$forge_port/api/healthz"

  local token
  docker exec ygg-test-forge gitea admin user create --admin --username ygg-test --random-password \
    --email ygg-test@example.com --must-change-password=false >/dev/null
  token="$(docker exec ygg-test-forge gitea admin user generate-access-token --username ygg-test \
    --token-name tests --scopes all --raw | tail -n 1 | tr -d '\r')"

  cat > "$dir/env" <<ENV
YGG_TEST_POSTGRES_URL=postgres://postgres@127.0.0.1:$postgres_port/ygg_test
YGG_TEST_NATS_SERVER=$PWD/$dir/nats-server
YGG_TEST_GITEA_URL=http://127.0.0.1:$forge_port
YGG_TEST_GITEA_OWNER=ygg-test
YGG_TEST_GITEA_TOKEN=$token
ENV
  echo "The variables for the tests are in $dir/env"
}

case "${1:-}" in
  start) start ;;
  stop) stop ;;
  *) sed -n '2,15p' "$0" | sed 's/^# \{0,1\}//'; exit 2 ;;
esac
