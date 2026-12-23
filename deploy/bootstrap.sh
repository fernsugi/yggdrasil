#!/usr/bin/env bash
# First start of the compose stack. It makes the secrets, the Git repository
# with its service account, the yggd config and the first commit, then starts
# the server. Run it again at any time: it keeps everything that exists.
#
#   ./bootstrap.sh [--organization NAME] [--pipeline-seconds N]
set -euo pipefail
cd "$(dirname "$0")"

organization="Acme"
pipeline_seconds=60
while [ $# -gt 0 ]; do
  case "$1" in
    --organization) organization="$2"; shift 2 ;;
    --pipeline-seconds) pipeline_seconds="$2"; shift 2 ;;
    *) sed -n '2,6p' "$0" | sed 's/^# \{0,1\}//'; exit 2 ;;
  esac
done

say() { printf '\n== %s\n' "$*"; }
random() { head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \n'; }

say "Secrets (deploy/.env, readable only by you)"
(umask 077 && touch .env)
add() { grep -q "^$1=" .env || printf '%s=%s\n' "$1" "$2" >> .env; }
add YGG_POSTGRES_PASSWORD "$(random)"
add YGG_NATS_TOKEN "$(random)"
add YGG_ADMIN_TOKEN "$(random)"
add YGG_GITEA_PASSWORD "$(random)"
add YGG_GITEA_PORT 3000
add YGG_PORT 7878
load() { set -a; . ./.env; set +a; }
load

# docker makes a folder when a mounted file is missing, so the file comes first.
mkdir -p local/packages
[ -f local/config.yaml ] || cp config.template.yaml local/config.yaml

say "Images (the first build takes several minutes)"
docker compose build

say "PostgreSQL, NATS and Gitea"
docker compose up -d --wait postgres nats gitea

say "Git repository and service account"
gitea_url="http://127.0.0.1:${YGG_GITEA_PORT}/api/v1"
# The password goes to curl on standard input: it never shows in the process list.
as_service() { printf 'user = "yggdrasil:%s"\n' "$YGG_GITEA_PASSWORD" | curl -sS --config - "$@"; }
if [ "$(as_service -o /dev/null -w '%{http_code}' "$gitea_url/user")" != 200 ]; then
  docker compose exec -T gitea gitea admin user create --username yggdrasil \
    --password "$YGG_GITEA_PASSWORD" --email yggdrasil@example.com --must-change-password=false
fi
if [ "$(as_service -o /dev/null -w '%{http_code}' "$gitea_url/repos/yggdrasil/memory")" != 200 ]; then
  as_service --fail -o /dev/null -H 'Content-Type: application/json' \
    -d '{"name":"memory","private":true,"auto_init":false,"default_branch":"main"}' "$gitea_url/user/repos"
fi
if ! grep -q '^YGG_GITEA_TOKEN=' .env; then
  token="$(docker compose exec -T gitea gitea admin user generate-access-token --username yggdrasil \
    --token-name "yggd-$(date +%s)" --scopes write:repository,write:issue --raw | tail -n 1 | tr -d '\r')"
  add YGG_GITEA_TOKEN "$token"
  load
fi

say "yggd config (deploy/local/config.yaml)"
hash="$(printf '%s' "$YGG_ADMIN_TOKEN" | docker run --rm -i yggd:local token-hash)"
sed -i.bak -e "s/__ADMIN_TOKEN_SHA256__/$hash/" -e "s/__PORT__/$YGG_PORT/" \
  -e "s/__PIPELINE_SECONDS__/$pipeline_seconds/" local/config.yaml
rm -f local/config.yaml.bak
# The server runs as another user. The file holds no secret, only a hash.
chmod 755 local local/packages
chmod 644 local/config.yaml
docker compose run --rm -T --no-deps yggd check --config /etc/yggd/config.yaml

if as_service --fail "$gitea_url/repos/yggdrasil/memory" | grep -q '"empty":true'; then
  say "First commit of the tree"
  docker compose run --rm -T --no-deps yggd init --config /etc/yggd/config.yaml --organization "$organization"
fi

say "yggd"
docker compose up -d --wait yggd

cat <<DONE

Yggdrasil runs.
  MCP address:  http://127.0.0.1:${YGG_PORT}/mcp
  Sign-in:      a bearer token. The first admin token is YGG_ADMIN_TOKEN in deploy/.env
  Pull requests: http://127.0.0.1:${YGG_GITEA_PORT}/yggdrasil/memory (user yggdrasil, YGG_GITEA_PASSWORD in deploy/.env)
  Next:         real models (docs/models.md), single sign-on and TLS (docs/operations.md)
DONE
