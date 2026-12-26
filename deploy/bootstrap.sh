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
add YGG_GITEA_PORT 3000
add YGG_PORT 7878
YGG_GITEA_PASSWORD=
load() { set -a; . ./.env; set +a; }
load

# docker makes a folder when a mounted file is missing, so the file comes first.
mkdir -p local/packages
[ -f local/config.yaml ] || cp config.template.yaml local/config.yaml
# Your keys and signing secrets. docker compose reads this file, not the container.
(umask 077 && touch local/secrets.env)
chmod 600 .env local/secrets.env

say "Images (the first build takes several minutes)"
docker compose build

say "PostgreSQL, NATS and Gitea"
docker compose up -d --wait postgres nats gitea

say "Git repository and service account"
gitea_url="http://127.0.0.1:${YGG_GITEA_PORT}/api/v1"
# The password goes to curl on standard input: it never shows in the process list.
as_service() { printf 'user = "yggdrasil:%s"\n' "$YGG_GITEA_PASSWORD" | curl -sS --config - "$@"; }
signed_in() { [ "$(as_service -o /dev/null -w '%{http_code}' "$gitea_url/user")" = 200 ]; }
# Gitea makes the password: an argument would show in the process list. It prints
# it only once, so the text goes into a file at once: a run that was stopped can
# go on from there.
made=local/gitea-user.txt
use_made() { YGG_GITEA_PASSWORD="$(tr -d '\r' < "$made" | sed -n "s/^generated random password is '\([A-Za-z0-9]*\)'$/\1/p")"; }
if ! signed_in; then
  [ ! -f "$made" ] || use_made
  if ! signed_in; then
    users="$(docker compose exec -T gitea gitea admin user list)"
    if grep -q '^[0-9]* *yggdrasil ' <<<"$users"; then
      cat >&2 <<'HELP'
Gitea has the user yggdrasil, but does not accept the password in deploy/.env.
Give this user a new password:
  1. Think of a long password of letters and digits.
  2. In the folder deploy:
     docker compose exec gitea gitea admin user change-password --username yggdrasil --must-change-password=false --password '<password>'
  3. Put it into deploy/.env, in place of the old line: YGG_GITEA_PASSWORD=<password>
  4. Run ./bootstrap.sh again.
HELP
      exit 1
    fi
    (umask 077 && docker compose exec -T gitea gitea admin user create --username yggdrasil \
      --random-password --random-password-length 40 --email yggdrasil@example.com \
      --must-change-password=false > "$made")
    use_made
    signed_in || { echo "Gitea made the user yggdrasil, but does not accept its password" >&2; exit 1; }
  fi
  (umask 077 && sed '/^YGG_GITEA_PASSWORD=/d' .env > .env.new && printf 'YGG_GITEA_PASSWORD=%s\n' "$YGG_GITEA_PASSWORD" >> .env.new)
  mv .env.new .env
  load
fi
rm -f "$made"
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
sed -e "s/__ADMIN_TOKEN_SHA256__/$hash/" -e "s/__PORT__/$YGG_PORT/" \
  -e "s/__PIPELINE_SECONDS__/$pipeline_seconds/" local/config.yaml > local/config.yaml.new
mv local/config.yaml.new local/config.yaml
# The server runs as another user. The file holds no secret, only a hash.
chmod 755 local local/packages
chmod 644 local/config.yaml
docker compose run --rm -T --no-deps yggd check --config /etc/yggd/config.yaml

repo="$(as_service --fail "$gitea_url/repos/yggdrasil/memory")"
if grep -q '"empty":true' <<<"$repo"; then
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
