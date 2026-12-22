#!/usr/bin/env bash
# Snapshot DB + upload journal, encrypt (AES-256-CBC, PBKDF2) and force-push as the single
# commit of the orphan `state` branch. History is intentionally not kept.
set -euo pipefail
set +x
: "${STATE_PASSPHRASE:?secret STATE_PASSPHRASE is required}"
: "${GITHUB_TOKEN:?}"; : "${GITHUB_REPOSITORY:?}"
BRANCH="${STATE_BRANCH:-state}"
URL="https://github.com/${GITHUB_REPOSITORY}.git"
AUTH="$(printf 'x-access-token:%s' "$GITHUB_TOKEN" | base64 -w0)"
echo "::add-mask::${AUTH}"

exec 9>/tmp/tg2bale_state.lock
flock -w 90 9 || { echo "state lock timeout" >&2; exit 1; }

work="$(mktemp -d)"; trap 'rm -rf "$work"' EXIT
python -m tg2bale_relay snapshot --out "$work/state.tar.gz"
mkdir "$work/repo"
openssl enc -aes-256-cbc -pbkdf2 -iter 200000 -salt -pass env:STATE_PASSPHRASE \
  -in "$work/state.tar.gz" -out "$work/repo/relay_state.tar.gz.enc"
cd "$work/repo"
git init -q -b "$BRANCH"
git config user.name "tg2bale-state"; git config user.email "tg2bale-state@users.noreply.github.com"
git add relay_state.tar.gz.enc
git commit -q -m "state $(date -u +%Y-%m-%dT%H:%M:%SZ)"
git -c "http.https://github.com/.extraheader=AUTHORIZATION: basic ${AUTH}" push -q --force "$URL" "$BRANCH"
echo "state saved ($(stat -c %s relay_state.tar.gz.enc) bytes encrypted)"
