#!/usr/bin/env bash
# Restore the encrypted state archive from the orphan `state` branch.
# Refuses to continue (exit 1) if state exists but cannot be decrypted/validated,
# because starting empty would re-deliver everything.
set -euo pipefail
set +x
: "${STATE_PASSPHRASE:?secret STATE_PASSPHRASE is required}"
: "${GITHUB_TOKEN:?}"; : "${GITHUB_REPOSITORY:?}"
BRANCH="${STATE_BRANCH:-state}"
URL="https://github.com/${GITHUB_REPOSITORY}.git"
AUTH="$(printf 'x-access-token:%s' "$GITHUB_TOKEN" | base64 -w0)"
echo "::add-mask::${AUTH}"
gh_git() { git -c "http.https://github.com/.extraheader=AUTHORIZATION: basic ${AUTH}" "$@"; }

work="$(mktemp -d)"; trap 'rm -rf "$work"' EXIT
cd "$work"; git init -q

set +e
gh_git ls-remote --exit-code --heads "$URL" "$BRANCH" >/dev/null 2>&1
rc=$?
set -e
if [ "$rc" -eq 2 ]; then
  echo "No '$BRANCH' branch yet: first run, starting with empty state."
  exit 0
elif [ "$rc" -ne 0 ]; then
  echo "ERROR: could not reach GitHub to check for saved state (git exit $rc); refusing to start empty." >&2
  exit 1
fi

gh_git fetch -q --depth 1 "$URL" "$BRANCH"
git show FETCH_HEAD:relay_state.tar.gz.enc > state.enc
if ! openssl enc -d -aes-256-cbc -pbkdf2 -iter 200000 -pass env:STATE_PASSPHRASE -in state.enc -out state.tar.gz 2>/dev/null; then
  echo "ERROR: saved state exists but could not be decrypted (wrong STATE_PASSPHRASE?). Refusing to start empty." >&2
  exit 1
fi
cd - >/dev/null
python -m tg2bale_relay restore --in "$work/state.tar.gz" --force
