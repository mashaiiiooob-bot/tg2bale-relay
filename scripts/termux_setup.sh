#!/usr/bin/env bash
# One-command Termux setup. Usage:
#   bash termux_setup.sh            install + clone + verify
#   bash termux_setup.sh --deploy   ... then set GitHub secrets interactively and start the workflow
set -euo pipefail
REPO="${RELAY_REPO:-mashaiiiooob-bot/tg2bale-relay}"
DIR="${RELAY_DIR:-$HOME/tg2bale-relay}"

pkg update -y && pkg install -y git python ffmpeg gh openssl
if [ -d "$DIR/.git" ]; then git -C "$DIR" pull --ff-only; else git clone "https://github.com/${REPO}.git" "$DIR"; fi
cd "$DIR"
python -m venv .venv && . .venv/bin/activate
pip install -q -r requirements.txt
python -m unittest discover -s tests -t . 2>&1 | tail -3

if [ "${1:-}" != "--deploy" ]; then
  cat <<MSG

Local run (no GitHub Actions needed):
  cp .env.example .env && cp config/tenants.example.json config/tenants.json   # edit both
  set -a; . ./.env; set +a; python -m tg2bale_relay check-config
  python -m tg2bale_relay generate-session      # prints TG_SESSION once
  python -m tg2bale_relay run
Re-run with --deploy to push secrets to GitHub Actions.
MSG
  exit 0
fi

gh auth status >/dev/null 2>&1 || gh auth login -s repo,workflow
echo "Setting GitHub secrets on ${REPO}. Leave blank to skip. Input is hidden."
set_secret() { # name
  local v; read -rsp "$1: " v; echo
  [ -n "$v" ] && printf '%s' "$v" | gh secret set "$1" -R "$REPO" >/dev/null && echo "  set $1"
}
for s in TG_API_ID TG_API_HASH TG_SESSION BALE_TOKEN STATE_PASSPHRASE; do set_secret "$s"; done
read -rp "Path to tenants.json (blank to skip): " tj
[ -n "$tj" ] && gh secret set TENANTS_JSON -R "$REPO" < "$tj" && echo "  set TENANTS_JSON"
gh workflow enable relay.yml -R "$REPO" || true
gh workflow run relay.yml -R "$REPO" && echo "Workflow dispatched: https://github.com/${REPO}/actions"
