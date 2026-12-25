# tg2bale-relay

Standalone relay from **Telegram** channels (MTProto, user session via Telethon) to **Bale** (Bot API).
Persistent SQLite queue, FFmpeg splitting of videos that exceed Bale's size limit, ordered part delivery,
crash recovery, multi-tenant configuration, and a GitHub Actions workflow for free (but limited) hosting.

No code or files from any other project are required.

## Delivery guarantees (read this first)

* **At-least-once, not exactly-once.** Bale's Bot API has no idempotency key. Per-job/per-chunk/per-part
  delivery state and an fsync'd delivery journal narrow the ambiguous window, but a request that times out
  or a crash between Bale's reply and the database commit can still be ambiguous.
* `AMBIGUOUS_POLICY=resend` (default) resends ambiguous sends (possible **duplicate**); `skip` assumes delivery
  (possible **missing item**). Ambiguous, aged-out, unsupported, duplicate-suppressed and poison-job events are
  written to the `audit_events` DB table and shown in `status`.
* Remaining duplicate windows: crash/timeout during an upload; restoring an *older* state snapshot (Actions);
  a split that cannot be rebuilt identically after parts were already delivered.
* Telegram → queue is loss-free: jobs, skips and the per-source cursor are committed in one transaction.
  `MAX_MESSAGE_AGE_HOURS=0` (default) never silently discards old backlog; when >0 aged-out messages are
  recorded as auditable `unsupported` jobs (reason `older_than_MAX_MESSAGE_AGE_HOURS`).
* Order is preserved **per (tenant, source)**. With `PARK_AFTER_ATTEMPTS>0`, poison jobs are parked as
  operator-visible dead letters so they cannot block later messages forever (`retry-failed --include-parked`
  revives them).

## Architecture

```
Telegram source ──poll──► jobs (SQLite) ──claim──► WorkerPool ──► DeliveryEngine ──► Bale
   cursor per source        pending/processing/      timeouts,        text | single media |
                            done/failed, leases      backoff,         split → parts → journal
                                                     maintenance
```

| Module | Role |
|---|---|
| `config.py` | env + tenants parsing, validation, secret-safe reprs |
| `db.py` | transactional queue, cursors, dedup ledger, split/part tables, audit events, online snapshot, additive migrations |
| `ingest.py` | concurrent per-source ingestion, atomic cursor/skip ledger, album buffering, aged-out handling |
| `telegram_source.py` | Telethon polling with per-call timeouts, message classification, bounded download (lazy import) |
| `bale.py` | Bale client, error classification (`maybe_delivered`), token redaction |
| `video_split.py` | ffprobe, MP4 remux, stream-copy / re-encode, adaptive retries, verification, captions |
| `delivery.py` | text, single media, album and split delivery, recovery, journal validation |
| `journal.py` | fsync'd per-part and per-delivery journals with identity validation |
| `worker.py` | claim loop, `wait_for` timeouts, retry/backoff, parking, stale cleanup |
| `service.py`, `health.py`, `cli.py` | orchestration, optional token-protected `/healthz`, command line |
| `control_bot.py` | persistent Bale control panel for live route management |

### Video pipeline

1. `ffprobe`: duration, codecs, dimensions. No video stream or duration → rejected.
2. Per-tenant target part size = `VIDEO_SPLIT_TARGET_BYTES` scaled to the tenant's limit, never above 94% of it.
3. Plan (`VIDEO_SPLIT_MODE=auto`): stream-copy (only H.264/HEVC + AAC/MP3) with 8% headroom → re-encode with the
   same count → re-encode with 1.25×, 1.5×, 2×, 3× parts. Each attempt is bounded by `VIDEO_SPLIT_TIMEOUT` overall.
   Re-encode bitrate is computed from the **part** duration (not the whole video).
4. Verify: ≥2 parts, non-empty, ≤ target, each part probes as playable video, part durations sum to the source
   duration (±3%); optional full decode (`VIDEO_VERIFY_DECODE`).
5. Persist split + parts + SHA-256 in one transaction, then upload strictly in order. Caption: header on every
   part (`Part i/n`), original caption on part 1 only.
6. FFmpeg runs in its own process group; timeouts **and cancellation** kill the group and reap it.

### Recovery

* Startup: jobs left `processing` return to `pending`; expired leases are recovered every minute.
* Before each upload (split parts, text chunks, captions, single media, album items) the delivery is journaled
  `sending` (fsync'd), after the Bale reply `sent`. On resume a `sent` journal record repairs a DB that is
  behind. Records are trusted only if tenant, job, phase, index, destination and content fingerprint all match;
  otherwise ignored. Content-hash dedup is recorded only after the media **and** its caption have been delivered,
  within `CONTENT_DEDUP_WINDOW_SECONDS`, so reposts and caption resumes are not suppressed.
* Split files missing (new runner): the source is re-downloaded and re-split with the **stored plan**. If the
  rebuilt parts are byte-identical (stream copy normally is) delivery continues; otherwise the job restarts from
  scratch and already-delivered parts are duplicated (logged).
* Temp cleanup never touches directories of pending/processing/in-flight jobs.

## Configuration

Copy `.env.example` → `.env` and `config/tenants.example.json` → `config/tenants.json`.
Tenant tokens are **never** stored in the JSON: `bale.token_env` names the environment variable holding it.
In Actions, tenants come from the `TENANTS_JSON` secret; extra tokens use `BALE_TOKEN_B`, `BALE_TOKEN_C`
(add more to the workflow's `env:` blocks if needed).

Get a Telegram session once, locally: `python -m tg2bale_relay generate-session --output /secure/path/session.txt`
(file is written with mode `0600`). **The session string is full access to your Telegram account.** Treat it like a
password; avoid printing it to stdout or shell history. Set `HEALTH_TOKEN` before exposing `HEALTH_PORT` beyond
localhost, and pass it as `X-Health-Token` or `Authorization: Bearer <token>` to `/healthz`.

## CLI

```
python -m tg2bale_relay check-config          # validate env/tenants/ffmpeg (no network)
python -m tg2bale_relay run [--run-seconds N] # poll + deliver, then drain and exit
python -m tg2bale_relay status                # queue counts, recent failures, integrity check
python -m tg2bale_relay retry-failed [--tenant ID] [--include-parked]
python -m tg2bale_relay probe video.mp4
python -m tg2bale_relay smoke-bale TENANT [--send]
python -m tg2bale_relay snapshot --out s.tar.gz | restore --in s.tar.gz [--force]
python -m tg2bale_relay generate-session [--output FILE]
```

## Deploying on GitHub Actions

1. Create the repository (public, see below), push this project.
2. Settings → Secrets and variables → Actions → **Secrets**: `TG_API_ID`, `TG_API_HASH`, `TG_SESSION`,
   `TENANTS_JSON`, `BALE_TOKEN` (+ `BALE_TOKEN_B/C`), `STATE_PASSPHRASE` (≥32 random characters).
3. Optional **Variables**: `RELAY_ENABLED=false` pauses, `RUN_SECONDS`, `WORKERS`, `VIDEO_SPLIT_MODE`, `PART_LABEL`…
4. For the Bale route panel, add Secret `BALE_CONTROL_TOKEN` and Variables `BALE_CONTROL_CHAT_ID`, `BALE_CONTROL_ADMIN_IDS` (comma-separated numeric user IDs). Add the dedicated control bot as an administrator in the management channel. Each administrator must send `/start` to that bot privately once.
4. Actions → `relay` → *Run workflow*. Afterwards it runs on the cron schedule.

Each run: install FFmpeg → validate config → restore state → poll/deliver for `RUN_SECONDS` (default 20400) →
drain up to `DRAIN_SECONDS` → save state. A background loop also saves state every 60 seconds (residual replay
window on an ephemeral runner; an always-on host with durable disk is the only way to eliminate it). The workflow has
only `contents: write` permission and **no self-dispatch loop**: runs are bounded by the cron schedule and
`RELAY_ENABLED`/`RUN_SECONDS`.

### What GitHub Actions can and cannot do

* **Not 24/7.** Runs are bounded (≤45 min here, hard cap 6 h) and scheduled; cron can be delayed or skipped and
  runs never overlap (`concurrency`). Expect latency of tens of minutes and gaps. Telegram history is polled
  from the saved cursor, so gaps delay delivery rather than lose it. `MAX_MESSAGE_AGE_HOURS=0` by default;
  when set, aged-out messages are recorded in `audit_events` instead of silently dropped.
* **Ephemeral disk.** Everything under the runner is lost. Only the SQLite snapshot + journal survive, as one
  AES-256-CBC (PBKDF2, 200k iterations) encrypted file on the orphan `state` branch (force-pushed, no history).
  Split parts are not persisted; they are rebuilt (see Recovery).
* **State staleness.** A crash/cancel between periodic saves loses up to ~2 minutes of bookkeeping → possible
  duplicates after the next restore. Restore **fails closed**: if saved state exists but cannot be decrypted,
  the run stops instead of starting empty, and the final save step is skipped so good state is never overwritten.
* **Public repo needed for “free”.** Standard-runner minutes are free for public repositories; private repos
  have a small monthly quota that this schedule exceeds. A public repo exposes the `state` branch: it is
  encrypted, but only with the strength of `STATE_PASSPHRASE` (offline guessing is possible against weak ones).
  Encryption gives confidentiality, not tamper-proofing; integrity relies on repository write access.
* **Terms of service.** GitHub's Actions terms restrict use unrelated to a project's build/test/deploy, and
  running a relay as a de-facto service may be treated as such. GitHub can disable workflows or accounts. This
  is your risk; the Termux/Docker/VPS options avoid it.
* Scheduled workflows in public repositories are disabled after 60 days without repository activity.
* Telegram: using a user session for automation can violate Telegram's terms or trigger flood limits.
  Formatting entities (bold, links) are not preserved; captions are plain text.
* Bale: written against the documented Telegram-style Bot API. **Verify with `smoke-bale --send` before
  relying on it**; field support (e.g. `width/height/duration`) may differ.
* Uploads are buffered by `requests` in memory (≤ ~50 MB per part).

## Running elsewhere

Termux / any Linux: `bash scripts/termux_setup.sh`, then `python -m tg2bale_relay run` (no `--run-seconds`
means it runs until stopped; state stays on local disk, which is the most reliable option).
Docker: `docker build -t tg2bale-relay . && docker run --env-file .env -v relay-data:/data tg2bale-relay`.

## Tests

```
python -m unittest discover -s tests -t . -v
```
Requires `ffmpeg`. Covers config, queue/ordering/recovery, FFmpeg splitting (real encodes), delivery against
a fake Bale server, journal validation, rebuild after lost files, bounded service run. The Telegram layer is
tested only through message classification; it has **not** been exercised against live Telegram or Bale.

## Security notes

Secrets only via environment/GitHub Secrets; tokens, session and API hash are redacted from logs, including
Bale URLs inside exception text. `tenants.json`, `.env`, `data/` are git-ignored and excluded from Docker builds (`.dockerignore`). Tenant ids are
restricted to `[A-Za-z0-9_-]` because they become directory names. Licensed under the MIT License (see `LICENSE`).
