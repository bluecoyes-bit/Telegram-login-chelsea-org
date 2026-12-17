# telegram-login-chelsea

Full Telegram Bot Suite (TG Gateway) + MTProto login service for the
cb-football web app, deployable as a single web service.

This repo contains the complete suite that powers the dashboard at
`/dashboard/` — accounts, inbox, extraction, campaigns (adder/DM),
voice chat, monitoring, groups, logs, settings and the audit panel —
plus the login API the web app calls via `TELEGRAM_BOT_URL`.

## URLs (once deployed)

| Path | What |
|---|---|
| `/dashboard/` | TG Gateway dashboard (frontend in `frontend/dist/`) |
| `/` | `{"status": "online", ...}` service root |
| `/health` | Healthcheck |
| `/docs` | FastAPI OpenAPI docs |

## Login API for the cb-football web app

Set `TELEGRAM_BOT_URL=<this service URL>` in the web app. It proxies:

| Endpoint | Purpose | Response |
|---|---|---|
| `GET /session/{phone}` | Session exists? | `{"status": "active" \| "expired" \| "pending_otp" \| "not_found"}` |
| `POST /login` | Send OTP code | `{"status": "code_sent" \| "already_logged_in"}` |
| `POST /verify` | Submit OTP | `{"status": "ok" \| "2fa_required"}` |
| `POST /verify_2fa` | Submit cloud password | `{"status": "ok"}` |
| `DELETE /session/{phone}` | Disconnect | `{"status": "logged_out" \| "cancelled"}` |

Errors are `{"error": "...", "detail": "..."}` (400 wrong code/password,
429 flood-wait, 408 timeout, 500 server error).

When a session dies or is disconnected, the bot calls back
`GET https://www.bluecoys.com/api/telegram-disconnected?phone_number=<10-digit>`
so the web app can reverse its reward (idempotent on their side).

## Configuration

Copy `.env.example` to `.env` locally; on Render/Railway set the same
variables in the service's Environment settings:

| Variable | Required | Notes |
|---|---|---|
| `BOT_TOKEN` | Yes | Telegram bot token for the suite bot |
| `ADMIN_ID` | Yes | Admin Telegram user id for bot commands |
| `MONGODB_URI` | Yes | MongoDB Atlas connection string (suite DB) |
| `WEB_API_TOKEN` | Recommended | Dashboard/console API token. If unset, one is generated into `.web_api_token` at runtime (lost on redeploy — set it in env for a stable token) |
| `PORT` | No | Hostings inject this (default `10000`) |
| `AUDIT_*` | No | Audit panel flags, see `.env.example` / `audit/config.py` |

There is **no** `API_ID`/`API_HASH` env pair by design: account logins
rotate through the official seed API pairs in `database.py`
(`SEED_API_PAIRS` / `allocate_api_pair()`).

## Run locally

```bash
pip install -r requirements.txt
cp .env.example .env   # fill BOT_TOKEN / ADMIN_ID / MONGODB_URI
python main_bot.py     # http://localhost:10000/dashboard/
```

## Deploy

### Render
Create a Web Service from this repo (Dockerfile detected automatically).
Set the environment variables above (`BOT_TOKEN`, `ADMIN_ID`,
`MONGODB_URI`, and a fixed `WEB_API_TOKEN`). Healthcheck path: `/health`.

### Railway
`railway.toml` is included (Dockerfile build, `/health` healthcheck).
Connect the repo, set the same variables, deploy.

Then point the cb-football web app at it:

```
TELEGRAM_BOT_URL=https://<your-service-domain>
```

## Notes

- One bot token = one running instance. Do not run this service and the
  local Bot-master copy at the same time against the same `BOT_TOKEN`/DB.
- Voice chat streaming needs `pytgcalls`, which is intentionally not in
  `requirements.txt` (suite behaviour: voice features report
  `VIDEO_ENGINE_UNAVAILABLE` when the engine is absent). Everything else
  runs on the listed dependencies.
- Render free instances sleep when idle; the first request after idle
  can take 30–60s (cold start).
