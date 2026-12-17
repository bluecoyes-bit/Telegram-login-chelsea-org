# telegram-login-chelsea

MTProto Telegram login microservice for the cb-football web app.

The web app talks to this service through its `/api/telegram` proxy,
configured with `TELEGRAM_BOT_URL=<this service URL>`. The web app never
touches Telegram credentials directly — this service sends OTP codes,
verifies them and completes 2FA via Telethon.

## Endpoints

| Endpoint | Purpose | Spec response |
|---|---|---|
| `GET /session/{phone}` | Session exists? | `{"status": "active" \| "expired" \| "pending_otp" \| "not_found"}` |
| `POST /login` | Send OTP code to the phone | `{"status": "code_sent"}` or `{"status": "already_logged_in"}` |
| `POST /verify` | Submit the OTP code | `{"status": "ok"}` or `{"status": "2fa_required"}` |
| `POST /verify_2fa` | Submit the cloud password | `{"status": "ok"}` |
| `DELETE /session/{phone}` | Disconnect a session (extra) | `{"status": "logged_out" \| "cancelled"}` |
| `GET /health` | Healthcheck | `{"status": "healthy"}` |
| `GET /dashboard/` | Existing TG Gateway frontend (static build in `frontend/dist/`) | HTML |

The `/dashboard/` frontend is the existing build copied from the
Bot-master suite. Note its data panels call suite console APIs
(`/console/api/*`) — those live in the Bot-master service, not in this
login API, so panels that need account/campaign data only work when
this frontend is served by the suite bot. The login endpoints above
are fully served by this service.

Errors return `{"error": "...", "detail": "..."}` with HTTP 400 for
invalid code/password, 429 on Telegram flood-wait, 408 on connect
timeout and 500 for server errors.

## Disconnect webhook

When a session is found expired/dead, or disconnected via
`DELETE /session/{phone}`, this service calls:

```
GET {WEBAPP_DISCONNECT_URL}?phone_number=<10-digit local number>
```

Default: `https://www.bluecoys.com/api/telegram-disconnected`.
Set `WEBAPP_DISCONNECT_URL=` (empty) to disable. The callback is
fire-and-forget and idempotent on the web-app side.

## Configuration

Copy `.env.example` to `.env`:

| Variable | Required | Notes |
|---|---|---|
| `API_ID` / `API_HASH` | Yes | From https://my.telegram.org |
| `MONGODB_URI` | No | If set, authorized sessions persist across restarts in `telegram_login_db.telegram_sessions`. Empty = in-memory only |
| `PORT` | No | Hostings inject this; local default `10000` |
| `SESSION_TIMEOUT_SECONDS` | No | Pending OTP window, default `300` |
| `WEBAPP_DISCONNECT_URL` | No | See webhook above |

## Run locally

```bash
pip install -r requirements.txt
cp .env.example .env   # fill API_ID / API_HASH
python main.py          # http://localhost:10000
```

Health check: `curl http://localhost:10000/health`
Docs: `http://localhost:10000/docs`

## Deploy (Railway)

The repo ships a `Dockerfile` and `railway.toml` (healthcheck `/health`).
Connect the repo in Railway, set `API_ID` and `API_HASH` (and optionally
`MONGODB_URI`) as service variables, and deploy. Then point the web app's
`TELEGRAM_BOT_URL` at the Railway public URL.

Docker alternative:

```bash
docker build -t telegram-login-chelsea .
docker run -p 10000:10000 --env-file .env telegram-login-chelsea
```

## Tests

```bash
python -m pytest tests/ -q
```

Smoke tests cover the no-network contract (health, `not_found`, error
shapes). The live OTP flow must be exercised manually with a real number
you control.
