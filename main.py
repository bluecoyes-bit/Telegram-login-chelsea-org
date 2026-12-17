#!/usr/bin/env python3
"""telegram-login-chelsea — MTProto Telegram login microservice.

Implements the contract expected by the cb-football web app
(``TELEGRAM_BOT_URL`` -> this service):

    GET  /session/{phone}   -> {"status": "active"|"expired"|"pending_otp"|"not_found"}
    POST /login             -> {"status": "code_sent"|"already_logged_in"} | {"error","detail"}
    POST /verify            -> {"status": "ok"|"2fa_required"} | {"error","detail"}
    POST /verify_2fa        -> {"status": "ok"} | {"error","detail"}

Sessions live in memory (pending OTP logins expire after
``SESSION_TIMEOUT_SECONDS``). If ``MONGODB_URI`` is set, authorized
session strings are also persisted so logins survive restarts.

When a session is found expired/dead or explicitly disconnected, the
service calls back the web app (``WEBAPP_DISCONNECT_URL``) with the
10-digit local phone number so the app can reverse its reward, per spec.
"""

import asyncio
import logging
import os
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Optional

from dotenv import load_dotenv
from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, JSONResponse
from pydantic import BaseModel
from telethon import TelegramClient
from telethon.errors import (
    FloodWaitError,
    PasswordHashInvalidError,
    PhoneCodeExpiredError,
    PhoneCodeInvalidError,
    SessionPasswordNeededError,
)
from telethon.sessions import StringSession

load_dotenv()

logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger("telegram-login-chelsea")

# ── Config ────────────────────────────────────────────────────────────────
API_ID_RAW = os.environ.get("API_ID", "").strip()
try:
    API_ID: Optional[int] = int(API_ID_RAW) if API_ID_RAW else None
except ValueError:
    API_ID = None
API_HASH = os.environ.get("API_HASH", "").strip()
MONGODB_URI = os.environ.get("MONGODB_URI", "").strip()
MONGO_DB_NAME = os.environ.get("MONGO_DB_NAME", "telegram_login_db")
SESSION_TIMEOUT_SECONDS = int(os.environ.get("SESSION_TIMEOUT_SECONDS", "300"))
PORT = int(os.environ.get("PORT", "10000"))
DISCONNECT_URL = os.environ.get(
    "WEBAPP_DISCONNECT_URL", "https://www.bluecoys.com/api/telegram-disconnected"
).strip()

if not API_ID or not API_HASH:
    logger.warning("API_ID/API_HASH not set — /login will return 500 until configured.")

# ── State ─────────────────────────────────────────────────────────────────
@dataclass
class PendingLogin:
    client: TelegramClient
    phone_code_hash: str
    expires_at: float


_lock = asyncio.Lock()
_pending: dict[str, PendingLogin] = {}   # digits -> pending OTP login
_active: dict[str, TelegramClient] = {}  # digits -> authorized client
_cleanup_task: Optional[asyncio.Task] = None


# ── Helpers ───────────────────────────────────────────────────────────────
def _digits(phone: str) -> str:
    return "".join(c for c in str(phone or "") if c.isdigit())


def _valid_phone(digits: str) -> bool:
    return 7 <= len(digits) <= 15


def _api_error(status_code: int, error: str, detail: Optional[str] = None) -> JSONResponse:
    return JSONResponse(status_code=status_code, content={"error": error, "detail": detail or error})


def _new_client(session_str: str = "") -> TelegramClient:
    return TelegramClient(StringSession(session_str), API_ID, API_HASH)


async def _connect(client: TelegramClient, timeout: float = 20.0) -> None:
    if not client.is_connected():
        await asyncio.wait_for(client.connect(), timeout=timeout)


async def _disconnect_quiet(client: TelegramClient) -> None:
    try:
        await client.disconnect()
    except Exception:
        pass


def _local10(digits: str) -> str:
    """Spec: disconnect webhook takes the 10-digit local number."""
    return digits[-10:] if len(digits) >= 10 else digits


async def _notify_disconnected(digits: str) -> None:
    """Fire-and-forget callback to the web app (idempotent on their side)."""
    if not DISCONNECT_URL or not digits:
        return
    try:
        import httpx

        async with httpx.AsyncClient(timeout=10, follow_redirects=True) as client:
            await client.get(DISCONNECT_URL, params={"phone_number": _local10(digits)})
        logger.info("disconnect webhook sent for %s", _local10(digits))
    except Exception as e:  # never break the request path
        logger.warning("disconnect webhook failed: %s", e)


# ── Optional MongoDB persistence (authorized + pending sessions) ─────────
_mongo_collection = None
_mongo_tried = False


def _get_collection():
    global _mongo_collection, _mongo_tried
    if _mongo_tried:
        return _mongo_collection
    _mongo_tried = True
    if not MONGODB_URI:
        return None
    try:
        from pymongo import MongoClient

        client = MongoClient(
            MONGODB_URI, serverSelectionTimeoutMS=5000, connectTimeoutMS=5000, tls=True
        )
        _mongo_collection = client[MONGO_DB_NAME]["telegram_sessions"]
        logger.info("Mongo persistence enabled (db=%s)", MONGO_DB_NAME)
    except Exception as e:
        logger.warning("Mongo persistence unavailable: %s", e)
        _mongo_collection = None
    return _mongo_collection


def _mongo_save(digits: str, session_str: str, status: str,
                phone_code_hash: Optional[str] = None, expires_at: Optional[float] = None) -> None:
    coll = _get_collection()
    if coll is None:
        return
    try:
        coll.update_one(
            {"phone": digits},
            {"$set": {
                "phone": digits,
                "session_string": session_str,
                "status": status,
                "phone_code_hash": phone_code_hash,
                "expires_at": expires_at,
                "updated_at": time.time(),
            }},
            upsert=True,
        )
    except Exception as e:
        logger.warning("mongo save failed for %s: %s", digits, e)


def _mongo_load(digits: str) -> Optional[dict]:
    coll = _get_collection()
    if coll is None:
        return None
    try:
        return coll.find_one({"phone": digits})
    except Exception as e:
        logger.warning("mongo load failed for %s: %s", digits, e)
        return None


def _mongo_delete(digits: str) -> None:
    coll = _get_collection()
    if coll is None:
        return
    try:
        coll.delete_one({"phone": digits})
    except Exception as e:
        logger.warning("mongo delete failed for %s: %s", digits, e)


async def _save_session(digits: str, client: TelegramClient, status: str,
                        phone_code_hash: Optional[str] = None,
                        expires_at: Optional[float] = None) -> None:
    try:
        session_str = client.session.save()
    except Exception:
        return
    await asyncio.to_thread(_mongo_save, digits, session_str, status, phone_code_hash, expires_at)


async def _get_pending(digits: str) -> Optional[PendingLogin]:
    """Pending login from memory, or restored from Mongo after a restart."""
    async with _lock:
        pending = _pending.get(digits)
    if pending is not None:
        if pending.expires_at >= time.time():
            return pending
        async with _lock:
            _pending.pop(digits, None)
        await _disconnect_quiet(pending.client)
        await asyncio.to_thread(_mongo_delete, digits)
        return None

    if not API_ID or not API_HASH:
        return None
    doc = await asyncio.to_thread(_mongo_load, digits)
    if not doc or doc.get("status") != "pending":
        return None
    expires_at = doc.get("expires_at") or 0
    if expires_at < time.time():
        await asyncio.to_thread(_mongo_delete, digits)
        return None
    try:
        client = _new_client(doc.get("session_string") or "")
        await _connect(client)
        pending = PendingLogin(client=client, phone_code_hash=doc.get("phone_code_hash") or "",
                               expires_at=float(expires_at))
        async with _lock:
            _pending[digits] = pending
        return pending
    except Exception as e:
        logger.warning("pending restore failed for %s: %s", digits, e)
        return None


async def _finish_login(digits: str, client: TelegramClient) -> dict:
    """Move a just-authorized client pending -> active, persist, describe user."""
    async with _lock:
        old = _pending.pop(digits, None)
        _active[digits] = client
    if old is not None and old.client is not client:
        await _disconnect_quiet(old.client)
    await _save_session(digits, client, "active")
    me = await client.get_me()
    name = f"{me.first_name} {me.last_name or ''}".strip()
    return {"status": "ok", "phone": f"+{digits}", "name": name,
            "username": me.username, "id": me.id}


async def _restore_active(digits: str) -> Optional[TelegramClient]:
    """Restore an authorized client from Mongo; returns it only if authorized."""
    if not API_ID or not API_HASH:
        return None
    doc = await asyncio.to_thread(_mongo_load, digits)
    if not doc or doc.get("status") != "active" or not doc.get("session_string"):
        return None
    client = _new_client(doc["session_string"])
    try:
        await _connect(client, timeout=15)
        if await asyncio.wait_for(client.is_user_authorized(), timeout=15):
            async with _lock:
                _active[digits] = client
            return client
    except Exception as e:
        logger.warning("session restore failed for %s: %s", digits, e)
    await _disconnect_quiet(client)
    return None


async def _cleanup_loop() -> None:
    while True:
        await asyncio.sleep(60)
        now = time.time()
        expired = []
        async with _lock:
            for digits, pending in list(_pending.items()):
                if pending.expires_at < now:
                    expired.append((digits, pending))
                    _pending.pop(digits, None)
        for digits, pending in expired:
            await _disconnect_quiet(pending.client)
            await asyncio.to_thread(_mongo_delete, digits)


# ── App ───────────────────────────────────────────────────────────────────
@asynccontextmanager
async def lifespan(_app: FastAPI):
    global _cleanup_task
    _cleanup_task = asyncio.create_task(_cleanup_loop())
    yield
    if _cleanup_task:
        _cleanup_task.cancel()
    async with _lock:
        clients = list(_pending.values())
        clients = [p.client for p in clients] + list(_active.values())
        _pending.clear()
        _active.clear()
    for client in clients:
        await _disconnect_quiet(client)


app = FastAPI(title="telegram-login-chelsea", lifespan=lifespan)
app.add_middleware(
    CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"]
)


class LoginReq(BaseModel):
    phone: str


class VerifyReq(BaseModel):
    phone: str
    code: str


class Verify2FAReq(BaseModel):
    phone: str
    password: str


DASHBOARD_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>telegram-login-chelsea — Service Dashboard</title>
<style>
  body{font-family:system-ui,-apple-system,Segoe UI,Roboto,sans-serif;background:#0f1419;color:#e6edf3;margin:0;padding:32px 16px}
  .wrap{max-width:760px;margin:0 auto}
  h1{font-size:24px;margin:0 0 4px}
  .sub{color:#8b98a5;margin:0 0 24px}
  .card{background:#1b2733;border:1px solid #2f3b47;border-radius:12px;padding:20px;margin-bottom:16px}
  .dot{display:inline-block;width:10px;height:10px;border-radius:50%;background:#3fb950;margin-right:8px}
  .dot.bad{background:#f85149}
  code{background:#0d1117;padding:2px 6px;border-radius:6px}
  table{width:100%;border-collapse:collapse}
  td,th{padding:8px 6px;border-bottom:1px solid #2f3b47;text-align:left;font-size:14px}
  input{background:#0d1117;color:#e6edf3;border:1px solid #2f3b47;border-radius:8px;padding:10px;width:260px;max-width:100%}
  button{background:#1f6feb;color:#fff;border:0;border-radius:8px;padding:10px 16px;cursor:pointer}
  pre{background:#0d1117;border-radius:8px;padding:12px;overflow:auto}
  a{color:#58a6ff}
</style>
</head>
<body>
<div class="wrap">
  <h1>telegram-login-chelsea</h1>
  <p class="sub">MTProto Telegram login service for the cb-football web app. This is an API service — the web app calls it via <code>TELEGRAM_BOT_URL</code>.</p>

  <div class="card">
    <div><span id="dot" class="dot bad"></span><strong id="status">checking&hellip;</strong></div>
    <p style="margin:12px 0 0">Health: <code>/health</code> &middot; API docs: <a href="/docs">/docs</a> &middot; Root JSON: <a href="/">/</a></p>
  </div>

  <div class="card">
    <h3 style="margin-top:0">Session checker</h3>
    <input id="phone" placeholder="+919876543210">
    <button id="check">Check session</button>
    <pre id="out" hidden></pre>
  </div>

  <div class="card">
    <h3 style="margin-top:0">Endpoints</h3>
    <table>
      <tr><th>Method</th><th>Path</th><th>Purpose</th></tr>
      <tr><td>GET</td><td><code>/session/{phone}</code></td><td>active / expired / pending_otp / not_found</td></tr>
      <tr><td>POST</td><td><code>/login</code></td><td>Send OTP code to a phone number</td></tr>
      <tr><td>POST</td><td><code>/verify</code></td><td>Verify OTP (or <code>2fa_required</code>)</td></tr>
      <tr><td>POST</td><td><code>/verify_2fa</code></td><td>Complete login with cloud password</td></tr>
      <tr><td>DELETE</td><td><code>/session/{phone}</code></td><td>Disconnect a session</td></tr>
    </table>
    <p style="color:#8b98a5">OTP login isn&rsquo;t offered from this page on purpose &mdash; logins happen inside the cb-football web app.</p>
  </div>
</div>
<script>
  const dot=document.getElementById('dot'), st=document.getElementById('status');
  fetch('/health').then(r=>r.json()).then(j=>{
    if(j.status==='healthy'){dot.classList.remove('bad');st.textContent='Service online';}
    else{st.textContent='Unexpected health response';}
  }).catch(()=>{st.textContent='Service unreachable';});
  document.getElementById('check').onclick=async()=>{
    const phone=document.getElementById('phone').value.trim();
    const out=document.getElementById('out'); out.hidden=false; out.textContent='checking...';
    try{
      const r=await fetch('/session/'+encodeURIComponent(phone));
      out.textContent='HTTP '+r.status+'\\n'+JSON.stringify(await r.json(),null,2);
    }catch(e){ out.textContent='Request failed: '+e; }
  };
</script>
</body>
</html>
"""


@app.get("/")
async def root():
    return {"status": "online", "service": "telegram-login-chelsea", "dashboard": "/dashboard"}


@app.get("/dashboard", response_class=HTMLResponse)
async def dashboard():
    return DASHBOARD_HTML


@app.get("/health")
async def health():
    return {"status": "healthy"}


@app.get("/session/{phone}")
async def check_session(phone: str):
    digits = _digits(phone)
    if not _valid_phone(digits):
        return {"status": "not_found"}

    async with _lock:
        client = _active.get(digits)
    if client is not None:
        try:
            me = await asyncio.wait_for(client.get_me(), timeout=15)
            name = f"{me.first_name} {me.last_name or ''}".strip()
            return {"status": "active", "name": name, "username": me.username}
        except Exception:
            async with _lock:
                _active.pop(digits, None)
            await _disconnect_quiet(client)
            await asyncio.to_thread(_mongo_delete, digits)
            asyncio.create_task(_notify_disconnected(digits))
            return {"status": "expired"}

    if await _get_pending(digits) is not None:
        return {"status": "pending_otp"}

    restored = await _restore_active(digits)
    if restored is not None:
        try:
            me = await asyncio.wait_for(restored.get_me(), timeout=15)
            name = f"{me.first_name} {me.last_name or ''}".strip()
            return {"status": "active", "name": name, "username": me.username}
        except Exception:
            async with _lock:
                _active.pop(digits, None)
            await _disconnect_quiet(restored)
            await asyncio.to_thread(_mongo_delete, digits)
            asyncio.create_task(_notify_disconnected(digits))
            return {"status": "expired"}

    return {"status": "not_found"}


@app.post("/login")
async def login(req: LoginReq):
    digits = _digits(req.phone)
    if not _valid_phone(digits):
        return _api_error(400, "Invalid phone number", "Send full international number, e.g. +919876543210")

    async with _lock:
        client = _active.get(digits)
    if client is not None:
        try:
            if await client.is_user_authorized():
                return {"status": "already_logged_in", "phone": f"+{digits}"}
        except Exception:
            pass
    if await _restore_active(digits) is not None:
        return {"status": "already_logged_in", "phone": f"+{digits}"}

    if not API_ID or not API_HASH:
        return _api_error(500, "Server not configured", "API_ID/API_HASH are missing on the bot service")

    client = _new_client()
    try:
        await _connect(client)
        sent = await asyncio.wait_for(client.send_code_request(f"+{digits}"), timeout=20)
    except FloodWaitError as e:
        await _disconnect_quiet(client)
        return _api_error(429, "Rate limited", f"Wait {e.seconds}s")
    except asyncio.TimeoutError:
        await _disconnect_quiet(client)
        return _api_error(408, "Request timeout", "Could not connect to Telegram or send code")
    except Exception as e:
        await _disconnect_quiet(client)
        return _api_error(400, str(e) or "Login failed", str(e) or "Login failed")

    expires_at = time.time() + SESSION_TIMEOUT_SECONDS
    async with _lock:
        old = _pending.get(digits)
        _pending[digits] = PendingLogin(client=client, phone_code_hash=sent.phone_code_hash,
                                         expires_at=expires_at)
    if old is not None:
        await _disconnect_quiet(old.client)
    await _save_session(digits, client, "pending", sent.phone_code_hash, expires_at)
    return {"status": "code_sent", "phone": f"+{digits}"}


@app.post("/verify")
async def verify(req: VerifyReq):
    digits = _digits(req.phone)
    pending = await _get_pending(digits) if _valid_phone(digits) else None
    if pending is None:
        return _api_error(400, "No pending login for this number", "Call /login first.")
    try:
        await pending.client.sign_in(phone=f"+{digits}", code=req.code,
                                     phone_code_hash=pending.phone_code_hash)
    except SessionPasswordNeededError:
        return {"status": "2fa_required", "phone": f"+{digits}"}
    except (PhoneCodeInvalidError, PhoneCodeExpiredError):
        return _api_error(400, "Invalid OTP code", "The code you entered is incorrect")
    except Exception as e:
        return _api_error(500, "Verification failed", str(e))
    return await _finish_login(digits, pending.client)


@app.post("/verify_2fa")
async def verify_2fa(req: Verify2FAReq):
    digits = _digits(req.phone)
    pending = await _get_pending(digits) if _valid_phone(digits) else None
    if pending is None:
        return _api_error(400, "No pending login for this number", "Call /login first.")
    try:
        await pending.client.sign_in(password=req.password)
    except PasswordHashInvalidError:
        return _api_error(400, "Incorrect password", "The 2FA password you entered is wrong")
    except Exception as e:
        return _api_error(500, "Verification failed", str(e))
    return await _finish_login(digits, pending.client)


@app.delete("/session/{phone}")
async def logout(phone: str):
    digits = _digits(phone)
    async with _lock:
        client = _active.pop(digits, None)
        pending = _pending.pop(digits, None)
    doc = await asyncio.to_thread(_mongo_load, digits)
    if client is not None:
        try:
            await client.log_out()
        except Exception:
            pass
        await _disconnect_quiet(client)
        await asyncio.to_thread(_mongo_delete, digits)
        asyncio.create_task(_notify_disconnected(digits))
        return {"status": "logged_out"}
    if pending is not None:
        await _disconnect_quiet(pending.client)
        await asyncio.to_thread(_mongo_delete, digits)
        return {"status": "cancelled"}
    if doc:
        await asyncio.to_thread(_mongo_delete, digits)
        asyncio.create_task(_notify_disconnected(digits))
        return {"status": "logged_out"}
    return _api_error(404, "No session found")


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=PORT, log_level="info", workers=1)
