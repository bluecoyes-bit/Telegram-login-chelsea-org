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
from pathlib import Path
from typing import Any, Optional

from dotenv import load_dotenv
from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, Response, StreamingResponse
from fastapi.staticfiles import StaticFiles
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
    stage: str = "otp"  # "otp" -> "2fa" once Telegram asks for the cloud password


_lock = asyncio.Lock()
_pending: dict[str, PendingLogin] = {}   # digits -> pending OTP login
_active: dict[str, TelegramClient] = {}  # digits -> authorized client
_account_meta: dict[str, dict] = {}      # digits -> display metadata (name/username/dc/enabled)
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
                phone_code_hash: Optional[str] = None, expires_at: Optional[float] = None,
                extra: Optional[dict] = None) -> None:
    coll = _get_collection()
    if coll is None:
        return
    try:
        doc = {
            "phone": digits,
            "session_string": session_str,
            "status": status,
            "phone_code_hash": phone_code_hash,
            "expires_at": expires_at,
            "updated_at": time.time(),
        }
        if extra:
            doc.update(extra)
        coll.update_one({"phone": digits}, {"$set": doc}, upsert=True)
    except Exception as e:
        logger.warning("mongo save failed for %s: %s", digits, e)


def _mongo_list_sessions() -> list:
    coll = _get_collection()
    if coll is None:
        return []
    try:
        return list(coll.find({"status": {"$in": ["active", "pending"]}}))
    except Exception as e:
        logger.warning("mongo list failed: %s", e)
        return []


def _mongo_update_fields(digits: str, fields: dict) -> None:
    coll = _get_collection()
    if coll is None:
        return
    try:
        coll.update_one({"phone": digits}, {"$set": {**fields, "updated_at": time.time()}})
    except Exception as e:
        logger.warning("mongo update failed for %s: %s", digits, e)


_settings_collection = None
_settings_tried = False


def _get_settings_collection():
    global _settings_collection, _settings_tried
    if _settings_tried:
        return _settings_collection
    _settings_tried = True
    coll = _get_collection()
    if coll is None:
        return None
    try:
        _settings_collection = coll.database["telegram_login_settings"]
    except Exception as e:
        logger.warning("mongo settings unavailable: %s", e)
        _settings_collection = None
    return _settings_collection


_settings_mem: dict = {}


def _mongo_get_setting(key: str, default):
    coll = _get_settings_collection()
    if coll is not None:
        try:
            doc = coll.find_one({"_id": key})
            if doc is not None:
                return doc.get("value", default)
        except Exception as e:
            logger.warning("mongo get_setting failed: %s", e)
    return _settings_mem.get(key, default)


def _mongo_set_setting(key: str, value) -> None:
    _settings_mem[key] = value
    coll = _get_settings_collection()
    if coll is None:
        return
    try:
        coll.update_one({"_id": key}, {"$set": {"value": value}}, upsert=True)
    except Exception as e:
        logger.warning("mongo set_setting failed: %s", e)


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
                        expires_at: Optional[float] = None,
                        extra: Optional[dict] = None) -> None:
    try:
        session_str = client.session.save()
    except Exception:
        return
    await asyncio.to_thread(_mongo_save, digits, session_str, status, phone_code_hash, expires_at, extra)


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
                               expires_at=float(expires_at), stage=str(doc.get("stage") or "otp"))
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
    try:
        me = await client.get_me()
    except Exception:
        me = None
    name = f"{me.first_name} {me.last_name or ''}".strip() if me else ""
    meta = {
        "first_name": name,
        "username": getattr(me, "username", None) or "",
        "dc_id": getattr(me, "dc_id", None) or getattr(getattr(client, "session", None), "dc_id", None),
        "updated_at": time.time(),
    }
    _account_meta[digits] = {**_account_meta.get(digits, {}), **meta}
    await _save_session(digits, client, "active", extra=meta)
    return {"status": "ok", "phone": f"+{digits}", "name": name,
            "username": meta["username"], "id": getattr(me, "id", None)}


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


def _console_ok(message: str, **extra) -> dict:
    """Suite console success shape (frontend `isOk` checks status != error)."""
    return {"status": "success", "message": message, **extra}


def _console_err(reason: str, **extra) -> dict:
    """Suite console error shape — HTTP 200 with status=error (no 404 banner)."""
    return {"status": "error", "reason": str(reason)[:400], **extra}


async def _authorized_client(digits: str) -> Optional[TelegramClient]:
    """Active in-memory client if still authorized, else restore from Mongo."""
    async with _lock:
        client = _active.get(digits)
    if client is not None:
        try:
            if await asyncio.wait_for(client.is_user_authorized(), timeout=10):
                return client
        except Exception:
            pass
        async with _lock:
            _active.pop(digits, None)
        await _disconnect_quiet(client)
    return await _restore_active(digits)


def _is_today(stamp) -> bool:
    try:
        if isinstance(stamp, (int, float)) and stamp:
            now = time.time()
            start = now - (now % 86400)
            return stamp >= start
    except Exception:
        pass
    return False


def _account_view(digits: str, doc: Optional[dict], active: bool) -> dict:
    doc = doc or {}
    meta = _account_meta.get(digits, {})
    first_name = (doc.get("first_name") or meta.get("first_name") or doc.get("username")
                  or meta.get("username") or f"Session {digits[-4:]}")
    status = "active" if active else str(doc.get("status") or meta.get("status") or "pending").lower()
    return {
        "phone": digits,
        "first_name": first_name,
        "username": doc.get("username") or meta.get("username") or "",
        "status": status,
        "enabled": bool(doc.get("enabled", meta.get("enabled", True))),
        "is_restricted": False,
        "dc_id": doc.get("dc_id") or meta.get("dc_id"),
        "has_session": bool(doc.get("session_string") or digits in _active),
        "spam_bot": False,
        "adder_spam": False,
        "dm_spam": False,
        "today": _is_today(doc.get("updated_at") or meta.get("updated_at")),
        "spam_until": "",
        "device_model": doc.get("device_model") or "",
        "system_version": doc.get("system_version") or "",
        "app_version": doc.get("app_version") or "",
        "last_error": doc.get("last_error") or "",
        "session_preview": "",
        "pending": status in {"pending", "twofa_required"},
        "revoked": False,
        "spam_block": "",
    }


async def _all_account_views() -> list:
    docs = await asyncio.to_thread(_mongo_list_sessions)
    by_digits: dict[str, dict] = {}
    for doc in docs:
        d = _digits(str(doc.get("phone") or ""))
        if d:
            by_digits[d] = doc
    async with _lock:
        active_set = set(_active.keys())
        pending_set = set(_pending.keys())
        meta_keys = set(_account_meta.keys())
    # Meta alone must not resurrect a logged-out account.
    for d in active_set | pending_set:
        by_digits.setdefault(d, {"phone": d})
    views = [_account_view(d, by_digits.get(d), d in active_set) for d in by_digits]
    views.sort(key=lambda a: (0 if a["status"] == "active" else 1, a["first_name"].lower(), a["phone"]))
    return views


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


@app.get("/")
async def root():
    return {"status": "online", "service": "telegram-login-chelsea", "dashboard": "/dashboard/"}


@app.get("/web-config.js", include_in_schema=False)
@app.get("/dashboard/config.js", include_in_schema=False)
async def web_config_js():
    """The existing TG Gateway frontend reads its API token from here.

    This login service has no suite console token, so it serves an
    empty token (same-origin script tag must not 404).
    """
    return Response(
        'window.__WEB_API_TOKEN__="";',
        media_type="application/javascript",
        headers={"Cache-Control": "no-store"},
    )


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
        pending.stage = "2fa"
        await _save_session(digits, pending.client, "pending", pending.phone_code_hash,
                            pending.expires_at, extra={"stage": "2fa"})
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


# ── TG Gateway frontend compatibility layer ───────────────────────────────
# The existing frontend (Bot-master) talks to /api/console/* suite APIs.
# This service implements the read + account/login surface that the
# dashboard needs on load and on the Accounts page, backed by the same
# Telethon sessions as the spec endpoints above. Suite-engine actions
# (adder/DM/voice/scraper/...) fall through to the shaped fallback at
# the end of this section instead of a raw 404 "Not Found".

class KeywordReq(BaseModel):
    keyword: str = ""


class IgnoredReq(BaseModel):
    user_id: Any = ""


class CustomProxiesReq(BaseModel):
    text: str = ""


class ToggleReq(BaseModel):
    enabled: bool = True


class SendReq(BaseModel):
    phone: str = ""
    chat_id: str = ""
    message: str = ""
    text: str = ""


class DeleteMessageReq(BaseModel):
    phone: str = ""
    chat_id: str = ""
    msg_id: int = 0
    delete_for_everyone: bool = False


class ForwardReq(BaseModel):
    phone: str = ""
    from_chat_id: str = ""
    to_chat_id: str = ""
    msg_id: int = 0


async def _get_setting(key: str, default):
    return await asyncio.to_thread(_mongo_get_setting, key, default)


async def _set_setting(key: str, value) -> None:
    await asyncio.to_thread(_mongo_set_setting, key, value)


async def _find_account(digits: str) -> Optional[dict]:
    for view in await _all_account_views():
        if view["phone"] == digits:
            return view
    return None


@app.get("/api/console/accounts")
async def console_accounts(limit: int = 500, offset: int = 0):
    views = await _all_account_views()
    return {"accounts": views[offset:offset + limit], "total": len(views),
            "limit": limit, "offset": offset}


@app.get("/api/console/stats")
async def console_stats():
    views = await _all_account_views()
    groups = await _get_setting("dashboard_groups", {})
    keywords = await _get_setting("dashboard_keywords", [])
    ignored = await _get_setting("dashboard_ignored_users", [])
    return {
        "status": "success",
        "total_accounts": len(views),
        "active_accounts": len([a for a in views if a["status"] == "active"]),
        "total_groups": sum(len(v) for v in groups.values()) if isinstance(groups, dict) else 0,
        "keywords": len(keywords) if isinstance(keywords, list) else 0,
        "ignored_users": len(ignored) if isinstance(ignored, list) else 0,
    }


@app.get("/api/console/suite")
async def console_suite():
    views = await _all_account_views()
    counts = {"active": 0, "spam": 0, "adder_spam": 0, "dm_spam": 0, "revoked": 0, "pending": 0}
    for view in views:
        if view["status"] == "active":
            counts["active"] += 1
        elif view["status"] in {"pending", "twofa_required"}:
            counts["pending"] += 1
    return {
        "status": "success",
        "total_accounts": len(views),
        "counts": counts,
        "scraped": 0,
        "engines": {"adder": False, "dm": False, "voice": False},
        "auditor": "paused",
        "auditor_on": False,
        "auditor_paused_by_operation": False,
        "live_on": False,
        "live_bar": "",
        "proxy": {
            "provider": "free",
            "healthy": 0,
            "progress": {},
            "routing": {},
            "free": {"healthy": 0, "progress": {}},
            "custom": {"healthy": 0},
        },
        "worker": "worker_01",
    }


@app.get("/api/console/groups")
async def console_groups():
    groups = await _get_setting("dashboard_groups", {})
    total = sum(len(v) for v in groups.values()) if isinstance(groups, dict) else 0
    return {"status": "success", "groups": groups, "total": total}


@app.post("/api/console/update-groups")
async def console_update_groups():
    groups = await _get_setting("dashboard_groups", {})
    return {"status": "success", "accounts": 0, "groups": groups}


@app.get("/api/console/keywords")
async def console_keywords():
    return {"status": "success", "keywords": await _get_setting("dashboard_keywords", [])}


@app.post("/api/console/keywords")
async def console_add_keyword(req: KeywordReq):
    keywords = await _get_setting("dashboard_keywords", [])
    if req.keyword and req.keyword not in keywords:
        keywords = [*keywords, req.keyword]
        await _set_setting("dashboard_keywords", keywords)
    return {"status": "success", "keywords": keywords}


@app.delete("/api/console/keywords/{keyword}")
async def console_remove_keyword(keyword: str):
    keywords = await _get_setting("dashboard_keywords", [])
    keywords = [k for k in keywords if k != keyword]
    await _set_setting("dashboard_keywords", keywords)
    return {"status": "success", "keywords": keywords}


@app.get("/api/console/ignored-users")
async def console_ignored():
    return {"status": "success", "ignored_users": await _get_setting("dashboard_ignored_users", [])}


@app.post("/api/console/ignored-users")
async def console_add_ignored(req: IgnoredReq):
    users = await _get_setting("dashboard_ignored_users", [])
    uid = str(req.user_id)
    if uid and uid not in users:
        users = [*users, uid]
        await _set_setting("dashboard_ignored_users", users)
    return {"status": "success", "ignored_users": users}


@app.delete("/api/console/ignored-users/{user_id}")
async def console_remove_ignored(user_id: str):
    users = await _get_setting("dashboard_ignored_users", [])
    users = [u for u in users if str(u) != user_id]
    await _set_setting("dashboard_ignored_users", users)
    return {"status": "success", "ignored_users": users}


@app.get("/api/console/config")
async def console_config():
    return {"status": "success", "history_slice": 40, "dialog_limit": 100,
            "sse_chat_seconds": 2, "sse_dialog_seconds": 15,
            "web_hold_max": 25, "web_hold_idle": 120}


@app.get("/api/console/login-state/{phone}")
async def console_login_state(phone: str):
    digits = _digits(phone)
    if not digits:
        return _console_err("Enter a phone number")
    client = await _authorized_client(digits)
    if client is not None:
        return _console_ok("Login complete", phone=digits, stage="active")
    pending = await _get_pending(digits)
    if pending is not None:
        return _console_ok("Login in progress", phone=digits, stage=pending.stage or "otp")
    return _console_ok("No login in progress", phone=digits, stage="")


@app.post("/api/console/login")
async def console_login(req: LoginReq):
    digits = _digits(req.phone)
    if not _valid_phone(digits):
        return _console_err("Enter a phone number")
    result = await login(LoginReq(phone=f"+{digits}"))
    if isinstance(result, JSONResponse):
        try:
            body = result.body.decode()
            import json as _json
            detail = _json.loads(body).get("detail") or body
        except Exception:
            detail = "Login failed"
        return _console_err(detail)
    if result.get("status") == "already_logged_in":
        return _console_ok("Already logged in", phone=digits, stage="active")
    return _console_ok("OTP sent. Enter the code from Telegram.", phone=digits, stage="otp")


@app.post("/api/console/verify")
async def console_verify(req: VerifyReq):
    digits = _digits(req.phone)
    code = str(req.code or "").strip()
    if not _valid_phone(digits) or not code:
        return _console_err("Phone and code are required")
    pending = await _get_pending(digits)
    if pending is None:
        return _console_err("Start login first")
    try:
        await pending.client.sign_in(phone=f"+{digits}", code=code,
                                     phone_code_hash=pending.phone_code_hash)
    except SessionPasswordNeededError:
        pending.stage = "2fa"
        await _save_session(digits, pending.client, "pending", pending.phone_code_hash,
                            pending.expires_at, extra={"stage": "2fa"})
        return _console_ok("Two-factor password required", phone=digits, stage="2fa")
    except PhoneCodeInvalidError:
        return _console_err("Wrong code — sahi OTP dobara daalo")
    except PhoneCodeExpiredError:
        async with _lock:
            _pending.pop(digits, None)
        await _disconnect_quiet(pending.client)
        await asyncio.to_thread(_mongo_delete, digits)
        return _console_err("Code expire ho gaya — login dobara karo")
    except Exception as e:
        return _console_err(str(e)[:240])
    await _finish_login(digits, pending.client)
    return _console_ok("Login complete", phone=digits, stage="active")


@app.post("/api/console/verify-2fa")
async def console_verify_2fa(req: Verify2FAReq):
    digits = _digits(req.phone)
    password = str(req.password or "").strip()
    if not _valid_phone(digits) or not password:
        return _console_err("Phone and password are required")
    pending = await _get_pending(digits)
    if pending is None:
        return _console_err("Start login first")
    try:
        await pending.client.sign_in(password=password)
    except PasswordHashInvalidError:
        return _console_err("Wrong 2FA password — dobara try karo")
    except Exception as e:
        return _console_err(str(e)[:240])
    await _finish_login(digits, pending.client)
    return _console_ok("Login complete", phone=digits, stage="active")


@app.get("/api/console/lookup")
async def console_lookup(q: str = ""):
    raw = (q or "").strip().lstrip("+")
    digits = _digits(raw)
    views = await _all_account_views()
    record = None
    if digits:
        record = next((v for v in views if v["phone"] == digits), None)
    if record is None and raw:
        needle = raw.lower().lstrip("@")
        record = next((v for v in views if needle and needle in (v.get("username") or "").lower()), None)
    if record is None:
        return _console_err("No account matched that query")
    return _console_ok("Account found", account=record)


@app.get("/api/console/account-details/{phone}")
async def console_account_details(phone: str):
    record = await _find_account(_digits(phone))
    if record is None:
        return _console_err("No record for that phone")
    return _console_ok("Account details", account=record)


@app.post("/api/console/logout-account")
async def console_logout(req: LoginReq):
    digits = _digits(req.phone)
    if not _valid_phone(digits):
        return _console_err("Enter a phone number")
    result = await logout(f"+{digits}")
    if isinstance(result, JSONResponse):
        return _console_err("Account not found")
    _account_meta.pop(digits, None)
    return _console_ok("Session closed and removed", phone=digits)


@app.delete("/api/console/account/{phone}")
async def console_delete_account(phone: str):
    digits = _digits(phone)
    result = await logout(f"+{digits}")
    if isinstance(result, JSONResponse):
        return _console_err("Account not found")
    _account_meta.pop(digits, None)
    return _console_ok("Account removed", phone=digits)


@app.post("/api/console/account/{phone}/toggle")
async def console_toggle_account(phone: str, req: ToggleReq):
    digits = _digits(phone)
    record = await _find_account(digits)
    if record is None:
        return _console_err("Account not found")
    _account_meta.setdefault(digits, {})["enabled"] = bool(req.enabled)
    await asyncio.to_thread(_mongo_update_fields, digits, {"enabled": bool(req.enabled)})
    record = await _find_account(digits)
    return _console_ok("Account updated", phone=digits, account=record)


@app.post("/api/console/reload-accounts")
async def console_reload_accounts():
    return _console_ok("Reload finished", migrated=0, failed=0, skipped=0, staged=0, errors=[])


@app.post("/api/console/refresh-accounts")
async def console_refresh_accounts():
    return _console_ok("Refresh finished", success=0, failed=0, errors=[])


@app.post("/api/console/clean-banned")
async def console_clean_banned():
    return _console_ok("Clean finished", success=0, failed=0, errors=[])


@app.post("/api/console/restore-spambanned")
async def console_restore_spambanned():
    return _console_ok("Restore finished", restored=0, no_session=0, skipped_permanent=0)


@app.get("/api/console/profile/{phone}")
async def console_profile(phone: str):
    digits = _digits(phone)
    client = await _authorized_client(digits) if _valid_phone(digits) else None
    if client is None:
        return _console_err("Session not found")
    me = await client.get_me()
    full_name = f"{me.first_name or ''} {me.last_name or ''}".strip() or f"+{digits}"
    return {
        "status": "success", "phone": digits, "id": me.id,
        "full_name": full_name, "first_name": me.first_name or "",
        "last_name": me.last_name or "", "username": me.username or "",
        "dc_id": getattr(me, "dc_id", None),
        "is_restricted": bool(getattr(me, "restricted", False)),
        "restriction_reason": str(getattr(me, "restriction_reason", "None")),
    }


@app.get("/api/console/profile/{phone}/status")
async def console_profile_status(phone: str):
    digits = _digits(phone)
    client = await _authorized_client(digits) if _valid_phone(digits) else None
    return {"status": "success", "phone": digits,
            "active": client is not None, "authorized": client is not None,
            "session_status": "active" if client is not None else "not_found",
            "two_fa_enabled": False}


@app.get("/api/console/health/{phone}")
async def console_health(phone: str):
    digits = _digits(phone)
    client = await _authorized_client(digits) if _valid_phone(digits) else None
    return {"status": "success", "phone": digits, "active": client is not None,
            "authorized": client is not None, "healthy": client is not None,
            "session_status": "active" if client is not None else "not_found"}


@app.get("/api/console/ping/{phone}")
async def console_ping(phone: str):
    digits = _digits(phone)
    client = await _authorized_client(digits) if _valid_phone(digits) else None
    if client is None:
        return _console_err("Session not found")
    start = time.time()
    await client.get_me()
    return {"status": "success", "phone": digits, "pong": True,
            "latency_ms": round((time.time() - start) * 1000, 1)}


@app.get("/api/console/analytics/{phone}")
async def console_analytics(phone: str):
    digits = _digits(phone)
    return {"status": "success", "phone": digits, "total_messages": 0,
            "groups": 0, "contacts": 0, "active_chats": 0}


@app.get("/api/console/otp/{phone}")
async def console_otp(phone: str):
    digits = _digits(phone)
    client = await _authorized_client(digits) if _valid_phone(digits) else None
    if client is None:
        return _console_err("No active session for this number. Login first.")
    msgs = await client.get_messages(777000, limit=5)
    rows = []
    for msg in msgs:
        rows.append({
            "id": msg.id, "text": msg.message or "",
            "date_received": msg.date.isoformat() if getattr(msg, "date", None) else "",
            "sender": "Telegram", "message": msg.message or "message received",
        })
    return {"status": "success", "phone": digits, "count": len(rows), "messages": rows}


@app.get("/api/console/otp-wait/{phone}")
async def console_otp_wait(phone: str, duration: int = 30):
    digits = _digits(phone)
    client = await _authorized_client(digits) if _valid_phone(digits) else None
    if client is None:
        return _console_err("No active session for this number. Login first.")
    deadline = time.time() + max(1, min(int(duration or 30), 60))
    rows = []
    while time.time() < deadline:
        msgs = await client.get_messages(777000, limit=1)
        if msgs and getattr(msgs[0], "date", None) and msgs[0].date.timestamp() >= deadline - max(1, min(int(duration or 30), 60)):
            msg = msgs[0]
            rows.append({"id": msg.id, "text": msg.message or "",
                         "date_received": msg.date.isoformat(),
                         "sender": "Telegram", "message": msg.message or "message received"})
            break
        await asyncio.sleep(2)
    return {"status": "success", "phone": digits, "count": len(rows), "messages": rows}


@app.post("/api/console/warm/{phone}")
async def console_warm(phone: str):
    digits = _digits(phone)
    client = await _authorized_client(digits) if _valid_phone(digits) else None
    if client is None:
        return _console_err("Session not found")
    await client.get_me()
    return {"status": "success", "phone": digits}


async def _resolve_entity(client, chat_id):
    raw = str(chat_id)
    try:
        return await client.get_entity(int(raw))
    except Exception:
        return await client.get_entity(raw)


def _dialog_row(chat, my_id: int) -> Optional[dict]:
    try:
        entity = getattr(chat, "entity", None)
        title = chat.name or "Private Chat"
        chat_type = "private"
        if chat.is_group:
            chat_type = "group"
        elif chat.is_channel:
            chat_type = "channel"
        elif getattr(entity, "bot", False):
            chat_type = "bot"
        is_saved = chat.id == my_id
        if is_saved:
            title, chat_type = "Saved Messages", "saved"
        elif chat.id == 777000:
            title, chat_type = "Telegram", "service"
        last_msg = str(chat.message.message or "").strip() if chat.message else ""
        if not last_msg and chat.message and chat.message.media:
            last_msg = "[Attachment/Media File]"
        return {
            "id": str(chat.id), "title": title,
            "username": getattr(entity, "username", None) or "",
            "type": chat_type,
            "last_message": last_msg[:80] + "..." if len(last_msg) > 80 else (last_msg or "No messages"),
            "last_date": int(chat.date.timestamp()) if chat.date else 0,
            "unread_count": getattr(chat, "unread_count", 0) or 0,
            "pinned": bool(getattr(chat, "pinned", False)),
            "muted": bool(getattr(chat, "muted", False)),
            "archived": bool(getattr(chat, "archived", False) or getattr(chat, "folder_id", 0) == 1),
            "is_saved": is_saved,
            "is_service": chat.id == 777000,
            "draft": "", "online": False,
            "last_message_type": "media" if (chat.message and chat.message.media) else "text",
            "last_message_sender": "",
        }
    except Exception:
        return None


def _message_row(msg, my_id: int) -> dict:
    buttons = []
    try:
        if getattr(msg, "buttons", None):
            for row in msg.buttons:
                buttons.append([{"text": getattr(b, "text", "") or "",
                                  "url": getattr(b, "url", None) or "",
                                  "data": b.data.decode(errors="ignore") if getattr(b, "data", None) else ""} for b in row])
    except Exception:
        buttons = []
    sender_name = ""
    try:
        sender = getattr(msg, "sender", None)
        sender_name = str(getattr(sender, "first_name", "") or getattr(sender, "title", "") or "")
    except Exception:
        pass
    return {
        "id": msg.id, "text": msg.message or "", "message": msg.message or "",
        "date": int(msg.date.timestamp()) if getattr(msg, "date", None) else 0,
        "outgoing": bool(getattr(msg, "out", False)),
        "is_self": bool(getattr(msg, "out", False)),
        "status": "sent" if getattr(msg, "out", False) else "read",
        "reply_to_msg_id": getattr(msg, "reply_to_msg_id", None),
        "sender_name": sender_name, "reply_to_sender": "", "reply_to_text": "",
        "forward_from": None,
        "media": {"type": type(msg.media).__name__} if getattr(msg, "media", None) else None,
        "edited": bool(getattr(msg, "edit_date", None)),
        "reactions": [], "poll": None, "buttons": buttons, "markup": "",
        "links": [], "entities": [], "webpage": None, "views": getattr(msg, "views", 0) or 0,
        "edit_date": int(msg.edit_date.timestamp()) if getattr(msg, "edit_date", None) else 0,
        "service": bool(getattr(msg, "action", None)), "call": None, "sender_name": sender_name,
    }


@app.get("/api/console/dialogs/{phone}")
async def console_dialogs(phone: str, limit: int = 100, offset: int = 0):
    digits = _digits(phone)
    client = await _authorized_client(digits) if _valid_phone(digits) else None
    if client is None:
        return _console_err("Session not found")
    me = await client.get_me()
    my_id = me.id if me else 0
    fetch_limit = min(max(limit + offset, 1), 500)
    collected = []
    for folder in (0, 1):
        try:
            collected.extend(await client.get_dialogs(limit=fetch_limit, folder=folder))
        except Exception:
            pass
    seen = set()
    rows = []
    for chat in collected:
        if chat.id in seen:
            continue
        seen.add(chat.id)
        row = _dialog_row(chat, my_id)
        if row:
            rows.append(row)
    page = rows[offset:offset + limit]
    return {"status": "success", "phone": digits, "dialogs": page,
            "limit": limit, "offset": offset, "has_more": len(page) >= limit,
            "next_offset_date": page[-1]["last_date"] if page else 0,
            "next_offset_id": 0, "next_offset_peer": page[-1]["id"] if page else ""}


@app.get("/api/console/chat-history/{phone}/{chat_id}")
async def console_chat_history(phone: str, chat_id: str, limit: int = 30, offset_id: int = 0):
    digits = _digits(phone)
    client = await _authorized_client(digits) if _valid_phone(digits) else None
    if client is None:
        return _console_err("Session not found")
    me = await client.get_me()
    entity = await _resolve_entity(client, chat_id)
    msgs = [m async for m in client.iter_messages(entity, limit=limit, offset_id=offset_id or 0)]
    return {"status": "success", "phone": digits, "chat_id": str(chat_id),
            "messages": [_message_row(m, me.id if me else 0) for m in msgs],
            "has_more": len(msgs) >= limit}


@app.get("/api/console/chat-info/{phone}/{chat_id}")
async def console_chat_info(phone: str, chat_id: str):
    digits = _digits(phone)
    client = await _authorized_client(digits) if _valid_phone(digits) else None
    if client is None:
        return _console_err("Session not found")
    entity = await _resolve_entity(client, chat_id)
    return {"status": "success", "id": getattr(entity, "id", chat_id),
            "title": getattr(entity, "title", None) or getattr(entity, "first_name", "") or "",
            "name": getattr(entity, "title", None) or getattr(entity, "first_name", "") or "",
            "username": getattr(entity, "username", None) or "",
            "type": type(entity).__name__}


@app.get("/api/console/contacts/{phone}")
async def console_contacts(phone: str, limit: int = 200):
    digits = _digits(phone)
    client = await _authorized_client(digits) if _valid_phone(digits) else None
    if client is None:
        return _console_err("Session not found")
    contacts = await client.get_contacts()
    rows = []
    for c in (contacts or [])[:limit]:
        rows.append({"id": getattr(c, "id", None), "first_name": getattr(c, "first_name", "") or "",
                       "last_name": getattr(c, "last_name", "") or "",
                       "username": getattr(c, "username", None) or "",
                       "phone": str(getattr(c, "phone", "") or "")})
    return {"status": "success", "phone": digits, "contacts": rows}


@app.post("/api/console/send")
async def console_send(req: SendReq):
    digits = _digits(req.phone)
    client = await _authorized_client(digits) if _valid_phone(digits) else None
    if client is None:
        return _console_err("Session not found")
    text = req.text or req.message
    if not text:
        return _console_err("Message is empty")
    entity = await _resolve_entity(client, req.chat_id)
    sent = await client.send_message(entity, text)
    return {"status": "success", "message": "Message sent",
            "id": getattr(sent, "id", None), "message_id": getattr(sent, "id", None)}


@app.post("/api/console/delete-message")
async def console_delete_message(req: DeleteMessageReq):
    digits = _digits(req.phone)
    client = await _authorized_client(digits) if _valid_phone(digits) else None
    if client is None:
        return _console_err("Session not found")
    entity = await _resolve_entity(client, req.chat_id)
    await client.delete_messages(entity, req.msg_id, revoke=bool(req.delete_for_everyone))
    return {"status": "success", "message": "Message deleted"}


@app.post("/api/console/forward")
async def console_forward(req: ForwardReq):
    digits = _digits(req.phone)
    client = await _authorized_client(digits) if _valid_phone(digits) else None
    if client is None:
        return _console_err("Session not found")
    src = await _resolve_entity(client, req.from_chat_id)
    dst = await _resolve_entity(client, req.to_chat_id)
    await client.forward_messages(dst, req.msg_id, from_peer=src)
    return {"status": "success", "message": "Message forwarded"}


@app.post("/api/console/read")
async def console_read(req: LoginReq):
    digits = _digits(req.phone)
    client = await _authorized_client(digits) if _valid_phone(digits) else None
    if client is None:
        return _console_err("Session not found")
    return {"status": "success", "message": "Marked read"}


@app.get("/api/console/events/{phone}")
async def console_events(request: Request, phone: str):
    async def gen():
        yield "event: ping\ndata: {}\n\n"
        while True:
            if await request.is_disconnected():
                break
            await asyncio.sleep(15)
            yield "event: ping\ndata: {}\n\n"
    return StreamingResponse(gen(), media_type="text/event-stream")


@app.get("/api/console/automation-logs")
async def console_automation_logs(limit: int = 200):
    return {"status": "success", "logs": []}


@app.get("/api/console/activity")
async def console_activity(limit: int = 300):
    return {"status": "success", "activity": [], "items": []}


@app.get("/api/console/dm-status")
async def console_dm_status():
    return {"status": "success", "running": False, "active": False,
            "sent": 0, "failed": 0, "total": 0, "progress": 0, "message": ""}


@app.get("/api/console/dm-groups")
async def console_dm_groups():
    return {"status": "success", "groups": []}


@app.get("/api/console/watchdog")
async def console_watchdog():
    return {"status": "success", "running": False, "state": "idle",
            "enabled": False, "watchdog": {"running": False, "state": "idle"}}


@app.get("/api/console/spam-monitor")
async def console_spam_monitor():
    return {"status": "success", "monitored": [], "spam": [], "healthy": [],
            "banned": [], "flagged": [], "accounts": []}


@app.get("/api/console/free-proxy-progress")
async def console_free_proxy_progress():
    return {"status": "success", "progress": {"status": "idle", "tested": 0,
            "working": 0, "failed": 0, "percent": 0, "error": None}}


@app.get("/api/console/custom-proxies")
async def console_get_custom_proxies():
    lines = await _get_setting("custom_proxy_lines", [])
    text = "\n".join(str(x) for x in lines) if isinstance(lines, list) else str(lines or "")
    return {"status": "success", "text": text, "proxies": lines if isinstance(lines, list) else []}


@app.post("/api/console/custom-proxies")
async def console_save_custom_proxies(req: CustomProxiesReq):
    lines = [ln.strip() for ln in (req.text or "").splitlines() if ln.strip()]
    await _set_setting("custom_proxy_lines", lines)
    return _console_ok("Proxies saved", count=len(lines))


@app.delete("/api/console/custom-proxies")
async def console_clear_custom_proxies():
    await _set_setting("custom_proxy_lines", [])
    return _console_ok("Proxies cleared", count=0)


@app.get("/api/console/operations/{operation_id}")
async def console_operation(operation_id: str):
    return {"status": "success", "operation_id": operation_id, "state": "completed"}


@app.get("/api/audit/summary")
async def audit_summary():
    return {"status": "success", "total": 0, "total_accounts": 0, "accounts": 0,
            "scraped": 0, "buckets": {}, "statuses": {}}


@app.get("/api/audit/accounts")
async def audit_accounts():
    return {"status": "success", "accounts": [], "items": [], "rows": [],
            "total": 0, "count": 0}


@app.get("/api/audit/status")
async def audit_status():
    return {"status": "success", "running": False, "state": "idle"}


@app.api_route("/api/console/{path:path}", methods=["GET", "POST", "PUT", "PATCH", "DELETE"])
async def console_fallback(path: str):
    return _console_err("Not available in telegram-login-chelsea (login service only)")


@app.api_route("/api/audit/{path:path}", methods=["GET", "POST", "PUT", "PATCH", "DELETE"])
async def audit_fallback(path: str):
    return _console_err("Audit engine is not available in telegram-login-chelsea (login service only)")


# ── Existing TG Gateway frontend (frontend/dist, copied from Bot-master) ──
# Served at /dashboard/ exactly like the suite bot does. Mounted last so
# it cannot shadow the API routes above.
WEB_VIEW_DIR = Path(__file__).resolve().parent / "frontend" / "dist"


class _NoCacheStaticFiles(StaticFiles):
    def file_response(self, *args, **kwargs):
        response = super().file_response(*args, **kwargs)
        response.headers["Cache-Control"] = "no-store, max-age=0"
        response.headers["Pragma"] = "no-cache"
        return response


if WEB_VIEW_DIR.is_dir():
    app.mount("/dashboard", _NoCacheStaticFiles(directory=str(WEB_VIEW_DIR), html=True), name="dashboard")
else:
    logger.warning("frontend/dist is missing — /dashboard will 404")


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=PORT, log_level="info", workers=1)
