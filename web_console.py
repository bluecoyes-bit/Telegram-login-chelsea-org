#!/usr/bin/env python3
"""
Filename: web_console.py
"""

import io
import base64
import os
import re
import json
import hashlib
import logging
import asyncio
import uuid
import hmac
from pathlib import Path
from typing import Optional, List, Dict, Any
import datetime
import time
from contextlib import asynccontextmanager
from collections import OrderedDict, deque
from fastapi import APIRouter, Depends, HTTPException, Header, Request, Query, status, UploadFile, File, Form, Body
from fastapi.routing import APIRoute
from fastapi.responses import JSONResponse, StreamingResponse, Response
from pydantic import BaseModel, Field, validator
from telethon import TelegramClient
from telethon.errors import (
    UserAlreadyParticipantError,
    AuthKeyDuplicatedError,
    FloodWaitError,
    RPCError,
    PasswordHashInvalidError,
    EmailVerifyExpiredError,
    EmailUnconfirmedError,
)
from telethon.tl.functions.channels import JoinChannelRequest, GetFullChannelRequest, GetParticipantsRequest
from telethon.tl.functions.contacts import SearchRequest, GetContactsRequest, BlockRequest
from telethon.tl.functions.messages import (
    GetFullChatRequest, ImportChatInviteRequest, CheckChatInviteRequest,
    SendReactionRequest, SendVoteRequest, SetTypingRequest, UpdatePinnedMessageRequest,
)
from telethon.tl.functions.account import (
    GetAuthorizationsRequest,
    UpdateNotifySettingsRequest,
    UpdateProfileRequest,
    UpdatePasswordSettingsRequest,
    GetPasswordSettingsRequest,
    GetPasswordRequest,
    VerifyEmailRequest,
    SendVerifyEmailCodeRequest,
    CancelPasswordEmailRequest,
    ResetAuthorizationRequest,
    ResetWebAuthorizationsRequest,
    ResendPasswordEmailRequest,
    ConfirmPasswordEmailRequest,
    UpdateUsernameRequest,
    CheckUsernameRequest,
    GetPrivacyRequest,
    SetPrivacyRequest,
)
from telethon import password as _tg_password
from telethon.tl import types as _tg_types
from telethon.tl.functions.photos import UploadProfilePhotoRequest, DeletePhotosRequest
from telethon.tl.types import (
    Channel, Chat, ChannelParticipantCreator, ChannelParticipantAdmin,
    ChannelParticipantsSearch,
    MessageMediaPhoto, MessageMediaDocument
)
from telethon.tl.types import (
    MessageMediaPhoto,
    MessageMediaDocument,
    MessageMediaWebPage,
    DocumentAttributeFilename,
    DocumentAttributeAudio,
    DocumentAttributeVideo,
    DocumentAttributeAnimated,
    DocumentAttributeSticker,
    ReactionEmoji,
    SendMessageTypingAction,
    InputNotifyPeer,
    InputPeerNotifySettings,
    MessageService,
    MessageActionPhoneCall,
)
from telethon.utils import get_peer_id

from config import CONFIG
from resource_manager import (
    ProxyManager,
    ProxyLeaseManager,
    AccountLeaseManager,
    AccountState,
    TERMINAL_DB_STATUSES,
    ELIGIBLE_DB_STATUSES,
    SessionManager,
    SessionAlreadyOwnedError,
    SessionLifecycleState,
    SessionLease,
)
from exception_classifier import ErrorCategory, classify_exception, ConnectionResult
from database import is_module_rest_active, is_spam_park_active

# =====================================================================
# 🔒 SECURITY CONSTANTS & CONFIGURATION
# =====================================================================
# Pagination defaults
DEFAULT_PAGE_LIMIT = 50
MAX_PAGE_LIMIT = 500
MEMBER_LIST_CAP = 10000

# Request size limits
MAX_MESSAGE_LENGTH = 4096
MAX_TARGETS_PER_REQUEST = 100

# Rate limiting (already defined below, constants here for clarity)
RATE_LIMIT_WINDOW = 60
RATE_LIMIT_MAX = 60
RATE_LIMIT_MAX_BUCKETS = 4096

# Background task tracking
_background_tasks: set = set()
_operations: Dict[str, Dict[str, Any]] = {}  # operation_id -> metadata

# Phone validation regex (E.164 format without +)
PHONE_REGEX = re.compile(r'^\d{10,15}$')

def validate_phone(phone: str) -> str:
    """Validate and normalize phone number. Returns cleaned phone or raises HTTPException."""
    clean = phone.replace("+", "").replace(" ", "").replace("-", "").replace("(", "").replace(")", "")
    if not PHONE_REGEX.match(clean):
        raise HTTPException(status_code=400, detail="Invalid phone number format")
    return clean

def validate_chat_id(chat_id: str) -> str:
    """Validate chat_id - can be numeric ID or username."""
    if not chat_id or not chat_id.strip():
        raise HTTPException(status_code=400, detail="chat_id is required")
    return chat_id.strip()

def validate_limit(limit: int, default: int = DEFAULT_PAGE_LIMIT, maximum: int = MAX_PAGE_LIMIT) -> int:
    """Validate pagination limit."""
    if limit <= 0:
        return default
    return min(limit, maximum)

def validate_offset(offset: int) -> int:
    """Validate pagination offset."""
    return max(0, offset)

def sanitize_error_message(e: Exception) -> str:
    """Return a safe error message without internal details."""
    return "Operation failed"


def _flood_response(e: FloodWaitError) -> JSONResponse:
    seconds = int(getattr(e, "seconds", 0) or 1)
    return JSONResponse(
        status_code=429,
        content={
            "status": "error",
            "reason": f"Flood wait {seconds}s",
            "detail": f"Flood wait {seconds}s",
            "retry_after": seconds,
        },
        headers={"Retry-After": str(seconds)},
    )


_dialogs_page_cache: Dict[str, tuple] = {}
_MEDIA_DIR = Path(__file__).resolve().parent / "cache" / "media"
_MEDIA_TTL = 5 * 86400
_MEDIA_MEM_MAX = 128
_media_mem: "OrderedDict[str, tuple]" = OrderedDict()
_media_sem = asyncio.Semaphore(3)
_media_flood_until = 0.0

# =====================================================================
# 📦 PYDANTIC MODELS (with validation)
# =====================================================================
class SendMessageRequest(BaseModel):
    phone: str = Field(..., min_length=10, max_length=15)
    chat_id: str = Field(..., min_length=1)
    message: str = ""
    text: str = ""
    reply_to: Optional[int] = None
    edit_id: Optional[int] = None
    
    @validator('phone')
    def validate_phone_format(cls, v):
        return validate_phone(v)
    
    @validator('message', 'text')
    def validate_message_length(cls, v):
        if v and len(v) > MAX_MESSAGE_LENGTH:
            raise ValueError(f"Message exceeds maximum length of {MAX_MESSAGE_LENGTH}")
        return v

class MassActionRequest(BaseModel):
    target_channel: str = Field(..., min_length=1, max_length=256)

class JoinActionRequest(BaseModel):
    phone: str = Field(..., min_length=10, max_length=15)
    chat_id: str = Field(..., min_length=1)
    
    @validator('phone')
    def validate_phone_format(cls, v):
        return validate_phone(v)

class SmartRouteRequest(BaseModel):
    phone: str = Field(..., min_length=10, max_length=15)
    target: str = Field(..., min_length=1, max_length=256)
    
    @validator('phone')
    def validate_phone_format(cls, v):
        return validate_phone(v)

class ForwardMessageRequest(BaseModel):
    phone: str = Field(..., min_length=10, max_length=15)
    from_chat_id: str = Field(..., min_length=1)
    to_chat_id: str = Field(..., min_length=1)
    msg_id: int = Field(..., gt=0)
    
    @validator('phone')
    def validate_phone_format(cls, v):
        return validate_phone(v)

class DeleteMessageRequest(BaseModel):
    phone: str = Field(..., min_length=10, max_length=15)
    chat_id: str = Field(..., min_length=1)
    msg_id: int = Field(..., gt=0)
    delete_for_everyone: bool = False
    
    @validator('phone')
    def validate_phone_format(cls, v):
        return validate_phone(v)

class CaptchaLinkRequest(BaseModel):
    phone: str = Field(..., min_length=10, max_length=15)
    chat_id: str = Field(..., min_length=1)
    message_id: int = Field(..., gt=0)

    @validator('phone')
    def validate_phone_format(cls, v):
        return validate_phone(v)

class ButtonClickRequest(BaseModel):
    phone: str = Field(..., min_length=10, max_length=15)
    chat_id: str = Field(..., min_length=1)
    message_id: int = Field(..., gt=0)
    row: int = Field(0, ge=0, le=20)
    col: int = Field(0, ge=0, le=8)

    @validator('phone')
    def validate_phone_format(cls, v):
        return validate_phone(v)


class RequestPeerShareRequest(BaseModel):
    phone: str = Field(..., min_length=10, max_length=15)
    chat_id: str = Field(..., min_length=1)
    message_id: int = Field(..., gt=0)
    button_id: int = Field(..., ge=0)
    peer_ids: list[str] = Field(..., min_length=1, max_length=10)

    @validator('phone')
    def validate_phone_format(cls, v):
        return validate_phone(v)

class PaginationParams(BaseModel):
    limit: int = Field(default=DEFAULT_PAGE_LIMIT, ge=1, le=MAX_PAGE_LIMIT)
    offset: int = Field(default=0, ge=0)


class ReadChatRequest(BaseModel):
    phone: str = Field(..., min_length=10, max_length=15)
    chat_id: str = Field(..., min_length=1)
    max_id: int = Field(0, ge=0)

    @validator("phone")
    def validate_phone_format(cls, v):
        return validate_phone(v)


class TypingRequest(BaseModel):
    phone: str = Field(..., min_length=10, max_length=15)
    chat_id: str = Field(..., min_length=1)

    @validator("phone")
    def validate_phone_format(cls, v):
        return validate_phone(v)


class ReactMessageRequest(BaseModel):
    phone: str = Field(..., min_length=10, max_length=15)
    chat_id: str = Field(..., min_length=1)
    msg_id: int = Field(..., gt=0)
    reaction: str = Field("👍", min_length=1, max_length=16)

    @validator("phone")
    def validate_phone_format(cls, v):
        return validate_phone(v)


class MuteChatRequest(BaseModel):
    phone: str = Field(..., min_length=10, max_length=15)
    chat_id: str = Field(..., min_length=1)
    mute: bool = True

    @validator("phone")
    def validate_phone_format(cls, v):
        return validate_phone(v)


class PinMessageRequest(BaseModel):
    phone: str = Field(..., min_length=10, max_length=15)
    chat_id: str = Field(..., min_length=1)
    msg_id: int = Field(..., gt=0)
    pin: bool = True

    @validator("phone")
    def validate_phone_format(cls, v):
        return validate_phone(v)


class PollVoteMessageRequest(BaseModel):
    phone: str = Field(..., min_length=10, max_length=15)
    chat_id: str = Field(..., min_length=1)
    msg_id: int = Field(..., gt=0)
    option: int = Field(1, ge=1, le=20)

    @validator("phone")
    def validate_phone_format(cls, v):
        return validate_phone(v)
        

# =====================================================================
# 🚀 ROUTER & DB INITIALIZATION
# =====================================================================
logger = logging.getLogger("WebConsoleModule")
class ActivityRoute(APIRoute):
    """Record every console call for the Logs page, except the log read itself."""

    def get_route_handler(self):
        original = super().get_route_handler()

        async def custom(request: Request):
            started = time.time()
            path = request.url.path
            try:
                response = await original(request)
            except Exception as exc:
                if path != "/api/console/activity":
                    parts = [part for part in path.split("/") if part and not part.isdigit()]
                    _record_activity(parts[-1] if parts else request.method, path, "error", (time.time() - started) * 1000, type(exc).__name__)
                raise
            if path != "/api/console/activity":
                parts = [part for part in path.split("/") if part and not part.isdigit()]
                _record_activity(
                    parts[-1] if parts else request.method.lower(),
                    path,
                    str(getattr(response, "status_code", "")),
                    (time.time() - started) * 1000,
                )
            return response

        return custom


console_router = APIRouter(route_class=ActivityRoute)
_db = None
_session_manager = None

# ── Web API security ──
# Tracked background tasks so fire‑and‑forget work is cancellable on shutdown
_background_tasks: set = set()

# Operation tracking for long-running operations
_operations: Dict[str, Dict[str, Any]] = {}

# Lightweight per-IP sliding-window rate limiter for console endpoints
_RATE_LIMIT_WINDOW = 60          # seconds
_RATE_LIMIT_MAX = 60             # requests per window per IP
_rate_buckets: dict = {}
_RATE_LIMIT_MAX_BUCKETS = 4096   # hard cap so the dict stays bounded


def _rate_limited(client_ip: str) -> None:
    """Enforce a simple bounded sliding-window rate limit per client IP."""
    now = time.time()
    # opportunistically prune stale buckets to keep the dict bounded
    if len(_rate_buckets) > _RATE_LIMIT_MAX_BUCKETS:
        stale = [k for k, (ws, _c) in _rate_buckets.items() if now - ws > _RATE_LIMIT_WINDOW]
        for k in stale:
            _rate_buckets.pop(k, None)
    ws, count = _rate_buckets.get(client_ip, (now, 0))
    if now - ws > _RATE_LIMIT_WINDOW:
        ws = now
        count = 0
    count += 1
    _rate_buckets[client_ip] = (ws, count)
    if count > _RATE_LIMIT_MAX:
        raise HTTPException(status_code=429, detail="Too many requests")


def verify_api_token(supplied: str, configured: str) -> bool:
    """Constant‑time comparison of API tokens.

    Returns ``True`` if both strings are non‑empty and match exactly.
    """
    if not supplied or not configured:
        return False
    return hmac.compare_digest(
        supplied.encode("utf-8"),
        configured.encode("utf-8"),
    )


def ensure_api_token(
    request: Request,
    authorization: Optional[str] = Header(default=None),
    x_api_token: Optional[str] = Header(default=None),
) -> None:
    """Require a valid ``WEB_API_TOKEN`` on every console route.

    The function is fail‑closed: if the token is missing, empty or does not match
    the configured value an HTTP 401/403 is raised. If no token is set in the
    configuration a 503 is returned to avoid accidental exposure of the API.

    Authorization model: single-admin token. All authenticated requests have
    full administrative access. No multi-user RBAC is implemented.
    """
    client_ip = request.client.host if request.client else "unknown"
    _rate_limited(client_ip)
    token = str(CONFIG.get("WEB_API_TOKEN", "") or "").strip()
    if not token:
        raise HTTPException(
            status_code=503,
            detail="WEB_API_TOKEN is not configured. Set WEB_API_TOKEN to secure this API.",
        )
    provided = ""
    if authorization and authorization.lower().startswith("bearer "):
        provided = authorization[7:].strip()
    elif x_api_token:
        provided = x_api_token.strip()
    else:
        provided = str(request.query_params.get("token") or "").strip()
    if not verify_api_token(provided, token):
        raise HTTPException(status_code=401, detail="Invalid or missing API token")


# Apply authentication + rate limiting to every console route.
console_router.dependencies = [Depends(ensure_api_token)]


def shutdown_background_tasks() -> None:
    """Cancel and await tracked console background tasks.
    
    Idempotent: safe to call multiple times.
    """
    global _background_tasks
    pending = list(_background_tasks)
    _background_tasks.clear()
    for t in pending:
        t.cancel()
    try:
        loop = asyncio.get_event_loop()
        if loop.is_running():
            if pending:
                loop.create_task(_wait_background_tasks(pending))
            loop.create_task(_close_all_web_holds())
        else:
            if pending:
                loop.run_until_complete(_wait_background_tasks(pending))
            loop.run_until_complete(_close_all_web_holds())
    except RuntimeError:
        pass


async def _wait_background_tasks(tasks) -> None:
    for t in tasks:
        try:
            await t
        except asyncio.CancelledError:
            pass
        except Exception:
            pass


def _register_task(task: asyncio.Task, operation_id: str, meta: Dict[str, Any]) -> None:
    """Register a background task with operation metadata."""
    _background_tasks.add(task)
    _operations[operation_id] = {
        **meta,
        "started_at": time.time(),
        "state": "running",
    }
    
    def _done(t: asyncio.Task) -> None:
        _background_tasks.discard(t)
        op_meta = _operations.get(operation_id, {})
        if not t.cancelled():
            exc = t.exception()
            if exc:
                logger.exception("WEB_BACKGROUND_TASK_FAILED", exc_info=exc)
                _operations[operation_id] = {**op_meta, "state": "failed", "error": sanitize_error_message(exc)}
            else:
                _operations[operation_id] = {**op_meta, "state": "completed"}
        else:
            _operations[operation_id] = {**op_meta, "state": "cancelled"}

    task.add_done_callback(_done)


def get_operation_status(operation_id: str) -> Optional[Dict[str, Any]]:
    """Get status of a background operation."""
    return _operations.get(operation_id)


def init_console_db(db_instance):
    """Initializes the database reference link for backend APIs."""
    global _db
    _db = db_instance
    logger.info("Web console database initialized.")
    return console_router


def init_console_session_manager(session_manager_instance):
    """Initializes the SessionManager reference for centralized client creation."""
    global _session_manager
    _session_manager = session_manager_instance


def setup_console_routes(db_instance):
    """Alias placeholder to satisfy pre-existing system loop bindings."""
    return init_console_db(db_instance)

# =====================================================================
# 📋 SESSION-ROUTED CLIENT ACCESS (via SessionManager)
# =====================================================================
# Dashboard traffic used to acquire+disconnect a Telegram client on every
# HTTP call. That caused SessionAlreadyOwnedError/409, empty entity caches
# (PeerUser ValueError), and ping fighting profile/dialogs. Keep one live
# client per phone and serialize work on that client instead.

WEB_HOLD_IDLE_SECONDS = 90.0
WEB_HOLD_MAX = 3
WEB_ACQUIRE_TIMEOUT = 25.0
# A leased free proxy can pass its pool test and still be dead by the time an
# account uses it. Bound each connect / first-RPC check and retry on a fresh
# proxy instead of failing the whole request on the first bad one.
WEB_CONNECT_TIMEOUT = 12.0
WEB_LINK_CHECK_TIMEOUT = 12.0
WEB_CONNECT_ATTEMPTS = 3
WEB_MODULE = "web_console"
WEB_WORKER = "dashboard"


class _WebHold:
    __slots__ = ("cm", "lease", "client", "last_used")

    def __init__(self, cm, lease, client):
        self.cm = cm
        self.lease = lease
        self.client = client
        self.last_used = time.time()


_web_holds: Dict[str, _WebHold] = {}
_web_phone_locks: Dict[str, asyncio.Lock] = {}
_web_reaper_started = False


def _lock_for_phone(phone: str) -> asyncio.Lock:
    return _web_phone_locks.setdefault(phone, asyncio.Lock())


def _is_web_owner(owner: Optional[str], worker_id: Optional[str] = None) -> bool:
    if not owner:
        return False
    if owner == f"{WEB_MODULE}:{WEB_WORKER}":
        return True
    return str(owner).startswith(f"{WEB_MODULE}:")


class _AdoptedHoldCM:
    """Release an already-owned SessionManager lease when the web hold is dropped."""

    __slots__ = ("_sm", "_lease")

    def __init__(self, session_manager, lease):
        self._sm = session_manager
        self._lease = lease

    async def __aexit__(self, exc_type, exc, tb):
        lease = self._lease
        self._lease = None
        if lease is not None:
            await self._sm.release_lease(lease)


def _ensure_web_hold_reaper() -> None:
    global _web_reaper_started
    if _web_reaper_started:
        return
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        return
    _web_reaper_started = True
    task = loop.create_task(_web_hold_reaper())
    _register_task(task, "web-hold-reaper", {"action": "reaper"})


async def _close_web_hold(phone: str, hold: Optional[_WebHold] = None) -> None:
    current = _web_holds.get(phone)
    if hold is None:
        hold = current
    if hold is None:
        return
    if current is hold:
        _web_holds.pop(phone, None)
    try:
        await hold.cm.__aexit__(None, None, None)
    except Exception:
        logger.debug("WEB_HOLD_RELEASE_FAILED phone=%s", phone, exc_info=True)


async def _close_all_web_holds() -> None:
    for phone in list(_web_holds.keys()):
        await _close_web_hold(phone)


async def _evict_other_web_holds(keep_phone: str) -> None:
    """Dashboard uses one account at a time — drop other held clients."""
    for phone in list(_web_holds.keys()):
        if phone == keep_phone:
            continue
        async with _lock_for_phone(phone):
            hold = _web_holds.get(phone)
            if hold is not None:
                await _close_web_hold(phone, hold)


async def _evict_excess_web_holds(keep_phone: str) -> None:
    """Keep a warm pool of recently used phones; drop LRU beyond WEB_HOLD_MAX."""
    extras = sorted(
        ((hold.last_used, phone) for phone, hold in list(_web_holds.items()) if phone != keep_phone),
        key=lambda item: item[0],
    )
    keep_slots = max(WEB_HOLD_MAX - 1, 0)
    drop = extras if keep_slots <= 0 else extras[:-keep_slots] if len(extras) > keep_slots else []
    for _, phone in drop:
        async with _lock_for_phone(phone):
            hold = _web_holds.get(phone)
            if hold is not None:
                await _close_web_hold(phone, hold)


async def _web_hold_reaper() -> None:
    try:
        while True:
            await asyncio.sleep(15)
            now = time.time()
            idle = [
                phone for phone, hold in list(_web_holds.items())
                if now - hold.last_used >= WEB_HOLD_IDLE_SECONDS
            ]
            for phone in idle:
                lock = _lock_for_phone(phone)
                if lock.locked():
                    continue
                async with lock:
                    hold = _web_holds.get(phone)
                    if hold and time.time() - hold.last_used >= WEB_HOLD_IDLE_SECONDS:
                        await _close_web_hold(phone, hold)
    except asyncio.CancelledError:
        await _close_all_web_holds()
        raise


async def _ensure_connected(client, clean_phone: str) -> None:
    try:
        if client is not None and not client.is_connected():
            await asyncio.wait_for(client.connect(), timeout=WEB_CONNECT_TIMEOUT)
    except HTTPException:
        raise
    except Exception as err:
        raise HTTPException(
            status_code=503,
            detail=f"Telegram session offline for +{clean_phone}",
        ) from err


async def _verify_link(client, clean_phone: str) -> None:
    """First RPC through a freshly leased proxy.

    A proxy can accept the TCP connect and then drop the MTProto stream, which
    otherwise only surfaces later as "Cannot send requests while disconnected".
    Any transport failure (reset, timeout, IncompleteReadError, proxy protocol
    error, ...) becomes a 503 so the caller can rotate to another proxy. Only
    Telegram RPC errors (auth key / account state) are left for the endpoint to
    classify as before.
    """
    try:
        await asyncio.wait_for(client.get_me(), timeout=WEB_LINK_CHECK_TIMEOUT)
    except RPCError:
        logger.debug("WEB_LINK_CHECK_RPC_ERROR phone=%s", clean_phone, exc_info=True)
    except Exception as err:
        raise HTTPException(
            status_code=503,
            detail=f"Telegram session offline for +{clean_phone}",
        ) from err


async def _adopt_existing_web_client(clean_phone: str) -> Optional[_WebHold]:
    peek = await _session_manager.peek_session(clean_phone)
    if not peek.get("has_client") or not _is_web_owner(peek.get("owner"), peek.get("worker_id")):
        return None
    lease = await _session_manager.snapshot_lease(clean_phone)
    if lease is None or lease.client is None:
        return None
    hold = _WebHold(_AdoptedHoldCM(_session_manager, lease), lease, lease.client)
    try:
        await _ensure_connected(hold.client, clean_phone)
    except HTTPException:
        # Orphaned client whose proxy dropped: free it so a fresh proxy is leased.
        lease.proxy_should_cooldown = True
        await hold.cm.__aexit__(None, None, None)
        return None
    _web_holds[clean_phone] = hold
    logger.info("WEB_HOLD_ADOPTED phone=%s owner=%s", clean_phone, peek.get("owner"))
    return hold


@asynccontextmanager
async def managed_web_session(phone: str):
    """Yield a connected Telethon client for dashboard work.

    Production SessionManager: reuse one live lease per phone (entity cache
    survives profile → dialogs → chat-history). Test fakes keep acquire/release
    per call so existing collision tests stay valid.
    """
    if not _session_manager:
        raise RuntimeError("SessionManager not initialized for web console")
    clean_phone = validate_phone(phone)

    if not isinstance(_session_manager, SessionManager):
        try:
            async with _session_manager.acquire(
                clean_phone,
                module="web_console",
                auto_release=True,
            ) as lease:
                if not lease:
                    raise HTTPException(
                        status_code=409,
                        detail=f"Session unavailable for +{clean_phone} (busy or terminal)",
                    )
                yield lease.client, lease
        except HTTPException:
            raise
        except SessionAlreadyOwnedError:
            raise HTTPException(
                status_code=409,
                detail=f"Session busy for +{clean_phone}",
            )
        return

    _ensure_web_hold_reaper()
    await _evict_excess_web_holds(clean_phone)
    lock = _lock_for_phone(clean_phone)
    async with lock:
        hold = _web_holds.get(clean_phone)
        if hold is not None and hold.client is None:
            await _close_web_hold(clean_phone, hold)
            hold = None

        if hold is not None:
            try:
                await _ensure_connected(hold.client, clean_phone)
            except HTTPException:
                # Reconnect through the same proxy failed: rest it, lease another.
                hold.lease.proxy_should_cooldown = True
                await _close_web_hold(clean_phone, hold)
                hold = None

        if hold is None:
            hold = await _adopt_existing_web_client(clean_phone)

        if hold is None:
            last_detail = f"Session unavailable for +{clean_phone}"
            connect_failures = 0
            for attempt in range(8):
                await _session_manager.clear_account_cooldown(clean_phone)
                peek = await _session_manager.peek_session(clean_phone)
                if peek.get("has_client") and _is_web_owner(peek.get("owner"), peek.get("worker_id")):
                    hold = await _adopt_existing_web_client(clean_phone)
                    if hold is not None:
                        break
                if peek.get("owned") and not _is_web_owner(peek.get("owner"), peek.get("worker_id")):
                    last_detail = f"Session busy for +{clean_phone} (owner={peek.get('owner')})"
                    logger.warning(
                        "WEB_SESSION_WAIT phone=%s owner=%s lifecycle=%s attempt=%s",
                        clean_phone, peek.get("owner"), peek.get("lifecycle"), attempt + 1,
                    )
                    await asyncio.sleep(min(1.2 * (attempt + 1), 6.0))
                    continue
                cm = _session_manager.acquire(
                    clean_phone,
                    module=WEB_MODULE,
                    worker_id=WEB_WORKER,
                    timeout=WEB_ACQUIRE_TIMEOUT,
                    # The hold owns the lease: closing it (idle reaper, account
                    # switch, failed connect) must release session + proxy.
                    auto_release=True,
                )
                try:
                    lease = await cm.__aenter__()
                except SessionAlreadyOwnedError:
                    peek = await _session_manager.peek_session(clean_phone)
                    last_detail = f"Session busy for +{clean_phone} (owner={peek.get('owner')})"
                    logger.warning(
                        "WEB_SESSION_OWNED phone=%s owner=%s lifecycle=%s attempt=%s",
                        clean_phone, peek.get("owner"), peek.get("lifecycle"), attempt + 1,
                    )
                    if peek.get("has_client") and _is_web_owner(peek.get("owner"), peek.get("worker_id")):
                        hold = await _adopt_existing_web_client(clean_phone)
                        if hold is not None:
                            break
                    await asyncio.sleep(min(1.2 * (attempt + 1), 6.0))
                    continue
                if not lease or lease.client is None:
                    last_detail = f"Session unavailable for +{clean_phone} (busy or terminal)"
                    try:
                        await cm.__aexit__(None, None, None)
                    except Exception:
                        logger.debug("WEB_HOLD_EMPTY_LEASE_EXIT phone=%s", clean_phone, exc_info=True)
                    if peek.get("lifecycle") in ("terminal", "quarantined"):
                        break
                    await asyncio.sleep(0.8 * (attempt + 1))
                    continue
                try:
                    await _ensure_connected(lease.client, clean_phone)
                    await _verify_link(lease.client, clean_phone)
                except HTTPException as exc:
                    # Dead proxy: rest it, release the session and retry on another.
                    lease.proxy_should_cooldown = True
                    lease.proxy_cooldown_reason = "web_connect_failed"
                    connect_failures += 1
                    logger.warning(
                        "WEB_PROXY_CONNECT_FAILED phone=%s attempt=%s/%s proxy=%s cause=%s",
                        clean_phone, connect_failures, WEB_CONNECT_ATTEMPTS,
                        _session_manager._safe_proxy_label(lease.proxy_url),
                        repr(exc.__cause__)[:120] if exc.__cause__ else "-",
                    )
                    try:
                        await cm.__aexit__(None, None, None)
                    except Exception:
                        logger.debug("WEB_HOLD_ROLLBACK_FAILED phone=%s", clean_phone, exc_info=True)
                    await _session_manager.clear_account_cooldown(clean_phone)
                    if connect_failures >= WEB_CONNECT_ATTEMPTS:
                        raise exc
                    continue
                except BaseException:
                    try:
                        await cm.__aexit__(None, None, None)
                    except Exception:
                        logger.debug("WEB_HOLD_ROLLBACK_FAILED phone=%s", clean_phone, exc_info=True)
                    raise
                hold = _WebHold(cm, lease, lease.client)
                _web_holds[clean_phone] = hold
                break
            if hold is None:
                raise HTTPException(status_code=409, detail=last_detail)

        hold.last_used = time.time()
        try:
            yield hold.client, hold.lease
        finally:
            hold.last_used = time.time()

# Helper to safely parse chat IDs (handles negative IDs for groups/channels)
def parse_chat_id(chat_id_str: str):
    return int(chat_id_str) if chat_id_str.lstrip('-').isdigit() else chat_id_str


async def resolve_peer(client, chat_id_str):
    """Resolve a dialog id/username to a Telethon entity.

    Each web request uses a fresh client, so access hashes from a previous
    get_dialogs() call are not in cache. Fall back to scanning dialogs.
    """
    parsed = parse_chat_id(chat_id_str)
    try:
        return await client.get_entity(parsed)
    except (ValueError, TypeError):
        pass
    dialogs = await client.get_dialogs(limit=200)
    if isinstance(parsed, int):
        for dialog in dialogs:
            if dialog.id == parsed:
                return dialog.entity
    try:
        return await client.get_entity(parsed)
    except (ValueError, TypeError):
        raise HTTPException(status_code=404, detail="Chat not found")


activity_events = deque(maxlen=500)


def _record_activity(action: str, target: str, result: str, duration_ms: float = 0.0, error: str = "", detail: str = "") -> None:
    """Keep a short in-memory trail the Logs page can read."""
    ist = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(hours=5, minutes=30)
    activity_events.append({
        "time": ist.strftime("%Y-%m-%d %H:%M:%S"),
        "action": str(action or "")[:80],
        "target": str(target or "")[:160],
        "result": str(result or "")[:80],
        "duration_ms": round(float(duration_ms or 0), 1),
        "error": str(error or "")[:80],
        "detail": str(detail or "")[:240],
    })


def _audit_log(endpoint: str, operation_id: str, action: str, target: str, result: str, duration: float, error_category: Optional[str] = None) -> None:
    """Structured audit log for sensitive administrative actions."""
    logger.info(
        "WEB_AUDIT | endpoint=%s | operation_id=%s | action=%s | target=%s | result=%s | duration_ms=%.2f | error_category=%s",
        endpoint, operation_id, action, target, result, duration * 1000, error_category or "none"
    )

# =====================================================================
# 📒 CORE ENDPOINTS
# =====================================================================
@console_router.get("/api/console/accounts")
async def api_console_accounts(
    limit: int = Query(DEFAULT_PAGE_LIMIT, ge=1, le=MAX_PAGE_LIMIT),
    offset: int = Query(0, ge=0),
):
    operation_id = uuid.uuid4().hex
    start = time.time()
    global _db
    if not _db:
        _audit_log("/api/console/accounts", operation_id, "list_accounts", "all", "error_db_uninitialized", time.time() - start)
        raise HTTPException(status_code=503, detail="Database uninitialized")
    try:
        accounts = await _db.get_all_suite_sessions()
        catalog = []
        for acc in accounts:
            phone = "".join(c for c in str(acc.get("phone") or "") if c.isdigit())
            if not phone:
                continue
            session_token = str(acc.get("session_string") or acc.get("session") or "").strip()
            stamp = acc.get("authenticated_at") or acc.get("timestamp") or acc.get("last_updated")
            today = False
            if isinstance(stamp, datetime.datetime):
                if stamp.tzinfo is None:
                    stamp = stamp.replace(tzinfo=datetime.timezone.utc)
                start_day = datetime.datetime.now(datetime.timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
                today = stamp >= start_day
            catalog.append({
                "phone": phone,
                "first_name": acc.get("first_name") or acc.get("username") or acc.get("device_model") or f"Session {phone[-4:]}",
                "username": acc.get("username") or "",
                "status": str(acc.get("status") or "pending").lower(),
                "is_restricted": bool(acc.get("is_restricted", False)),
                "dc_id": acc.get("dc_id", None),
                "has_session": len(session_token) > 10,
                "spam_bot": is_spam_park_active(acc),
                "adder_spam": is_module_rest_active(acc, "adder"),
                "dm_spam": is_module_rest_active(acc, "dmsender"),
                "today": today,
                "spam_until": str(acc.get("spam_until") or ""),
            })
        catalog.sort(key=lambda a: (0 if a["status"] == "active" else 1, a["first_name"].lower(), a["phone"]))
        total = len(catalog)
        paginated = catalog[offset:offset + limit]
        _audit_log("/api/console/accounts", operation_id, "list_accounts", f"{len(paginated)}/{total}", "success", time.time() - start)
        return {"accounts": paginated, "total": total, "limit": limit, "offset": offset}
    except Exception as e:
        _audit_log("/api/console/accounts", operation_id, "list_accounts", "all", "error", time.time() - start, (classify_exception(e).category.name if isinstance(classify_exception(e), ConnectionResult) else type(e).__name__))
        logger.exception("Failed to list accounts")
        raise HTTPException(status_code=500, detail=sanitize_error_message(e))

@console_router.get("/api/console/contacts/{phone}")
async def api_console_contacts(
    phone: str,
    limit: int = Query(DEFAULT_PAGE_LIMIT, ge=1, le=MAX_PAGE_LIMIT),
    offset: int = Query(0, ge=0),
):
    operation_id = uuid.uuid4().hex
    start = time.time()
    global _db
    if not _db:
        _audit_log("/api/console/contacts", operation_id, "get_contacts", phone, "error_db_uninitialized", time.time() - start)
        raise HTTPException(status_code=503, detail="Database uninitialized")
    clean_phone = validate_phone(phone)
    try:
        async with managed_web_session(clean_phone) as (client, _):
            result = await client(GetContactsRequest(hash=0))
            contacts_data = []
            for user in result.users:
                contacts_data.append({
                    "id": str(user.id),
                    "first_name": user.first_name or "",
                    "last_name": user.last_name or "",
                    "phone": user.phone or "",
                    "username": user.username or "",
                    "premium": bool(getattr(user, "premium", False)),
                    "bot": bool(getattr(user, "bot", False)),
                    "mutual": getattr(user, 'mutual_contact', False)
                })
            contacts_data.sort(key=lambda x: (x['first_name'] or x['username'] or '').lower())
            total = len(contacts_data)
            paginated = contacts_data[offset:offset + limit]
            _audit_log("/api/console/contacts", operation_id, "get_contacts", clean_phone, "success", time.time() - start)
            return {"status": "success", "contacts": paginated, "total": total, "limit": limit, "offset": offset}
    except HTTPException:
        raise
    except PermissionError as e:
        _audit_log("/api/console/contacts", operation_id, "get_contacts", clean_phone, "error_session_unavailable", time.time() - start, "SESSION_UNAVAILABLE")
        raise HTTPException(status_code=409, detail=str(e))
    except Exception as e:
        _audit_log("/api/console/contacts", operation_id, "get_contacts", clean_phone, "error", time.time() - start, (classify_exception(e).category.name if isinstance(classify_exception(e), ConnectionResult) else type(e).__name__))
        logger.exception("Failed to fetch contacts for %s", clean_phone)
        raise HTTPException(status_code=500, detail=sanitize_error_message(e))

@console_router.post("/api/console/send")
async def api_console_send_message(req: SendMessageRequest):
    operation_id = uuid.uuid4().hex
    start = time.time()
    global _db
    if not _db:
        _audit_log("/api/console/send", operation_id, "send_message", req.phone, "error_db_uninitialized", time.time() - start)
        raise HTTPException(status_code=503, detail="Database uninitialized")
    clean_phone = req.phone  # Already validated by Pydantic
    
    try:
        async with managed_web_session(clean_phone) as (client, _):
            target_id = await resolve_peer(client, req.chat_id)
            content = (req.message or req.text or "").strip()
            if not content:
                _audit_log("/api/console/send", operation_id, "send_message", clean_phone, "error_empty_message", time.time() - start, "VALIDATION_ERROR")
                raise HTTPException(status_code=400, detail="Message text is empty")
            sent_id = None
            if req.edit_id and str(req.edit_id).strip():
                await client.edit_message(target_id, int(req.edit_id), content)
                sent_id = int(req.edit_id)
            else:
                reply_to_id = int(req.reply_to) if req.reply_to and str(req.reply_to).strip() else None
                sent = await client.send_message(target_id, content, reply_to=reply_to_id)
                sent_id = getattr(sent, "id", None)
            _audit_log("/api/console/send", operation_id, "send_message", clean_phone, "success", time.time() - start)
            return {"status": "success", "id": sent_id, "message_id": sent_id}
    except HTTPException:
        raise
    except PermissionError as e:
        _audit_log("/api/console/send", operation_id, "send_message", clean_phone, "error_session_unavailable", time.time() - start, "SESSION_UNAVAILABLE")
        raise HTTPException(status_code=409, detail=str(e))
    except Exception as e:
        _audit_log("/api/console/send", operation_id, "send_message", clean_phone, "error", time.time() - start, (classify_exception(e).category.name if isinstance(classify_exception(e), ConnectionResult) else type(e).__name__))
        logger.exception("Failed to send message from %s", clean_phone)
        raise HTTPException(status_code=500, detail=sanitize_error_message(e))

# =====================================================================
# 🤖 MASS AUTOMATION & LIVE BACKGROUND TELEMETRY HUB
# =====================================================================
from collections import deque
automation_logs_stream = deque(maxlen=100)

def append_system_log(message: str):
    # Convert Backend Automation Logs to IST Time
    ist_time = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(hours=5, minutes=30)
    timestamp = ist_time.strftime("%Y-%m-%d %H:%M:%S")
    automation_logs_stream.append(f"[{timestamp}] {message}")
    _record_activity("automation", "batch", "info", 0, "", message)


@console_router.get("/api/console/automation-logs")
async def get_live_automation_logs(
    limit: int = Query(DEFAULT_PAGE_LIMIT, ge=1, le=MAX_PAGE_LIMIT),
    offset: int = Query(0, ge=0),
):
    operation_id = uuid.uuid4().hex
    start = time.time()
    logs = list(automation_logs_stream)
    total = len(logs)
    paginated = logs[offset:offset + limit]
    _audit_log("/api/console/automation-logs", operation_id, "get_logs", "all", "success", time.time() - start)
    return {"status": "success", "logs": paginated, "total": total, "limit": limit, "offset": offset}


@console_router.get("/api/console/activity")
async def api_console_activity(limit: int = Query(200, ge=1, le=MAX_PAGE_LIMIT)):
    """Recent console actions and background jobs. Not itself audited, so the page does not fill its own log."""
    events = list(activity_events)[-limit:]
    events.reverse()
    jobs = []
    for op_id, meta in list(_operations.items()):
        jobs.append({
            "id": op_id,
            "type": meta.get("type") or "job",
            "target": str(meta.get("target") or ""),
            "state": meta.get("state") or "unknown",
            "account_count": meta.get("account_count"),
            "success_count": meta.get("success_count"),
            "fail_count": meta.get("fail_count"),
            "error": meta.get("error") or "",
        })
    jobs.reverse()
    return {"status": "success", "events": events, "operations": jobs[:40]}


async def async_mass_join_worker(accounts, target_channel, operation_id):
    append_system_log(f"INITIATING MASS OPERATIONS: Target resolved to '{target_channel}'")
    success_count = 0
    fail_count = 0
    for idx, acc in enumerate(accounts):
        phone = acc.get("phone")
        try:
            async with managed_web_session(phone) as (client, _):
                append_system_log(f"Processing Account #{idx+1}/{len(accounts)} (+{phone})...")
                clean_target = target_channel.strip().replace("https://t.me/", "").replace("@", "")
                await client(JoinChannelRequest(clean_target))
                append_system_log(f"Node #{idx+1} (+{phone}) successfully joined group/channel.")
                success_count += 1
        except Exception as err:
            append_system_log(f"Node #{idx+1} (+{phone}) join failure: {sanitize_error_message(err)}")
            fail_count += 1
        await asyncio.sleep(5)
    append_system_log(f"BATCH OPERATIONS FINISHED: Success: {success_count} | Crashed/Failed: {fail_count}")
    _operations[operation_id] = {
        **_operations.get(operation_id, {}),
        "state": "completed",
        "success_count": success_count,
        "fail_count": fail_count,
    }


@console_router.post("/api/console/mass-execute")
async def trigger_mass_operation(req: MassActionRequest):
    operation_id = uuid.uuid4().hex
    start = time.time()
    global _db
    if not _db:
        _audit_log("/api/console/mass-execute", operation_id, "mass_join", req.target_channel, "error_db_uninitialized", time.time() - start)
        raise HTTPException(status_code=503, detail="Database uninitialized")
    accounts = await _db.get_all_suite_sessions()
    if not accounts:
        _audit_log("/api/console/mass-execute", operation_id, "mass_join", req.target_channel, "error_no_accounts", time.time() - start)
        raise HTTPException(status_code=400, detail="No active sessions available")
    if len(accounts) > MAX_TARGETS_PER_REQUEST:
        accounts = accounts[:MAX_TARGETS_PER_REQUEST]
    
    task = asyncio.create_task(async_mass_join_worker(accounts, req.target_channel, operation_id))
    _register_task(task, operation_id, {
        "type": "mass_join",
        "target": req.target_channel,
        "account_count": len(accounts),
        "owner": "web_console",
    })
    _audit_log("/api/console/mass-execute", operation_id, "mass_join", req.target_channel, "started", time.time() - start)
    return {"status": "success", "operation_id": operation_id, "message": "Mass operation started in background"}

# =====================================================================
# 💬 DIALOGS & MESSAGES ENGINE
# =====================================================================
def _dialog_last_type(chat) -> str:
    msg = getattr(chat, "message", None)
    if not msg:
        return "empty"
    media = getattr(msg, "media", None)
    if media is None:
        return "text"
    name = type(media).__name__.replace("MessageMedia", "").lower()
    return name or "media"


def _dialog_row(chat, my_id: int) -> Optional[dict]:
    try:
        title = chat.name or "Private Chat Space"
        last_msg = str(chat.message.message or "").strip() if chat.message else ""
        chat_type = "private"
        entity = getattr(chat, "entity", None)
        if chat.is_group:
            chat_type = "group"
        elif chat.is_channel:
            chat_type = "channel"
        elif getattr(entity, "bot", False):
            chat_type = "bot"
        is_saved_messages = False
        is_telegram_service = False
        if chat.id == my_id:
            title = "Saved Messages"
            chat_type = "saved"
            is_saved_messages = True
        elif chat.id == 777000:
            title = "Telegram"
            chat_type = "service"
            is_telegram_service = True
        if not last_msg and chat.message and chat.message.media:
            last_msg = "[Attachment/Media File]"
        archived = bool(getattr(chat, "archived", False) or getattr(chat, "folder_id", 0) == 1)
        draft = ""
        try:
            draft = str(getattr(getattr(chat, "draft", None), "text", "") or "")[:80]
        except Exception:
            draft = ""
        online = False
        try:
            online = type(getattr(entity, "status", None)).__name__ == "UserStatusOnline"
        except Exception:
            online = False
        sender = getattr(getattr(chat, "message", None), "sender", None)
        last_message_sender = ""
        if sender is not None:
            last_message_sender = str(getattr(sender, "first_name", "") or getattr(sender, "title", "") or "").strip()
        try:
            members = int(getattr(entity, "participants_count", 0) or getattr(chat, "participants_count", 0) or 0)
        except Exception:
            members = 0
        return {
            "id": str(chat.id),
            "title": title,
            "username": getattr(entity, "username", None) or "",
            "type": chat_type,
            "members": members,
            "creator": bool(getattr(entity, "creator", False)),
            "admin": bool(getattr(entity, "admin_rights", None) or getattr(chat, "is_admin", False)),
            "last_message": last_msg[:80] + "..." if len(last_msg) > 80 else (last_msg or "No messages"),
            "last_date": int(chat.date.timestamp()) if chat.date else 0,
            "unread_count": getattr(chat, "unread_count", 0) or 0,
            "pinned": bool(getattr(chat, "pinned", False)),
            "muted": bool(getattr(chat, "muted", False)),
            "archived": archived,
            "is_saved": is_saved_messages,
            "is_service": is_telegram_service,
            "draft": draft,
            "online": online,
            "last_message_type": _dialog_last_type(chat),
            "last_message_sender": last_message_sender,
        }
    except Exception:
        logger.debug("dialog serialize failed", exc_info=True)
        return None


@console_router.get("/api/console/dialogs/{phone}")
async def api_console_dialogs(
    phone: str,
    limit: int = Query(DEFAULT_PAGE_LIMIT, ge=1, le=MAX_PAGE_LIMIT),
    offset: int = Query(0, ge=0),
    offset_date: Optional[int] = Query(None),
    offset_id: int = Query(0, ge=0),
    offset_peer: Optional[str] = Query(None),
):
    operation_id = uuid.uuid4().hex
    start = time.time()
    global _db
    if not _db:
        _audit_log("/api/console/dialogs", operation_id, "get_dialogs", phone, "error_db_uninitialized", time.time() - start)
        raise HTTPException(status_code=503, detail="Database uninitialized")
    clean_phone = validate_phone(phone)
    if offset == 0 and not offset_date and not offset_peer:
        cached = _dialogs_page_cache.get(clean_phone)
        if cached and time.time() - cached[0] < 3:
            return cached[1]

    try:
        async with managed_web_session(clean_phone) as (client, _):
            me = await client.get_me()
            my_id = me.id if me else 0
            collected = []
            cursor_mode = bool(offset_date or offset_peer)
            if cursor_mode:
                peer = None
                if offset_peer:
                    try:
                        peer = await resolve_peer(client, offset_peer)
                    except Exception:
                        peer = None
                dt = datetime.datetime.fromtimestamp(int(offset_date), tz=datetime.timezone.utc) if offset_date else None
                try:
                    collected = list(await client.get_dialogs(
                        limit=limit,
                        offset_date=dt,
                        offset_id=offset_id or 0,
                        offset_peer=peer,
                    ))
                except Exception:
                    logger.exception("get_dialogs cursor failed phone=%s", clean_phone)
                    collected = []
            else:
                fetch_limit = min(max(limit + offset, 1), MAX_PAGE_LIMIT)
                for folder in (0, 1):
                    try:
                        collected.extend(await client.get_dialogs(limit=fetch_limit, folder=folder))
                    except Exception:
                        logger.debug("get_dialogs folder=%s failed phone=%s", folder, clean_phone, exc_info=True)
                if not collected:
                    try:
                        collected = list(await client.get_dialogs(limit=fetch_limit))
                    except Exception:
                        logger.exception("get_dialogs failed phone=%s", clean_phone)
                        collected = []
        seen = set()
        dialogs = []
        for chat in collected:
            cid = getattr(chat, "id", None)
            if cid in seen:
                continue
            seen.add(cid)
            dialogs.append(chat)
        slice_rows = dialogs if cursor_mode else dialogs[offset:offset + limit]
        dialogs_payload = []
        for chat in slice_rows:
            row = _dialog_row(chat, my_id)
            if row:
                dialogs_payload.append(row)
        has_more = len(slice_rows) >= limit
        payload = {
            "status": "success",
            "phone": clean_phone,
            "dialogs": dialogs_payload,
            "limit": limit,
            "offset": offset,
            "has_more": has_more,
            "next_offset_date": dialogs_payload[-1]["last_date"] if dialogs_payload else 0,
            "next_offset_id": 0,
            "next_offset_peer": dialogs_payload[-1]["id"] if dialogs_payload else "",
        }
        _audit_log("/api/console/dialogs", operation_id, "get_dialogs", clean_phone, "success", time.time() - start)
        if offset == 0 and not offset_date and not offset_peer:
            _dialogs_page_cache[clean_phone] = (time.time(), payload)
        return payload
    except HTTPException:
        raise
    except FloodWaitError as e:
        return _flood_response(e)
    except PermissionError as e:
        _audit_log("/api/console/dialogs", operation_id, "get_dialogs", clean_phone, "error_session_unavailable", time.time() - start, "SESSION_UNAVAILABLE")
        raise HTTPException(status_code=409, detail=str(e))
    except Exception as e:
        _audit_log("/api/console/dialogs", operation_id, "get_dialogs", clean_phone, "error", time.time() - start, (classify_exception(e).category.name if isinstance(classify_exception(e), ConnectionResult) else type(e).__name__))
        logger.exception("Failed to fetch dialogs for %s", clean_phone)
        raise HTTPException(status_code=500, detail=sanitize_error_message(e))

def _request_peer_info(raw):
    """Decode a ButtonTypeRequestPeer into picker metadata.

    Telegram reply-keyboard 'request chat/user' buttons (Group, User,
    Premium, Bot, Channel, Forum ...) are NOT plain text buttons: the
    client must open a peer picker and answer with
    messages.SendBotRequestedPeer. Dropping this metadata forced the
    dashboard to send the button label as text, which the bot ignores.
    """
    try:
        btype = getattr(raw, "type", None) or raw
        if type(btype).__name__ not in ("ButtonTypeRequestPeer", "InputButtonTypeRequestPeer"):
            # Telethon wraps reply buttons: raw may be KeyboardButton itself.
            return None
        button_id = int(getattr(btype, "button_id", 0) or 0)
        peer_type = getattr(btype, "peer_type", None)
        pt_name = type(peer_type).__name__ if peer_type else ""
        kind = "chat"
        if "Broadcast" in pt_name:
            kind = "broadcast"
        elif "User" in pt_name:
            kind = "user"
        max_quantity = int(getattr(btype, "max_quantity", 1) or 1)
        forum = bool(getattr(peer_type, "forum", False)) if peer_type else False
        bot_only = bool(getattr(peer_type, "bot", False)) if peer_type else False
        premium_only = bool(getattr(peer_type, "premium", False)) if peer_type else False
        # "My Group/Channel/Forum" buttons do NOT set creator=True (live
        # probe: creator=false on both). Their discriminator is a
        # non-null user_admin_rights object: only chats where the
        # account is creator/admin may be shared. Plain Group/Channel
        # buttons have user_admin_rights=null (all chats).
        creator_only = bool(getattr(peer_type, "creator", False)) if peer_type else False
        admin_only = bool(getattr(peer_type, "user_admin_rights", None)) if peer_type else False
        return {
            "button_id": button_id,
            "peer_kind": kind,
            "max_quantity": max_quantity,
            "forum": forum,
            "bot": bot_only,
            "premium": premium_only,
            "creator": creator_only,
            "admin_only": admin_only or creator_only,
        }
    except Exception:
        return None


def _message_buttons(msg):
    """Inline keyboards stay on the message. Reply keyboards are the bot's button replies."""
    try:
        markup = getattr(msg, "reply_markup", None)
        if markup is None:
            return "", []
        kind_name = type(markup).__name__
        if kind_name == "ReplyKeyboardHide":
            return "hide", []
        if kind_name not in ("ReplyInlineMarkup", "ReplyKeyboardMarkup"):
            return "", []
        markup_kind = "inline" if kind_name == "ReplyInlineMarkup" else "reply"
        rows = []
        for row in (getattr(msg, "buttons", None) or []):
            built = []
            for btn in row or []:
                raw = getattr(btn, "button", None)
                text = str(getattr(btn, "text", "") or getattr(raw, "text", "") or "").strip()
                url = str(getattr(btn, "url", None) or getattr(raw, "url", None) or "")
                if not text and not url:
                    continue
                # Request-peer buttons can hide on either wrapper level:
                # Telethon's MessageButton.button is the TL KeyboardButton,
                # whose .type holds ButtonTypeRequestPeer; the wrapper
                # itself may also carry .type in some versions.
                rp = _request_peer_info(raw) or _request_peer_info(btn)
                if rp is not None:
                    button_kind = "request_peer"
                elif url:
                    button_kind = "url"
                elif markup_kind == "reply":
                    button_kind = "reply"
                else:
                    button_kind = "callback"
                entry = {"text": (text or url)[:80], "kind": button_kind, "url": url[:500]}
                if rp is not None:
                    entry["request_peer"] = rp
                built.append(entry)
            if built:
                rows.append(built[:8])
        return markup_kind, rows[:12]
    except Exception:
        logger.debug("Could not read message buttons", exc_info=True)
        return "", []


def _message_links(msg):
    """Text links and webpage URLs. SpamBot's human check is a Telegram page behind one of these."""
    text = str(getattr(msg, "message", "") or "")
    links = []
    seen = set()

    def add(url, label):
        url = str(url or "").strip()
        if not url.startswith(("http://", "https://")) or url in seen:
            return
        seen.add(url)
        links.append({"text": str(label or url)[:80], "url": url[:500]})

    for ent in getattr(msg, "entities", None) or []:
        name = type(ent).__name__
        start = int(getattr(ent, "offset", 0) or 0)
        length = int(getattr(ent, "length", 0) or 0)
        snippet = text[start:start + length]
        if name == "MessageEntityTextUrl":
            add(getattr(ent, "url", ""), snippet)
        elif name == "MessageEntityUrl":
            add(snippet, snippet)
    page = getattr(getattr(msg, "media", None), "webpage", None)
    if page is not None:
        add(getattr(page, "url", ""), getattr(page, "title", "") or "Link")
    return links[:6]


async def _accepted_captcha_url(client, peer, msg):
    """Turn SpamBot's short captcha button into the Telegram page that shows the checkbox."""
    from telethon.tl.functions.messages import AcceptUrlAuthRequest, RequestUrlAuthRequest, RequestWebViewRequest

    for row in (getattr(msg, "buttons", None) or []):
        for btn in row or []:
            raw = getattr(btn, "button", None)
            if raw is None:
                continue
            kind = type(raw).__name__
            url = str(getattr(raw, "url", "") or "")
            if "captcha" not in url and kind not in ("KeyboardButtonUrlAuth", "KeyboardButtonWebView", "KeyboardButtonSimpleWebView"):
                continue
            try:
                if kind == "KeyboardButtonWebView":
                    result = await client(RequestWebViewRequest(
                        peer=peer,
                        bot=await client.get_input_entity(peer),
                        platform="web",
                        url=url or None,
                    ))
                elif kind == "KeyboardButtonUrlAuth":
                    result = await client(RequestUrlAuthRequest(peer=peer, msg_id=msg.id, button_id=raw.button_id))
                    if type(result).__name__ == "UrlAuthResultRequest":
                        result = await client(AcceptUrlAuthRequest(peer=peer, msg_id=msg.id, button_id=raw.button_id))
                else:
                    result = await client(RequestUrlAuthRequest(url=url))
                    if type(result).__name__ == "UrlAuthResultRequest":
                        result = await client(AcceptUrlAuthRequest(url=url))
                accepted = str(getattr(result, "url", "") or "")
                if accepted.startswith(("http://", "https://")):
                    host = accepted.split("/")[2][:80] if accepted.startswith("http") else ""
                    logger.info("captcha url resolved type=%s host=%s len=%s", kind, host, len(accepted))
                    return accepted[:2000]
            except Exception:
                logger.info("captcha url resolve failed type=%s", kind)
            if url.startswith(("http://", "https://")):
                return url[:2000]
    for link in _message_links(msg):
        if "captcha" in link["url"]:
            return link["url"]
    return ""


def _thumb_bytes(size):
    name = type(size).__name__
    if name in ("PhotoPathSize", "PhotoSizeEmpty", "VideoSize"):
        return None
    if name == "PhotoSize":
        return int(getattr(size, "size", 0) or 0)
    if name == "PhotoSizeProgressive":
        parts = getattr(size, "sizes", None) or [0]
        return int(max(parts) if parts else 0)
    if hasattr(size, "bytes"):
        return len(getattr(size, "bytes", b"") or b"")
    return None


def _preview_thumb(media):
    """Smallest useful JPEG preview. Never the full photo or video file."""
    photo = getattr(media, "photo", None)
    document = getattr(media, "document", None)
    sizes = list(getattr(photo, "sizes", None) or getattr(document, "thumbs", None) or [])
    ranked = []
    for size in sizes:
        nbytes = _thumb_bytes(size)
        if nbytes is None:
            continue
        ranked.append((nbytes, size))
    if not ranked:
        return None
    capped = [item for item in ranked if 0 < item[0] <= 48000]
    if capped:
        return max(capped, key=lambda item: item[0])[1]
    return min(ranked, key=lambda item: item[0] or 10 ** 12)[1]


async def _preview_data_url(client, msg):
    if not getattr(msg, "media", None):
        return None
    thumb = _preview_thumb(msg.media)
    if thumb is None:
        return None
    try:
        buffer = io.BytesIO()
        await client.download_media(msg, file=buffer, thumb=thumb)
        raw = buffer.getvalue()
        if not raw or len(raw) > 80000:
            return None
        return f"data:image/jpeg;base64,{base64.b64encode(raw).decode('utf-8')}"
    except FloodWaitError:
        raise
    except Exception as exc:
        logger.debug("Preview download skipped: %s", exc)
        return None


def _serialize_entities(msg) -> list:
    out = []
    text = str(getattr(msg, "message", "") or "")
    for ent in getattr(msg, "entities", None) or []:
        start = int(getattr(ent, "offset", 0) or 0)
        length = int(getattr(ent, "length", 0) or 0)
        out.append({
            "type": type(ent).__name__,
            "offset": start,
            "length": length,
            "url": getattr(ent, "url", None),
            "user_id": getattr(ent, "user_id", None),
            "text": text[start:start + length],
        })
    return out


def _serialize_reactions(msg) -> list:
    results = getattr(getattr(msg, "reactions", None), "results", None) or []
    out = []
    for item in results:
        reaction = getattr(item, "reaction", None)
        emoji = getattr(reaction, "emoticon", None) or str(reaction or "")
        chosen = bool(getattr(item, "chosen", False) or getattr(item, "chosen_order", None) is not None)
        out.append({"emoji": emoji, "count": int(getattr(item, "count", 0) or 0), "chosen": chosen})
    return out


def _serialize_poll(msg) -> Optional[dict]:
    media = getattr(msg, "media", None)
    poll = getattr(media, "poll", None) if media is not None else None
    if poll is None:
        poll = getattr(msg, "poll", None)
        poll = getattr(poll, "poll", poll) if poll is not None else None
    if poll is None:
        return None
    results = getattr(media, "results", None) or getattr(getattr(msg, "poll", None), "results", None)
    votes = list(getattr(results, "results", None) or [])
    options = []
    answers = list(getattr(poll, "answers", None) or [])
    for idx, answer in enumerate(answers):
        vote = votes[idx] if idx < len(votes) else None
        options.append({
            "text": str(getattr(answer, "text", "") or ""),
            "voters": int(getattr(vote, "voters", 0) or 0) if vote is not None else 0,
            "chosen": bool(getattr(vote, "chosen", False)) if vote is not None else False,
        })
    return {
        "question": str(getattr(poll, "question", "") or ""),
        "closed": bool(getattr(poll, "closed", False)),
        "total": int(getattr(results, "total_voters", 0) or 0) if results is not None else 0,
        "options": options,
    }


def _serialize_webpage(msg) -> Optional[dict]:
    page = getattr(getattr(msg, "media", None), "webpage", None)
    if page is None:
        return None
    return {
        "url": getattr(page, "url", None),
        "title": getattr(page, "title", None),
        "description": getattr(page, "description", None),
        "site_name": getattr(page, "site_name", None),
    }


def _stripped_thumb_b64(media) -> Optional[str]:
    sizes = list(getattr(getattr(media, "photo", None), "sizes", None) or getattr(getattr(media, "document", None), "thumbs", None) or [])
    for size in sizes:
        if type(size).__name__ != "PhotoStrippedSize":
            continue
        raw = getattr(size, "bytes", None) or b""
        if not raw:
            continue
        return f"data:image/jpeg;base64,{base64.b64encode(bytes(raw)[:2048]).decode('utf-8')}"
    return None


def _call_details(msg) -> Optional[dict]:
    """Describe a Telegram phone-call service message (read-only)."""
    action = getattr(msg, "action", None)
    if action is None:
        return None
    action_name = type(action).__name__
    if not isinstance(action, MessageActionPhoneCall) and not action_name.startswith("PhoneCall"):
        return None
    duration = int(getattr(action, "duration", 0) or 0)
    reason = getattr(action, "reason", None)
    reason_name = type(reason).__name__ if reason is not None else ""
    outgoing = bool(getattr(msg, "out", False))
    if "Missed" in reason_name:
        status = "Missed"
    elif "Busy" in reason_name:
        status = "Busy"
    elif "Disconnect" in reason_name:
        status = "Disconnected"
    elif "Hangup" in reason_name and not duration:
        status = "Cancelled"
    elif duration:
        status = "Completed"
    elif action_name.endswith(("Requested", "Waiting")):
        status = "Ringing"
    else:
        status = "Call"
    return {
        "outgoing": outgoing,
        "video": bool(getattr(action, "video", False)),
        "duration": duration,
        "reason": reason_name,
        "status": status,
        "call_id": int(getattr(action, "call_id", 0) or 0),
    }


def _human_size(value) -> str:
    try:
        size = float(value or 0)
    except (TypeError, ValueError):
        return "Attachment"
    if size <= 0:
        return "Attachment"
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if size < 1024 or unit == "TB":
            return f"{size:.1f} {unit}" if unit != "B" else f"{int(size)} B"
        size /= 1024
    return "Attachment"


@console_router.get("/api/console/messages/{phone}/{chat_id}")
@console_router.get("/api/console/chat-history/{phone}/{chat_id}")
async def api_console_messages(
    phone: str, 
    chat_id: str,
    limit: int = Query(30, ge=1, le=40),
    offset_id: int = Query(0, ge=0),
    min_id: int = Query(0, ge=0),
    around: int = Query(0, ge=0),
    search: Optional[str] = Query(None),
):
    operation_id = uuid.uuid4().hex
    start = time.time()
    global _db
    if not _db:
        _audit_log("/api/console/messages", operation_id, "get_messages", phone, "error_db_uninitialized", time.time() - start)
        raise HTTPException(status_code=503, detail="Database uninitialized")
    clean_phone = validate_phone(phone)
    chat_id = validate_chat_id(chat_id)
    
    try:
        async with managed_web_session(clean_phone) as (client, _):
            resolved_peer = await resolve_peer(client, chat_id)
            fetch_kwargs = {"limit": limit}
            if around:
                fetch_kwargs["offset_id"] = around
                fetch_kwargs["add_offset"] = -max(limit // 2, 1)
            elif offset_id:
                fetch_kwargs["offset_id"] = offset_id
            if min_id:
                fetch_kwargs["min_id"] = min_id
            if search:
                fetch_kwargs["search"] = search
            messages = await client.get_messages(resolved_peer, **fetch_kwargs)
            messages_payload = []
            preview_slots = []
            stop_previews = False

            for msg in reversed(messages):
                # Canonical row (shared with live SSE) — history and live
                # events must never diverge in shape.
                row = serialize_message(msg, clean_phone, chat_id)
                markup_kind, button_rows = _message_buttons(msg)
                service = row["service"]
                if not msg.message and not msg.media and not button_rows and not service:
                    continue
                text = str(msg.message or "").strip()
                # Convert Telethon UTC msg.date to IST
                ist_date = msg.date + datetime.timedelta(hours=5, minutes=30)
                time_node = ist_date.strftime("%H:%M")
                media_type = "text"
                media_data = None
                is_round = False
                is_gif = False
                is_sticker = False

                if msg.media:
                    # --- PHOTO ---
                    if isinstance(msg.media, MessageMediaPhoto):
                        media_type = "photo"
                        media_data = {"type": "photo", "url": None, "preview": True, "caption": text or ""}

                    # --- DOCUMENT (file, video, voice, audio) ---
                    elif isinstance(msg.media, MessageMediaDocument):
                        doc = msg.media.document
                        attrs = doc.attributes
                        file_name = "Document"
                        is_voice = False
                        is_video = False
                        size = doc.size
                        duration = 0

                        for attr in attrs:
                            if isinstance(attr, DocumentAttributeFilename):
                                file_name = attr.file_name
                            elif isinstance(attr, DocumentAttributeAudio):
                                is_voice = attr.voice
                                duration = attr.duration
                            elif isinstance(attr, DocumentAttributeVideo):
                                is_video = True
                                duration = attr.duration
                                is_round = bool(getattr(attr, "round_message", False))
                            elif isinstance(attr, DocumentAttributeAnimated):
                                is_gif = True
                            elif isinstance(attr, DocumentAttributeSticker):
                                is_sticker = True

                        if is_sticker:
                            media_type = "sticker"
                            media_data = {
                                "type": "sticker",
                                "filename": file_name,
                                "size": f"{size // 1024} KB",
                                "url": None,
                                "preview": True,
                            }
                        elif is_gif:
                            media_type = "gif"
                            media_data = {
                                "type": "gif",
                                "filename": file_name,
                                "size": f"{size // 1024} KB",
                                "url": None,
                                "preview": True,
                            }
                        elif is_voice:
                            media_type = "audio"
                            media_data = {
                                "type": "audio",
                                "filename": file_name,
                                "size": f"{size // 1024} KB",
                                "duration": duration,
                                "url": None,
                                "preview": True,
                                "voice": True,
                            }
                        elif is_video:
                            media_type = "video"
                            media_data = {
                                "type": "video",
                                "filename": file_name,
                                "size": f"{size // 1024} KB",
                                "duration": duration,
                                "url": None,
                                "preview": True,
                                "round": is_round,
                            }
                        else:
                            media_type = "file"
                            media_data = {
                                "type": "file",
                                "filename": file_name,
                                "size": f"{size // 1024} KB",
                                "url": None,
                                "preview": True,
                            }

                    # --- WEB PAGE / LINK PREVIEW ---
                    elif isinstance(msg.media, MessageMediaWebPage):
                        media_type = "link"
                        page = getattr(msg.media, "webpage", None)
                        media_data = {
                            "type": "link",
                            "url": getattr(page, "url", None),
                            "title": getattr(page, "title", None),
                        }

                    # --- OTHER MEDIA TYPES ---
                    else:
                        media_type = "document"
                        media_data = {"type": "document", "url": None}

                if media_data is not None:
                    media_data["stream_url"] = f"/api/console/media/{clean_phone}/{chat_id}/{msg.id}"
                    media_data["stripped_thumb"] = _stripped_thumb_b64(msg.media)

                sender_name = "User"
                if msg.sender:
                    sender_name = getattr(msg.sender, 'first_name', '') or getattr(msg.sender, 'title', 'User')

                fwd = getattr(msg, "fwd_from", None)
                forward_from = None
                if fwd is not None:
                    forward_from = getattr(fwd, "from_name", None) or str(getattr(fwd, "from_id", "") or "") or "Forwarded"
                reply_header = getattr(msg, "reply_to", None)
                reply_to_id = getattr(msg, "reply_to_msg_id", None) or getattr(reply_header, "reply_to_msg_id", None)

                messages_payload.append(row)
                if media_data and media_data.get("preview") and media_type in ("photo", "video", "file", "gif", "sticker"):
                    preview_slots.append((len(messages_payload) - 1, msg))
                if "verify you are a human" in text.lower():
                    button_types = [
                        type(getattr(btn, "button", None)).__name__
                        for row in (getattr(msg, "buttons", None) or [])
                        for btn in row
                    ]
                    link_hosts = []
                    for link in messages_payload[-1]["links"]:
                        parts = str(link.get("url") or "").split("/")
                        link_hosts.append(parts[2][:80] if len(parts) > 2 else "")
                    logger.info("human-check button_types=%s link_hosts=%s", button_types, link_hosts)

            sem = asyncio.Semaphore(2)

            async def _fill_preview(index, message):
                nonlocal stop_previews
                if stop_previews:
                    return
                try:
                    async with sem:
                        if stop_previews:
                            return
                        url = await _preview_data_url(client, message)
                    if url and messages_payload[index].get("media"):
                        messages_payload[index]["media"]["url"] = url
                except FloodWaitError:
                    stop_previews = True

            if preview_slots:
                # Cap inline previews to the newest few: downloading every
                # photo/video in a 40-msg batch held the whole response
                # hostage (slow chat open). Rest load lazily via /media.
                preview_slots = preview_slots[-6:]
                await asyncio.gather(*(_fill_preview(index, message) for index, message in preview_slots))

            oldest = messages[-1].id if messages else 0
            has_more = bool(messages) and len(messages) >= limit
            _audit_log("/api/console/messages", operation_id, "get_messages", clean_phone, "success", time.time() - start)
            return {
                "status": "success",
                "messages": messages_payload,
                "limit": limit,
                "offset_id": offset_id,
                "next_offset_id": oldest if has_more else 0,
                "has_more": has_more,
            }

    except HTTPException:
        raise
    except FloodWaitError as e:
        return _flood_response(e)
    except PermissionError as e:
        _audit_log("/api/console/messages", operation_id, "get_messages", clean_phone, "error_session_unavailable", time.time() - start, "SESSION_UNAVAILABLE")
        raise HTTPException(status_code=409, detail=str(e))
    except Exception as e:
        _audit_log("/api/console/messages", operation_id, "get_messages", clean_phone, "error", time.time() - start, (classify_exception(e).category.name if isinstance(classify_exception(e), ConnectionResult) else type(e).__name__))
        logger.exception("Failed to fetch messages for %s", clean_phone)
        raise HTTPException(status_code=500, detail=sanitize_error_message(e))

@console_router.post("/api/console/captcha-link")
async def api_console_captcha_link(req: CaptchaLinkRequest):
    operation_id = uuid.uuid4().hex
    start = time.time()
    global _db
    if not _db:
        raise HTTPException(status_code=503, detail="Database uninitialized")
    clean_phone = validate_phone(req.phone)
    chat_id = validate_chat_id(req.chat_id)
    try:
        async with managed_web_session(clean_phone) as (client, _):
            resolved_peer = await resolve_peer(client, chat_id)
            found = await client.get_messages(resolved_peer, ids=req.message_id)
            if isinstance(found, list):
                found = found[0] if found else None
            if not found:
                raise HTTPException(status_code=404, detail="Message not found")
            url = await _accepted_captcha_url(client, resolved_peer, found)
            if not url:
                raise HTTPException(status_code=404, detail="No Telegram verification page on this message")
            _audit_log("/api/console/captcha-link", operation_id, "captcha_link", clean_phone, "success", time.time() - start)
            return {"status": "success", "url": url}
    except HTTPException:
        raise
    except PermissionError as e:
        _audit_log("/api/console/captcha-link", operation_id, "captcha_link", clean_phone, "error_session_unavailable", time.time() - start, "SESSION_UNAVAILABLE")
        raise HTTPException(status_code=409, detail=str(e))
    except Exception as e:
        _audit_log("/api/console/captcha-link", operation_id, "captcha_link", clean_phone, "error", time.time() - start, type(e).__name__)
        logger.exception("Captcha link failed for %s", clean_phone)
        raise HTTPException(status_code=500, detail=sanitize_error_message(e))

@console_router.get("/api/console/picker-candidates/{phone}")
async def api_console_picker_candidates(phone: str):
    """Role-enriched dialog list for request-peer pickers.

    Plain dialogs rows carry no reliable creator/admin flag for channels
    (entity.creator is False even for members), so `My Group/Channel/
    Forum` filtering needs the real participant role. We fetch the
    admins list per group/channel dialog and mark is_admin/is_creator
    for the current user. Bounded: first 60 group/channel dialogs,
    per-dialog failures degrade to member (never crash the picker).
    """
    global _db
    if not _db:
        raise HTTPException(status_code=503, detail="Database uninitialized")
    clean_phone = validate_phone(phone)
    try:
        from telethon.tl.types import (
            ChannelParticipantAdmin,
            ChannelParticipantCreator,
            ChannelParticipantsAdmins,
            ChatParticipantAdmin,
            ChatParticipantCreator,
        )

        async with managed_web_session(clean_phone) as (client, _):
            me = await client.get_me()
            my_id = me.id if me else 0
            all_dialogs = await client.get_dialogs(limit=500)

            async def _role_for(ent, etype):
                try:
                    if etype == "Channel":
                        admins = await asyncio.wait_for(
                            client.get_participants(ent, filter=ChannelParticipantsAdmins(), limit=200),
                            timeout=8,
                        )
                        for u in admins or []:
                            if u.id == my_id:
                                part = getattr(u, "participant", None)
                                return "owner" if isinstance(part, ChannelParticipantCreator) else "admin"
                        return "member"
                    if etype == "Chat":
                        from telethon.tl.functions.messages import GetFullChatRequest as _GFC
                        full = await asyncio.wait_for(client(_GFC(chat_id=ent.id)), timeout=8)
                        for part in getattr(getattr(full.full_chat, "participants", None), "participants", []) or []:
                            if getattr(part, "user_id", None) == my_id:
                                return "owner" if isinstance(part, ChatParticipantCreator) else ("admin" if isinstance(part, ChatParticipantAdmin) else "member")
                        return "member"
                except Exception:
                    return "member"
                return "member"

            gc_dialogs = []
            for chat in all_dialogs:
                ent = getattr(chat, "entity", None)
                etype = type(ent).__name__ if ent else ""
                if not (getattr(ent, "megagroup", False) or getattr(ent, "broadcast", False) or etype == "Chat"):
                    continue
                gc_dialogs.append((chat, ent, etype))
                if len(gc_dialogs) >= 60:
                    break

            # Parallel role checks (bounded) — sequential took ~90s under
            # session-queue contention and left the picker spinning.
            sem = asyncio.Semaphore(6)

            async def _checked(item):
                chat, ent, etype = item
                async with sem:
                    role = await _role_for(ent, etype)
                row = _dialog_row(chat, my_id) or {}
                row["role"] = role
                row["is_admin"] = role in ("admin", "owner")
                row["is_creator"] = role == "owner"
                return row

            rows = await asyncio.gather(*[_checked(it) for it in gc_dialogs], return_exceptions=True)
            rows = [r for r in rows if isinstance(r, dict)]
            return {"status": "success", "phone": clean_phone, "candidates": rows, "total": len(rows)}
    except HTTPException:
        raise
    except PermissionError as e:
        raise HTTPException(status_code=409, detail=str(e))
    except Exception as e:
        logger.exception("Picker candidates failed for %s", clean_phone)
        raise HTTPException(status_code=500, detail=sanitize_error_message(e))


@console_router.post("/api/console/request-peer-share")
async def api_console_request_peer_share(req: RequestPeerShareRequest):
    """Answer a reply-keyboard request-chat/user button (Group/User/Bot/
    Channel/Forum pickers) the way Telegram Web does: the user picks a
    peer in the UI, then we call messages.SendBotRequestedPeer."""
    operation_id = uuid.uuid4().hex
    start = time.time()
    global _db
    if not _db:
        raise HTTPException(status_code=503, detail="Database uninitialized")
    clean_phone = validate_phone(req.phone)
    chat_id = validate_chat_id(req.chat_id)
    try:
        from telethon.tl import functions as tl_functions
        from telethon.tl import types as tl_types

        async with managed_web_session(clean_phone) as (client, _):
            bot_peer = await resolve_peer(client, chat_id)
            input_peers = []
            for pid in req.peer_ids:
                entity = await resolve_peer(client, str(pid))
                input_peers.append(await client.get_input_entity(entity))
            result = await client(
                tl_functions.messages.SendBotRequestedPeerRequest(
                    peer=bot_peer,
                    button_id=int(req.button_id),
                    requested_peers=input_peers,
                    msg_id=int(req.message_id),
                )
            )
            _audit_log("/api/console/request-peer-share", operation_id, "request_peer_share", clean_phone, "success", time.time() - start)
            return {"status": "success", "shared": len(input_peers),
                    "updates_type": type(result).__name__ if result else ""}
    except HTTPException:
        raise
    except PermissionError as e:
        _audit_log("/api/console/request-peer-share", operation_id, "request_peer_share", clean_phone, "error_session_unavailable", time.time() - start, "SESSION_UNAVAILABLE")
        raise HTTPException(status_code=409, detail=str(e))
    except Exception as e:
        _audit_log("/api/console/request-peer-share", operation_id, "request_peer_share", clean_phone, "error", time.time() - start, type(e).__name__)
        logger.exception("Request-peer share failed for %s", clean_phone)
        raise HTTPException(status_code=500, detail=sanitize_error_message(e))


@console_router.post("/api/console/button-click")
async def api_console_button_click(req: ButtonClickRequest):
    operation_id = uuid.uuid4().hex
    start = time.time()
    global _db
    if not _db:
        raise HTTPException(status_code=503, detail="Database uninitialized")
    clean_phone = validate_phone(req.phone)
    chat_id = validate_chat_id(req.chat_id)
    try:
        async with managed_web_session(clean_phone) as (client, _):
            resolved_peer = await resolve_peer(client, chat_id)
            found = await client.get_messages(resolved_peer, ids=req.message_id)
            if isinstance(found, list):
                found = found[0] if found else None
            if not found or not getattr(found, "buttons", None):
                # Stale id (message edited/deleted, or bot replaced the
                # keyboard): fall back to the newest message that still
                # carries buttons instead of dead-ending the click.
                recent = await client.get_messages(resolved_peer, limit=20)
                found = next((m for m in (recent or []) if getattr(m, "buttons", None)), None)
            if not found or not getattr(found, "buttons", None):
                raise HTTPException(status_code=404, detail="Button message not found")
            result = await found.click(req.row, req.col)
            answer = ""
            alert = False
            url = ""
            if isinstance(result, str) and result.startswith(("http://", "https://")):
                url = result[:500]
            elif type(result).__name__ == "BotCallbackAnswer":
                answer = str(getattr(result, "message", "") or "")[:400]
                alert = bool(getattr(result, "alert", False))
                url = str(getattr(result, "url", "") or "")[:500]

            # Telegram patches the thread in place after a callback: the
            # clicked message's text/buttons can change and the bot may
            # answer with new messages. Return both rows so the dashboard
            # updates instantly instead of doing a slow full history pull.
            updated_rows = []
            try:
                fresh = await client.get_messages(resolved_peer, ids=req.message_id)
                if isinstance(fresh, list):
                    fresh = fresh[0] if fresh else None
                if fresh is not None:
                    updated_rows.append(serialize_message(fresh, clean_phone, str(chat_id)))
                newer = await client.get_messages(resolved_peer, min_id=req.message_id, limit=8)
                for item in reversed(list(newer or [])):
                    updated_rows.append(serialize_message(item, clean_phone, str(chat_id)))
            except Exception:
                logger.debug("Post-click message refresh failed", exc_info=True)
            _audit_log("/api/console/button-click", operation_id, "button_click", clean_phone, "success", time.time() - start)
            return {"status": "success", "answer": answer, "alert": alert, "url": url, "messages": updated_rows}
    except HTTPException:
        raise
    except PermissionError as e:
        _audit_log("/api/console/button-click", operation_id, "button_click", clean_phone, "error_session_unavailable", time.time() - start, "SESSION_UNAVAILABLE")
        raise HTTPException(status_code=409, detail=str(e))
    except Exception as e:
        _audit_log("/api/console/button-click", operation_id, "button_click", clean_phone, "error", time.time() - start, type(e).__name__)
        logger.exception("Button click failed for %s", clean_phone)
        raise HTTPException(status_code=500, detail=sanitize_error_message(e))

# =====================================================================
# 👤 PROFILE & GLOBAL SEARCH
# =====================================================================
@console_router.get("/api/console/profile/{phone}")
async def api_console_get_profile(phone: str):
    operation_id = uuid.uuid4().hex
    start = time.time()
    global _db
    if not _db:
        _audit_log("/api/console/profile", operation_id, "get_profile", phone, "error_db_uninitialized", time.time() - start)
        raise HTTPException(status_code=503, detail="Database uninitialized")
    clean_phone = validate_phone(phone)
    record = _db.get_session_by_phone(clean_phone)
    if not record:
        _audit_log("/api/console/profile", operation_id, "get_profile", clean_phone, "error_session_missing", time.time() - start)
        raise HTTPException(status_code=404, detail="Session not found")
    
    try:
        async with managed_web_session(clean_phone) as (client, _):
            me = await client.get_me()
            if me:
                full_name = f"{me.first_name or ''} {me.last_name or ''}".strip() or f"+{clean_phone}"
                photo_uri = None
                try:
                    photo_buffer = io.BytesIO()
                    await client.download_profile_photo(me, file=photo_buffer)
                    if photo_buffer.getvalue():
                        photo_uri = f"data:image/jpeg;base64,{base64.b64encode(photo_buffer.getvalue()).decode('utf-8')}"
                except Exception:
                    pass
                
                server_dc = getattr(client.session, 'dc_id', 'Unknown')
                is_restricted = getattr(me, 'restricted', False)
                restriction_reason = getattr(me, 'restriction_reason', 'None')
                
                # Proxy info - safe metadata only (no credentials)
                raw_proxy = record.get("proxy")
                proxy_info = None
                if raw_proxy:
                    if isinstance(raw_proxy, dict):
                        proxy_info = {
                            "provider": raw_proxy.get("provider", "unknown"),
                            "host": raw_proxy.get("host", raw_proxy.get("addr", "unknown")),
                            "port": raw_proxy.get("port", "unknown"),
                            "scheme": raw_proxy.get("scheme", raw_proxy.get("proxy_type", "unknown")),
                        }
                    elif isinstance(raw_proxy, (list, tuple)) and len(raw_proxy) >= 2:
                        proxy_info = {
                            "provider": "unknown",
                            "host": raw_proxy[0],
                            "port": raw_proxy[1],
                            "scheme": "socks5",
                        }
                        
                if hasattr(_db, "source_accounts") and _db.source_accounts:
                    _db.source_accounts.update_one(
                        {"phone": clean_phone},
                        {"$set": {
                            "first_name": full_name,
                            "is_restricted": is_restricted,
                            "dc_id": f"DC {server_dc}"
                        }}
                    )
                    
                _audit_log("/api/console/profile", operation_id, "get_profile", clean_phone, "success", time.time() - start)
                return {
                    "status": "success",
                    "full_name": full_name,
                    "first_name": me.first_name or "",
                    "last_name": me.last_name or "",
                    "about": getattr(me, "about", "") or "",
                    "username": me.username or "No Username Set",
                    "phone": me.phone or clean_phone,
                    "profile_pic": photo_uri,
                    "dc_id": f"DC {server_dc}",
                    "proxy": proxy_info,
                    "restricted": "Restricted" if is_restricted else "Good Health",
                    "restriction_details": str(restriction_reason) if is_restricted else "No active violations found."
                }
            _audit_log("/api/console/profile", operation_id, "get_profile", clean_phone, "error_user_mismatch", time.time() - start)
            raise HTTPException(status_code=400, detail="User block mismatch")
    except HTTPException:
        raise
    except PermissionError as e:
        _audit_log("/api/console/profile", operation_id, "get_profile", clean_phone, "error_session_unavailable", time.time() - start, "SESSION_UNAVAILABLE")
        raise HTTPException(status_code=409, detail=str(e))
    except Exception as e:
        _audit_log("/api/console/profile", operation_id, "get_profile", clean_phone, "error", time.time() - start, (classify_exception(e).category.name if isinstance(classify_exception(e), ConnectionResult) else type(e).__name__))
        logger.exception("Failed to get profile for %s", clean_phone)
        raise HTTPException(status_code=500, detail=sanitize_error_message(e))


# =====================================================================
# 👤 PROFILE MANAGEMENT (Edit, 2FA, Email, Sessions)
# =====================================================================
@console_router.post("/api/console/profile/{phone}/edit")
async def api_console_edit_profile(phone: str, payload: dict = Body(...)):
    """Edit profile: first_name, last_name, about (bio)."""
    operation_id = uuid.uuid4().hex
    start = time.time()
    global _db
    if not _db:
        _audit_log("/api/console/profile/edit", operation_id, "edit_profile", phone, "error_db_uninitialized", time.time() - start)
        raise HTTPException(status_code=503, detail="Database uninitialized")
    clean_phone = validate_phone(phone)
    record = _db.get_session_by_phone(clean_phone)
    if not record:
        _audit_log("/api/console/profile/edit", operation_id, "edit_profile", clean_phone, "error_session_missing", time.time() - start)
        raise HTTPException(status_code=404, detail="Session not found")

    first_name = str(payload.get("first_name") or "").strip()
    last_name = str(payload.get("last_name") or "").strip()
    about = str(payload.get("about") or "").strip()
    has_username = "username" in payload
    username = str(payload.get("username") or "").strip().lstrip("@").lower()

    if not first_name and not last_name and not about and not has_username:
        raise HTTPException(status_code=400, detail="At least one field (first_name, last_name, about, username) required")
    if has_username and username and not re.fullmatch(r"[a-z0-9_]{5,32}", username):
        raise HTTPException(status_code=400, detail="Username must be 5-32 characters: letters, digits and underscores")

    try:
        async with managed_web_session(clean_phone) as (client, _):
            me = await client.get_me()
            if has_username and username != (me.username or "").lower():
                if username:
                    available = await client(CheckUsernameRequest(username))
                    if not bool(getattr(available, "ok", True)):
                        raise HTTPException(status_code=400, detail="Username is already taken or invalid")
                await client(UpdateUsernameRequest(username))
            if first_name or last_name:
                await client(UpdateProfileRequest(
                    first_name=first_name or None,
                    last_name=last_name or None,
                ))
            if "about" in payload:
                await client(UpdateProfileRequest(about=about))

            me = await client.get_me()
            full_name = f"{me.first_name or ''} {me.last_name or ''}".strip() or f"+{clean_phone}"
            
            if hasattr(_db, "source_accounts") and _db.source_accounts:
                _db.source_accounts.update_one(
                    {"phone": clean_phone},
                    {"$set": {"first_name": full_name}}
                )

        _audit_log("/api/console/profile/edit", operation_id, "edit_profile", clean_phone, "success", time.time() - start)
        return {"status": "success", "full_name": full_name, "first_name": me.first_name or "", "last_name": me.last_name or "", "username": me.username, "about": me.about or ""}
    except HTTPException:
        raise
    except FloodWaitError as e:
        return _flood_response(e)
    except PermissionError as e:
        _audit_log("/api/console/profile/edit", operation_id, "edit_profile", clean_phone, "error_session_unavailable", time.time() - start, "SESSION_UNAVAILABLE")
        raise HTTPException(status_code=409, detail=str(e))
    except Exception as e:
        _audit_log("/api/console/profile/edit", operation_id, "edit_profile", clean_phone, "error", time.time() - start, (classify_exception(e).category.name if isinstance(classify_exception(e), ConnectionResult) else type(e).__name__))
        logger.exception("Failed to edit profile for %s", clean_phone)
        raise HTTPException(status_code=500, detail=sanitize_error_message(e))


@console_router.post("/api/console/profile/{phone}/photo")
async def api_console_update_photo(phone: str, file: UploadFile = File(...)):
    """Update profile photo."""
    operation_id = uuid.uuid4().hex
    start = time.time()
    global _db
    if not _db:
        _audit_log("/api/console/profile/photo", operation_id, "update_photo", phone, "error_db_uninitialized", time.time() - start)
        raise HTTPException(status_code=503, detail="Database uninitialized")
    clean_phone = validate_phone(phone)
    record = _db.get_session_by_phone(clean_phone)
    if not record:
        _audit_log("/api/console/profile/photo", operation_id, "update_photo", clean_phone, "error_session_missing", time.time() - start)
        raise HTTPException(status_code=404, detail="Session not found")

    if not file.content_type or not file.content_type.startswith("image/"):
        raise HTTPException(status_code=400, detail="File must be an image")

    try:
        content = await file.read()
        async with managed_web_session(clean_phone) as (client, _):
            await client(UploadProfilePhotoRequest(
                file=await client.upload_file(content),
            ))
            me = await client.get_me()
            
            # Download new photo for response
            photo_uri = None
            try:
                photo_buffer = io.BytesIO()
                await client.download_profile_photo(me, file=photo_buffer)
                if photo_buffer.getvalue():
                    photo_uri = f"data:image/jpeg;base64,{base64.b64encode(photo_buffer.getvalue()).decode('utf-8')}"
            except Exception:
                pass

        _audit_log("/api/console/profile/photo", operation_id, "update_photo", clean_phone, "success", time.time() - start)
        return {"status": "success", "profile_pic": photo_uri}
    except HTTPException:
        raise
    except FloodWaitError as e:
        return _flood_response(e)
    except PermissionError as e:
        _audit_log("/api/console/profile/photo", operation_id, "update_photo", clean_phone, "error_session_unavailable", time.time() - start, "SESSION_UNAVAILABLE")
        raise HTTPException(status_code=409, detail=str(e))
    except Exception as e:
        _audit_log("/api/console/profile/photo", operation_id, "update_photo", clean_phone, "error", time.time() - start, (classify_exception(e).category.name if isinstance(classify_exception(e), ConnectionResult) else type(e).__name__))
        logger.exception("Failed to update photo for %s", clean_phone)
        raise HTTPException(status_code=500, detail=sanitize_error_message(e))


@console_router.get("/api/console/profile/{phone}/status")
async def api_console_get_profile_status(phone: str):
    """Get 2FA and email status for an account (no password needed)."""
    operation_id = uuid.uuid4().hex
    start = time.time()
    global _db
    if not _db:
        _audit_log("/api/console/profile/status", operation_id, "get_status", phone, "error_db_uninitialized", time.time() - start)
        raise HTTPException(status_code=503, detail="Database uninitialized")
    clean_phone = validate_phone(phone)
    record = _db.get_session_by_phone(clean_phone)
    if not record:
        _audit_log("/api/console/profile/status", operation_id, "get_status", clean_phone, "error_session_missing", time.time() - start)
        raise HTTPException(status_code=404, detail="Session not found")

    try:
        async with managed_web_session(clean_phone) as (client, _):
            # GetPasswordRequest doesn't need current password, returns basic status
            pwd = await client(GetPasswordRequest())
            
            has_2fa = bool(getattr(pwd, "has_password", False))
            email_unconfirmed = getattr(pwd, "email_unconfirmed_pattern", "") or ""
            email_verified = getattr(pwd, "login_email_pattern", "") or ""
            pending_reset_date = getattr(pwd, "pending_reset_date", 0) or 0
            has_recovery = bool(getattr(pwd, "has_recovery", False))

        _audit_log("/api/console/profile/status", operation_id, "get_status", clean_phone, "success", time.time() - start)
        return {
            "status": "success",
            "has_2fa": has_2fa,
            "email_unconfirmed": email_unconfirmed,
            "email_verified": email_verified,
            "pending_reset_date": pending_reset_date,
            "has_recovery": has_recovery,
        }
    except HTTPException:
        raise
    except FloodWaitError as e:
        return _flood_response(e)
    except PermissionError as e:
        _audit_log("/api/console/profile/status", operation_id, "get_status", clean_phone, "error_session_unavailable", time.time() - start, "SESSION_UNAVAILABLE")
        raise HTTPException(status_code=409, detail=str(e))
    except Exception as e:
        _audit_log("/api/console/profile/status", operation_id, "get_status", clean_phone, "error", time.time() - start, (classify_exception(e).category.name if isinstance(classify_exception(e), ConnectionResult) else type(e).__name__))
        logger.exception("Failed to get profile status for %s", clean_phone)
        raise HTTPException(status_code=500, detail=sanitize_error_message(e))


@console_router.post("/api/console/profile/{phone}/2fa")
async def api_console_toggle_2fa(phone: str, payload: dict = Body(...)):
    """Enable/disable/change 2FA password."""
    operation_id = uuid.uuid4().hex
    start = time.time()
    global _db
    if not _db:
        _audit_log("/api/console/profile/2fa", operation_id, "toggle_2fa", phone, "error_db_uninitialized", time.time() - start)
        raise HTTPException(status_code=503, detail="Database uninitialized")
    clean_phone = validate_phone(phone)
    record = _db.get_session_by_phone(clean_phone)
    if not record:
        _audit_log("/api/console/profile/2fa", operation_id, "toggle_2fa", clean_phone, "error_session_missing", time.time() - start)
        raise HTTPException(status_code=404, detail="Session not found")

    action = payload.get("action")  # "enable", "disable", "change"
    current_password = payload.get("current_password", "")
    new_password = payload.get("new_password", "")
    hint = str(payload.get("hint") or "")

    if action not in ("enable", "disable", "change"):
        raise HTTPException(status_code=400, detail="Invalid action. Use: enable, disable, change")
    if action in ("disable", "change") and not current_password:
        raise HTTPException(status_code=400, detail="Current 2FA password required")
    if action in ("enable", "change") and not new_password:
        raise HTTPException(status_code=400, detail="New 2FA password required")

    try:
        async with managed_web_session(clean_phone) as (client, _):
            pwd = await client(GetPasswordRequest())
            pwd.new_algo.salt1 += os.urandom(32)
            effective_hint = hint or (getattr(pwd, "hint", "") or "")
            already_enabled = bool(getattr(pwd, "has_password", False))
            if action == "enable":
                if already_enabled:
                    raise HTTPException(status_code=400, detail="2FA is already enabled")
                srp = _tg_types.InputCheckPasswordEmpty()
                new_hash = _tg_password.compute_digest(pwd.new_algo, new_password)
            elif action == "change":
                if not already_enabled:
                    raise HTTPException(status_code=400, detail="2FA is not enabled")
                srp = _tg_password.compute_check(pwd, current_password)
                new_hash = _tg_password.compute_digest(pwd.new_algo, new_password)
            else:  # disable
                if not already_enabled:
                    raise HTTPException(status_code=400, detail="2FA is not enabled")
                srp = _tg_password.compute_check(pwd, current_password)
                new_hash = b""
            await client(UpdatePasswordSettingsRequest(
                password=srp,
                new_settings=_tg_types.account.PasswordInputSettings(
                    new_algo=pwd.new_algo,
                    new_password_hash=new_hash,
                    hint=effective_hint,
                    email=None,
                    new_secure_settings=None,
                ),
            ))

            # Get updated status via GetPasswordRequest (no password needed)
            pwd = await client(GetPasswordRequest())
            has_2fa = bool(getattr(pwd, "has_password", False))
            
            # Update DB
            if hasattr(_db, "source_accounts") and _db.source_accounts:
                _db.source_accounts.update_one(
                    {"phone": clean_phone},
                    {"$set": {"has_2fa": has_2fa}}
                )

        _audit_log("/api/console/profile/2fa", operation_id, "toggle_2fa", clean_phone, "success", time.time() - start)
        return {"status": "success", "action": action, "has_2fa": has_2fa}
    except HTTPException:
        raise
    except FloodWaitError as e:
        return _flood_response(e)
    except PasswordHashInvalidError:
        raise HTTPException(status_code=400, detail="Current 2FA password is incorrect")
    except EmailUnconfirmedError:
        raise HTTPException(status_code=400, detail="A recovery email verification is pending for this account")
    except PermissionError as e:
        _audit_log("/api/console/profile/2fa", operation_id, "toggle_2fa", clean_phone, "error_session_unavailable", time.time() - start, "SESSION_UNAVAILABLE")
        raise HTTPException(status_code=409, detail=str(e))
    except Exception as e:
        _audit_log("/api/console/profile/2fa", operation_id, "toggle_2fa", clean_phone, "error", time.time() - start, (classify_exception(e).category.name if isinstance(classify_exception(e), ConnectionResult) else type(e).__name__))
        logger.exception("Failed to toggle 2FA for %s", clean_phone)
        raise HTTPException(status_code=500, detail=sanitize_error_message(e))


@console_router.post("/api/console/profile/{phone}/email")
async def api_console_manage_email(phone: str, payload: dict = Body(...)):
    """Add/verify/remove email for 2FA recovery."""
    operation_id = uuid.uuid4().hex
    start = time.time()
    global _db
    if not _db:
        _audit_log("/api/console/profile/email", operation_id, "manage_email", phone, "error_db_uninitialized", time.time() - start)
        raise HTTPException(status_code=503, detail="Database uninitialized")
    clean_phone = validate_phone(phone)
    record = _db.get_session_by_phone(clean_phone)
    if not record:
        _audit_log("/api/console/profile/email", operation_id, "manage_email", clean_phone, "error_session_missing", time.time() - start)
        raise HTTPException(status_code=404, detail="Session not found")

    action = payload.get("action")  # "add", "verify", "remove", "resend"
    email = payload.get("email", "").strip().lower()
    password = payload.get("password", "")
    code = payload.get("code", "")

    if action not in ("add", "verify", "remove", "resend"):
        raise HTTPException(status_code=400, detail="Invalid action. Use: add, verify, remove, resend")
    if action == "add" and not email:
        raise HTTPException(status_code=400, detail="Email required")
    if action == "add" and not password:
        raise HTTPException(status_code=400, detail="2FA password required")
    if action == "verify" and not code:
        raise HTTPException(status_code=400, detail="Verification code required")

    try:
        async with managed_web_session(clean_phone) as (client, _):
            if action == "add":
                pwd = await client(GetPasswordRequest())
                if not getattr(pwd, "has_password", False):
                    raise HTTPException(status_code=400, detail="Enable 2FA before adding a recovery email")
                pwd.new_algo.salt1 += os.urandom(32)
                srp = _tg_password.compute_check(pwd, password)
                # Re-set the same password with a fresh algo so only the email changes.
                new_hash = _tg_password.compute_digest(pwd.new_algo, password)
                try:
                    await client(UpdatePasswordSettingsRequest(
                        password=srp,
                        new_settings=_tg_types.account.PasswordInputSettings(
                            new_algo=pwd.new_algo,
                            new_password_hash=new_hash,
                            hint=getattr(pwd, "hint", "") or "",
                            email=email,
                            new_secure_settings=None,
                        ),
                    ))
                except EmailUnconfirmedError:
                    pass  # verification code was sent to the email
            elif action == "verify":
                await client(ConfirmPasswordEmailRequest(code))
            elif action == "remove":
                await client(CancelPasswordEmailRequest())
            elif action == "resend":
                await client(ResendPasswordEmailRequest())
            
            # Get updated status
            pwd = await client(GetPasswordRequest())
            email_unconfirmed = getattr(pwd, "email_unconfirmed_pattern", "") or ""
            email_verified = getattr(pwd, "login_email_pattern", "") or ""
            has_recovery = bool(getattr(pwd, "has_recovery", False))

        _audit_log("/api/console/profile/email", operation_id, "manage_email", clean_phone, "success", time.time() - start)
        return {
            "status": "success", 
            "action": action, 
            "email_unconfirmed": email_unconfirmed,
            "email_verified": email_verified,
            "has_recovery": has_recovery,
        }
    except HTTPException:
        raise
    except FloodWaitError as e:
        return _flood_response(e)
    except EmailVerifyExpiredError:
        raise HTTPException(status_code=400, detail="Verification code expired or invalid")
    except PasswordHashInvalidError:
        raise HTTPException(status_code=400, detail="Current 2FA password is incorrect")
    except PermissionError as e:
        _audit_log("/api/console/profile/email", operation_id, "manage_email", clean_phone, "error_session_unavailable", time.time() - start, "SESSION_UNAVAILABLE")
        raise HTTPException(status_code=409, detail=str(e))
    except Exception as e:
        err_str = str(e).lower()
        if "email" in err_str and "unconfirmed" in err_str:
            raise HTTPException(status_code=400, detail="Email verification code expired or invalid")
        if "password" in err_str and "hash" in err_str:
            raise HTTPException(status_code=400, detail="Current 2FA password is incorrect")
        if "code" in err_str and ("invalid" in err_str or "expired" in err_str):
            raise HTTPException(status_code=400, detail="Verification code is invalid or expired")
        if "unconfirmed" in err_str:
            raise HTTPException(status_code=400, detail="No pending email verification for this account")
        _audit_log("/api/console/profile/email", operation_id, "manage_email", clean_phone, "error", time.time() - start, (classify_exception(e).category.name if isinstance(classify_exception(e), ConnectionResult) else type(e).__name__))
        logger.exception("Failed to manage email for %s", clean_phone)
        raise HTTPException(status_code=500, detail=sanitize_error_message(e))


@console_router.post("/api/console/profile/{phone}/sessions/terminate")
async def api_console_terminate_session(phone: str, payload: dict = Body(...)):
    """Terminate a specific session or all except current."""
    operation_id = uuid.uuid4().hex
    start = time.time()
    global _db
    if not _db:
        _audit_log("/api/console/profile/sessions/terminate", operation_id, "terminate_session", phone, "error_db_uninitialized", time.time() - start)
        raise HTTPException(status_code=503, detail="Database uninitialized")
    clean_phone = validate_phone(phone)
    record = _db.get_session_by_phone(clean_phone)
    if not record:
        _audit_log("/api/console/profile/sessions/terminate", operation_id, "terminate_session", clean_phone, "error_session_missing", time.time() - start)
        raise HTTPException(status_code=404, detail="Session not found")

    session_hash = payload.get("hash")  # specific session hash to terminate
    terminate_all_others = payload.get("terminate_all_others", False)

    if not session_hash and not terminate_all_others:
        raise HTTPException(status_code=400, detail="Provide session hash or set terminate_all_others=true")

    try:
        async with managed_web_session(clean_phone) as (client, _):
            if terminate_all_others:
                # Get all authorizations and terminate non-current ones
                result = await client(GetAuthorizationsRequest())
                for item in getattr(result, "authorizations", None) or []:
                    if not getattr(item, "current", False):
                        auth_hash = getattr(item, "hash", None)
                        if auth_hash:
                            try:
                                await client(ResetAuthorizationRequest(hash=int(auth_hash)))
                            except Exception:
                                pass
            elif session_hash:
                await client(ResetAuthorizationRequest(hash=int(session_hash)))
            
            # Fetch updated sessions
            result = await client(GetAuthorizationsRequest())
            rows = []
            for item in getattr(result, "authorizations", None) or []:
                _da = getattr(item, "date_active", 0)
                if isinstance(_da, datetime.datetime):
                    _da_ts = int(_da.timestamp())
                elif isinstance(_da, (int, float)):
                    _da_ts = int(_da)
                else:
                    _da_ts = 0
                rows.append({
                    "hash": str(getattr(item, "hash", "")),
                    "device": getattr(item, "device_model", "") or "",
                    "platform": getattr(item, "platform", "") or "",
                    "app": getattr(item, "app_name", "") or "",
                    "system_version": getattr(item, "system_version", "") or "",
                    "app_version": getattr(item, "app_version", "") or "",
                    "official_app": bool(getattr(item, "official_app", False)),
                    "ip": getattr(item, "ip", "") or "",
                    "country": getattr(item, "country", "") or "",
                    "current": bool(getattr(item, "current", False)),
                    "date_active": _da_ts,
                })

        _audit_log("/api/console/profile/sessions/terminate", operation_id, "terminate_session", clean_phone, "success", time.time() - start)
        return {"status": "success", "sessions": rows}
    except HTTPException:
        raise
    except FloodWaitError as e:
        return _flood_response(e)
    except PermissionError as e:
        _audit_log("/api/console/profile/sessions/terminate", operation_id, "terminate_session", clean_phone, "error_session_unavailable", time.time() - start, "SESSION_UNAVAILABLE")
        raise HTTPException(status_code=409, detail=str(e))
    except Exception as e:
        _audit_log("/api/console/profile/sessions/terminate", operation_id, "terminate_session", clean_phone, "error", time.time() - start, (classify_exception(e).category.name if isinstance(classify_exception(e), ConnectionResult) else type(e).__name__))
        logger.exception("Failed to terminate session for %s", clean_phone)
        raise HTTPException(status_code=500, detail=sanitize_error_message(e))


@console_router.get("/api/console/profile/{phone}/sessions")
async def api_console_get_sessions(phone: str):
    """Get active sessions for an account."""
    operation_id = uuid.uuid4().hex
    start = time.time()
    global _db
    if not _db:
        _audit_log("/api/console/profile/sessions", operation_id, "get_sessions", phone, "error_db_uninitialized", time.time() - start)
        raise HTTPException(status_code=503, detail="Database uninitialized")
    clean_phone = validate_phone(phone)
    record = _db.get_session_by_phone(clean_phone)
    if not record:
        _audit_log("/api/console/profile/sessions", operation_id, "get_sessions", clean_phone, "error_session_missing", time.time() - start)
        raise HTTPException(status_code=404, detail="Session not found")

    try:
        async with managed_web_session(clean_phone) as (client, _):
            result = await client(GetAuthorizationsRequest())
            rows = []
            for item in getattr(result, "authorizations", None) or []:
                _da = getattr(item, "date_active", 0)
                if isinstance(_da, datetime.datetime):
                    _da_ts = int(_da.timestamp())
                elif isinstance(_da, (int, float)):
                    _da_ts = int(_da)
                else:
                    _da_ts = 0
                rows.append({
                    "hash": str(getattr(item, "hash", "")),
                    "device": getattr(item, "device_model", "") or "",
                    "platform": getattr(item, "platform", "") or "",
                    "app": getattr(item, "app_name", "") or "",
                    "system_version": getattr(item, "system_version", "") or "",
                    "app_version": getattr(item, "app_version", "") or "",
                    "official_app": bool(getattr(item, "official_app", False)),
                    "ip": getattr(item, "ip", "") or "",
                    "country": getattr(item, "country", "") or "",
                    "current": bool(getattr(item, "current", False)),
                    "date_active": _da_ts,
                })

        _audit_log("/api/console/profile/sessions", operation_id, "get_sessions", clean_phone, "success", time.time() - start)
        return {"status": "success", "sessions": rows}
    except HTTPException:
        raise
    except FloodWaitError as e:
        return _flood_response(e)
    except PermissionError as e:
        _audit_log("/api/console/profile/sessions", operation_id, "get_sessions", clean_phone, "error_session_unavailable", time.time() - start, "SESSION_UNAVAILABLE")
        raise HTTPException(status_code=409, detail=str(e))
    except Exception as e:
        _audit_log("/api/console/profile/sessions", operation_id, "get_sessions", clean_phone, "error", time.time() - start, (classify_exception(e).category.name if isinstance(classify_exception(e), ConnectionResult) else type(e).__name__))
        logger.exception("Failed to get sessions for %s", clean_phone)
        raise HTTPException(status_code=500, detail=sanitize_error_message(e))


# =====================================================================
# 🔒 PRIVACY SETTINGS (visibility rules, mirrors Telegram Web)
# =====================================================================
_PRIVACY_KEYS = {
    "phone_number": "InputPrivacyKeyPhoneNumber",
    "last_seen": "InputPrivacyKeyStatusTimestamp",
    "profile_photo": "InputPrivacyKeyProfilePhoto",
    "bio": "InputPrivacyKeyAbout",
    "birthday": "InputPrivacyKeyBirthday",
    "forwards": "InputPrivacyKeyForwards",
    "group_invites": "InputPrivacyKeyChatInvite",
    "calls": "InputPrivacyKeyPhoneCall",
    "call_p2p": "InputPrivacyKeyPhoneP2P",
    "voice_messages": "InputPrivacyKeyVoiceMessages",
}
_PRIVACY_VALUES = {
    "everyone": "InputPrivacyValueAllowAll",
    "contacts": "InputPrivacyValueAllowContacts",
    "nobody": "InputPrivacyValueDisallowAll",
}


def _classify_privacy(rules):
    kinds = {type(rule).__name__ for rule in rules or []}
    if "PrivacyValueAllowAll" in kinds:
        return "everyone"
    if "PrivacyValueAllowContacts" in kinds:
        return "contacts"
    if "PrivacyValueDisallowAll" in kinds:
        return "nobody"
    return "custom"


@console_router.get("/api/console/profile/{phone}/privacy")
async def api_console_get_privacy(phone: str):
    """Get privacy visibility settings for an account."""
    operation_id = uuid.uuid4().hex
    start = time.time()
    global _db
    if not _db:
        _audit_log("/api/console/profile/privacy", operation_id, "get_privacy", phone, "error_db_uninitialized", time.time() - start)
        raise HTTPException(status_code=503, detail="Database uninitialized")
    clean_phone = validate_phone(phone)
    record = _db.get_session_by_phone(clean_phone)
    if not record:
        _audit_log("/api/console/profile/privacy", operation_id, "get_privacy", clean_phone, "error_session_missing", time.time() - start)
        raise HTTPException(status_code=404, detail="Session not found")

    try:
        async with managed_web_session(clean_phone) as (client, _):
            settings = {}
            for name, type_name in _PRIVACY_KEYS.items():
                key_cls = getattr(_tg_types, type_name, None)
                if not key_cls:
                    continue
                try:
                    result = await client(GetPrivacyRequest(key_cls()))
                    settings[name] = _classify_privacy(getattr(result, "rules", []))
                except Exception:
                    settings[name] = "custom"

        _audit_log("/api/console/profile/privacy", operation_id, "get_privacy", clean_phone, "success", time.time() - start)
        return {"status": "success", "privacy": settings}
    except HTTPException:
        raise
    except FloodWaitError as e:
        return _flood_response(e)
    except PermissionError as e:
        _audit_log("/api/console/profile/privacy", operation_id, "get_privacy", clean_phone, "error_session_unavailable", time.time() - start, "SESSION_UNAVAILABLE")
        raise HTTPException(status_code=409, detail=str(e))
    except Exception as e:
        _audit_log("/api/console/profile/privacy", operation_id, "get_privacy", clean_phone, "error", time.time() - start, (classify_exception(e).category.name if isinstance(classify_exception(e), ConnectionResult) else type(e).__name__))
        logger.exception("Failed to get privacy for %s", clean_phone)
        raise HTTPException(status_code=500, detail=sanitize_error_message(e))


@console_router.post("/api/console/profile/{phone}/privacy")
async def api_console_set_privacy(phone: str, payload: dict = Body(...)):
    """Set privacy visibility: {settings: {key: "everyone"|"contacts"|"nobody"}}."""
    operation_id = uuid.uuid4().hex
    start = time.time()
    global _db
    if not _db:
        _audit_log("/api/console/profile/privacy", operation_id, "set_privacy", phone, "error_db_uninitialized", time.time() - start)
        raise HTTPException(status_code=503, detail="Database uninitialized")
    settings_in = payload.get("settings") or {}
    if not isinstance(settings_in, dict) or not settings_in:
        raise HTTPException(status_code=400, detail="settings object required")
    unknown = [k for k in settings_in if k not in _PRIVACY_KEYS]
    if unknown:
        raise HTTPException(status_code=400, detail=f"Unknown privacy keys: {', '.join(unknown)}")
    invalid = [v for v in settings_in.values() if v not in _PRIVACY_VALUES]
    if invalid:
        raise HTTPException(status_code=400, detail="Values must be one of: everyone, contacts, nobody")
    clean_phone = validate_phone(phone)
    record = _db.get_session_by_phone(clean_phone)
    if not record:
        _audit_log("/api/console/profile/privacy", operation_id, "set_privacy", clean_phone, "error_session_missing", time.time() - start)
        raise HTTPException(status_code=404, detail="Session not found")

    try:
        async with managed_web_session(clean_phone) as (client, _):
            applied = {}
            for name, value in settings_in.items():
                key_cls = getattr(_tg_types, _PRIVACY_KEYS[name])
                val_cls = getattr(_tg_types, _PRIVACY_VALUES[value])
                await client(SetPrivacyRequest(key_cls(), [val_cls()]))
                applied[name] = value

        _audit_log("/api/console/profile/privacy", operation_id, "set_privacy", clean_phone, "success", time.time() - start)
        return {"status": "success", "privacy": applied}
    except HTTPException:
        raise
    except FloodWaitError as e:
        return _flood_response(e)
    except PermissionError as e:
        _audit_log("/api/console/profile/privacy", operation_id, "set_privacy", clean_phone, "error_session_unavailable", time.time() - start, "SESSION_UNAVAILABLE")
        raise HTTPException(status_code=409, detail=str(e))
    except Exception as e:
        _audit_log("/api/console/profile/privacy", operation_id, "set_privacy", clean_phone, "error", time.time() - start, (classify_exception(e).category.name if isinstance(classify_exception(e), ConnectionResult) else type(e).__name__))
        logger.exception("Failed to set privacy for %s", clean_phone)
        raise HTTPException(status_code=500, detail=sanitize_error_message(e))


# =====================================================================
# ⚕️ HEALTH & ANALYTICS
# =====================================================================
@console_router.get("/api/console/health/{phone}")
async def api_console_health_metrics(phone: str):
    operation_id = uuid.uuid4().hex
    start = time.time()
    global _db
    if not _db:
        _audit_log("/api/console/health", operation_id, "health_check", phone, "error_db_uninitialized", time.time() - start)
        raise HTTPException(status_code=503, detail="Database uninitialized")
    
    clean_phone = validate_phone(phone)
    record = _db.get_session_by_phone(clean_phone)
    if not record:
        _audit_log("/api/console/health", operation_id, "health_check", clean_phone, "error_session_missing", time.time() - start)
        raise HTTPException(status_code=404, detail="Session not found")
    
    status = record.get("status", "unknown")
    err_log = record.get("revocation_reason") or record.get("last_error") or "No active violations found."
    
    health_details = "All systems operational"
    if status in ["failed", "restricted", "banned"]:
        health_details = f"Account restricted: {err_log}"
    
    _audit_log("/api/console/health", operation_id, "health_check", clean_phone, "success", time.time() - start)
    return {
        "status": "success",
        "health_score": 100 if status == "active" else (0 if status == "revoked" else 50),
        "details": health_details,
        "flood_history": 0,
        "total_added": record.get("account_sequence_index", 0)
    }
    
    
@console_router.get("/api/console/global-search/{phone}")
async def api_console_global_search(
    phone: str, 
    q: str = Query(..., min_length=1, max_length=256),
    limit: int = Query(DEFAULT_PAGE_LIMIT, ge=1, le=MAX_PAGE_LIMIT),
    offset: int = Query(0, ge=0),
):
    operation_id = uuid.uuid4().hex
    start = time.time()
    global _db
    if not _db:
        _audit_log("/api/console/global-search", operation_id, "global_search", phone, "error_db_uninitialized", time.time() - start)
        raise HTTPException(status_code=503, detail="Database uninitialized")
    clean_phone = validate_phone(phone)
    
    try:
        async with managed_web_session(clean_phone) as (client, _):
            result = await client(SearchRequest(q=q, limit=limit + offset))
            search_results = []
            
            for user in result.users:
                search_results.append({
                    "id": user.username if user.username else str(user.id),
                    "title": f"{user.first_name or ''} {user.last_name or ''}".strip() or user.username,
                    "username": user.username or "",
                    "type": "people",
                    "description": "Global User"
                })
                
            for chat in result.chats:
                chat_type = "groups" if getattr(chat, 'megagroup', False) else "channels"
                search_results.append({
                    "id": getattr(chat, 'username', '') or str(chat.id),
                    "title": chat.title,
                    "username": getattr(chat, 'username', '') or "",
                    "type": chat_type,
                    "description": f"{getattr(chat, 'participants_count', 0)} Members" if hasattr(chat, 'participants_count') else "Global Channel"
                })
            
            paginated = search_results[offset:offset + limit]
            _audit_log("/api/console/global-search", operation_id, "global_search", clean_phone, "success", time.time() - start)
            return {"status": "success", "results": paginated, "total": len(search_results), "limit": limit, "offset": offset}
    except HTTPException:
        raise
    except PermissionError as e:
        _audit_log("/api/console/global-search", operation_id, "global_search", clean_phone, "error_session_unavailable", time.time() - start, "SESSION_UNAVAILABLE")
        raise HTTPException(status_code=409, detail=str(e))
    except Exception as e:
        _audit_log("/api/console/global-search", operation_id, "global_search", clean_phone, "error", time.time() - start, (classify_exception(e).category.name if isinstance(classify_exception(e), ConnectionResult) else type(e).__name__))
        logger.exception("Global search failed for %s", clean_phone)
        raise HTTPException(status_code=500, detail=sanitize_error_message(e))

# =====================================================================
# 🏢 CHAT INFO & MEDIA EXPLORER
# =====================================================================
# =====================================================================
# 🏢 CHAT INFO & MEDIA EXPLORER
# =====================================================================
@console_router.get("/api/console/chat-info/{phone}/{chat_id}")
async def api_console_chat_info(
    phone: str, 
    chat_id: str,
    limit: int = Query(DEFAULT_PAGE_LIMIT, ge=1, le=MAX_PAGE_LIMIT),
    offset: int = Query(0, ge=0),
):
    operation_id = uuid.uuid4().hex
    start = time.time()
    global _db
    if not _db:
        _audit_log("/api/console/chat-info", operation_id, "chat_info", phone, "error_db_uninitialized", time.time() - start)
        raise HTTPException(status_code=503, detail="Database uninitialized")
    clean_phone = validate_phone(phone)
    chat_id = validate_chat_id(chat_id)
    
    try:
        async with managed_web_session(clean_phone) as (client, _):
            entity = await resolve_peer(client, chat_id)
            is_user = hasattr(entity, 'first_name')
            
            about_text = "No description"
            invite_link = f"t.me/{entity.username}" if getattr(entity, 'username', None) else "Private Link Space"
            member_count = 0
            photo_b64 = None
            stats = {}
            
            try:
                p_buffer = io.BytesIO()
                await client.download_profile_photo(entity, file=p_buffer)
                if p_buffer.getvalue():
                    photo_b64 = f"data:image/jpeg;base64,{base64.b64encode(p_buffer.getvalue()).decode('utf-8')}"
            except Exception:
                pass
            
            if not is_user:
                if isinstance(entity, Channel):
                    full_res = await client(GetFullChannelRequest(channel=entity))
                    about_text = full_res.full_chat.about or about_text
                    member_count = full_res.full_chat.participants_count or 0
                    if full_res.full_chat.exported_invite:
                        invite_link = full_res.full_chat.exported_invite.link
                else:
                    full_res = await client(GetFullChatRequest(chat_id=entity.id))
                    about_text = full_res.full_chat.about or about_text
                    participants = getattr(full_res.full_chat, "participants", None)
                    member_count = len(getattr(participants, "participants", []) or [])
                    
                stats = {
                    "photos": getattr(full_res.full_chat, 'photos_count', 0),
                    "videos": getattr(full_res.full_chat, 'videos_count', 0),
                    "files": getattr(full_res.full_chat, 'files_count', 0),
                    "audios": getattr(full_res.full_chat, 'audios_count', 0),
                    "links": getattr(full_res.full_chat, 'links_count', 0),
                    "voices": getattr(full_res.full_chat, 'voice_messages_count', 0),
                    "gifs": getattr(full_res.full_chat, 'gifs_count', 0)
                }
                    
            paginated_members = []
            
            _audit_log("/api/console/chat-info", operation_id, "chat_info", clean_phone, "success", time.time() - start)
            return {
                "status": "success",
                "info": {
                    "title": getattr(entity, 'title', f"{getattr(entity, 'first_name', '')} {getattr(entity, 'last_name', '')}".strip()),
                    "type": "user" if is_user else "group",
                    "about": about_text,
                    "photo": photo_b64,
                    "member_count": member_count,
                    "stats": stats,
                },
                "type": "user" if is_user else "group",
                "title": getattr(entity, 'title', f"{getattr(entity, 'first_name', '')} {getattr(entity, 'last_name', '')}".strip()),
                "member_count": member_count,
                "about": about_text,
                "link": invite_link,
                "photo": photo_b64,
                "stats": stats,
                "members": paginated_members,
                "total_members": member_count,
                "limit": limit,
                "offset": offset,
            }
    except HTTPException:
        raise
    except PermissionError as e:
        _audit_log("/api/console/chat-info", operation_id, "chat_info", clean_phone, "error_session_unavailable", time.time() - start, "SESSION_UNAVAILABLE")
        raise HTTPException(status_code=409, detail=str(e))
    except Exception as e:
        _audit_log("/api/console/chat-info", operation_id, "chat_info", clean_phone, "error", time.time() - start, (classify_exception(e).category.name if isinstance(classify_exception(e), ConnectionResult) else type(e).__name__))
        logger.exception("Chat info failed for %s/%s", clean_phone, chat_id)
        raise HTTPException(status_code=500, detail=sanitize_error_message(e))


def _participant_row(participant):
    role = "member"
    inner = getattr(participant, "participant", None)
    if isinstance(inner, ChannelParticipantCreator):
        role = "owner"
    elif isinstance(inner, ChannelParticipantAdmin):
        role = "admin"
    status_str = "last seen recently"
    status = getattr(participant, "status", None)
    if status and "UserStatusOnline" in type(status).__name__:
        status_str = "online"
    name = f"{getattr(participant, 'first_name', '') or ''} {getattr(participant, 'last_name', '') or ''}".strip()
    return {
        "id": str(participant.id),
        "name": name or "Telegram User",
        "username": participant.username or "",
        "role": role,
        "status": status_str,
    }


async def _member_page(client, entity, offset, limit):
    """One server page of members. Channels use offset so earlier pages are not fetched again."""
    if isinstance(entity, Channel):
        result = await client(GetParticipantsRequest(
            channel=entity,
            filter=ChannelParticipantsSearch(""),
            offset=offset,
            limit=limit,
            hash=0,
        ))
        users = {user.id: user for user in result.users}
        rows = []
        for participant in result.participants:
            user_id = getattr(participant, "user_id", None)
            if user_id is None and getattr(participant, "peer", None) is not None:
                user_id = getattr(participant.peer, "user_id", None)
            user = users.get(user_id)
            if user is None:
                continue
            user.participant = participant
            rows.append(_participant_row(user))
        return rows, int(result.count or 0)
    if isinstance(entity, Chat):
        full = await client(GetFullChatRequest(chat_id=entity.id))
        users = {user.id: user for user in full.users}
        parts = getattr(getattr(full.full_chat, "participants", None), "participants", None) or []
        rows = []
        for participant in parts:
            user = users.get(getattr(participant, "user_id", None))
            if user is None:
                continue
            user.participant = participant
            rows.append(_participant_row(user))
        return rows[offset:offset + limit], len(rows)
    return [], 0


@console_router.get("/api/console/chat-members/{phone}/{chat_id}")
async def api_console_chat_members(
    phone: str, 
    chat_id: str,
    limit: int = Query(DEFAULT_PAGE_LIMIT, ge=1, le=MAX_PAGE_LIMIT),
    offset: int = Query(0, ge=0),
    all_members: bool = Query(False, alias="all"),
):
    operation_id = uuid.uuid4().hex
    start = time.time()
    global _db
    if not _db:
        _audit_log("/api/console/chat-members", operation_id, "chat_members", phone, "error_db_uninitialized", time.time() - start)
        raise HTTPException(status_code=503, detail="Database uninitialized")
    clean_phone = validate_phone(phone)
    chat_id = validate_chat_id(chat_id)
    
    try:
        async with managed_web_session(clean_phone) as (client, _):
            entity = await resolve_peer(client, chat_id)
            is_user = hasattr(entity, 'first_name')
            
            members_list = []
            total_count = 0
            page_limit = min(limit, 100)
            if not is_user:
                try:
                    members_list, total_count = await _member_page(client, entity, offset, page_limit)
                except Exception as e:
                    logger.debug(f"Iter participants safe-catch: {e}")
            truncated = bool(total_count and offset + len(members_list) < total_count)
            _audit_log("/api/console/chat-members", operation_id, "chat_members", clean_phone, "success", time.time() - start)
            return {
                "status": "success",
                "members": members_list,
                "total": total_count,
                "truncated": truncated,
                "limit": page_limit,
                "offset": offset,
            }
    except HTTPException:
        raise
    except PermissionError as e:
        _audit_log("/api/console/chat-members", operation_id, "chat_members", clean_phone, "error_session_unavailable", time.time() - start, "SESSION_UNAVAILABLE")
        raise HTTPException(status_code=409, detail=str(e))
    except Exception as e:
        _audit_log("/api/console/chat-members", operation_id, "chat_members", clean_phone, "error", time.time() - start, (classify_exception(e).category.name if isinstance(classify_exception(e), ConnectionResult) else type(e).__name__))
        logger.exception("Chat members failed for %s/%s", clean_phone, chat_id)
        raise HTTPException(status_code=500, detail=sanitize_error_message(e))


@console_router.get("/api/console/ping/{phone}")
async def api_console_ping(phone: str):
    operation_id = uuid.uuid4().hex
    start = time.time()
    global _db
    if not _db:
        _audit_log("/api/console/ping", operation_id, "ping", phone, "error_db_uninitialized", time.time() - start)
        raise HTTPException(status_code=503, detail="Database uninitialized")
    clean_phone = validate_phone(phone)
    try:
        hold = _web_holds.get(clean_phone)
        connected = False
        if hold is not None and hold.client is not None:
            try:
                connected = bool(hold.client.is_connected())
            except Exception:
                connected = False
        if not connected and _db:
            record = _db.get_session_by_phone(clean_phone)
            connected = bool(record) and str(record.get("status", "")).lower() == "active"
        logger.debug(
            "WEB_PING phone=%s connected=%s duration_ms=%.2f",
            clean_phone,
            connected,
            (time.time() - start) * 1000,
        )
        return {"status": "success", "connected": connected}
    except HTTPException:
        raise
    except PermissionError as e:
        _audit_log("/api/console/ping", operation_id, "ping", clean_phone, "error_session_unavailable", time.time() - start, "SESSION_UNAVAILABLE")
        raise HTTPException(status_code=409, detail=str(e))
    except Exception as e:
        _audit_log("/api/console/ping", operation_id, "ping", clean_phone, "error", time.time() - start, (classify_exception(e).category.name if isinstance(classify_exception(e), ConnectionResult) else type(e).__name__))
        logger.exception("Ping failed for %s", clean_phone)
        raise HTTPException(status_code=500, detail=sanitize_error_message(e))


@console_router.get("/api/console/analytics/{phone}")
async def api_console_analytics(phone: str):
    operation_id = uuid.uuid4().hex
    start = time.time()
    global _db
    if not _db:
        _audit_log("/api/console/analytics", operation_id, "analytics", phone, "error_db_uninitialized", time.time() - start)
        raise HTTPException(status_code=503, detail="Database uninitialized")
    
    clean_phone = validate_phone(phone)
    record = _db.get_session_by_phone(clean_phone)
    if not record:
        _audit_log("/api/console/analytics", operation_id, "analytics", clean_phone, "error_session_missing", time.time() - start)
        raise HTTPException(status_code=404, detail="Session not found")
    
    # Fetch all sessions
    all_sessions = await _db.get_all_suite_sessions() if _db else []
    total_sessions = len(all_sessions)
    active_sessions = len([a for a in all_sessions if a.get("status") == "active"])
    
    status = record.get("status", "unknown")
    err_log = record.get("revocation_reason") or record.get("last_error") or "No active violations found."
    health_details = "All systems operational"
    if status in ["failed", "restricted", "banned"]:
        health_details = f"Account restricted: {err_log}"
    
    profile_data = {
        "full_name": record.get("first_name", "Unknown"),
        "username": record.get("username", "No Username"),
        "phone": clean_phone,
        "dc_id": record.get("dc_id", "Unknown"),
        "restricted": "Restricted" if status in ["failed", "restricted", "banned"] else "Good Health",
    }
    
    _audit_log("/api/console/analytics", operation_id, "analytics", clean_phone, "success", time.time() - start)
    return {
        "status": "success",
        "total_sessions": total_sessions,
        "active_sessions": active_sessions,
        "profile": profile_data,
        "health": {
            "status": "success",
            "health_score": 100 if status == "active" else (0 if status == "revoked" else 50),
            "details": health_details,
            "flood_history": 0,
            "total_added": record.get("account_sequence_index", 0)
        }
    }


@console_router.get("/api/console/chat-media/{phone}/{chat_id}")
async def api_console_chat_media(
    phone: str, 
    chat_id: str, 
    media_type: str = Query(..., pattern="^(photos|files|voices|links|calls)$"),
    limit: int = Query(30, ge=1, le=40),
    offset_id: int = Query(0, ge=0),
):
    operation_id = uuid.uuid4().hex
    start = time.time()
    global _db
    if not _db:
        _audit_log("/api/console/chat-media", operation_id, "chat_media", phone, "error_db_uninitialized", time.time() - start)
        raise HTTPException(status_code=503, detail="Database uninitialized")
    clean_phone = validate_phone(phone)
    chat_id = validate_chat_id(chat_id)
    
    try:
        async with managed_web_session(clean_phone) as (client, _):
            resolved_peer = await resolve_peer(client, chat_id)
            messages = await client.get_messages(resolved_peer, limit=limit, offset_id=offset_id)
            extracted_items = []
            flooded = False
            
            for msg in messages:
                if media_type == "calls":
                    call = _call_details(msg)
                    if call is None:
                        continue
                    ist_date = msg.date + datetime.timedelta(hours=5, minutes=30) if msg.date else None
                    extracted_items.append({
                        "id": msg.id,
                        "date": ist_date.strftime("%d %b %H:%M") if ist_date else "",
                        **call,
                    })
                    continue

                if media_type == "links" and msg.message:
                    urls = re.findall(r'(https?://[^\s]+)', msg.message)
                    for url in urls:
                        extracted_items.append({
                            "id": msg.id,
                            "url": url,
                            "context": msg.message[:60] + "..." if len(msg.message) > 60 else msg.message
                        })
                    continue
                    
                if not msg.media: continue
                
                if media_type == "photos" and isinstance(msg.media, (MessageMediaPhoto, MessageMediaDocument)):
                    try:
                        src = await _preview_data_url(client, msg)
                    except FloodWaitError:
                        flooded = True
                        break
                    if src:
                        extracted_items.append({
                            "id": msg.id,
                            "src": src,
                            "caption": msg.message or "",
                            "preview": True,
                        })
                elif media_type == "files" and isinstance(msg.media, MessageMediaDocument):
                    attributes = getattr(msg.media.document, 'attributes', [])
                    is_voice = any(getattr(a, 'voice', False) for a in attributes)
                    is_video = any(getattr(a, 'video', False) for a in attributes)
                    if not is_voice and not is_video:
                        file_name = "Document_Object.bin"
                        for attr in attributes:
                            if hasattr(attr, 'file_name'):
                                file_name = attr.file_name
                        ist_date = msg.date + datetime.timedelta(hours=5, minutes=30) if msg.date else None
                        extracted_items.append({
                            "id": msg.id,
                            "title": file_name,
                            "size": _human_size(getattr(msg.media.document, "size", 0)),
                            "size_bytes": int(getattr(msg.media.document, "size", 0) or 0),
                            "mime": str(getattr(msg.media.document, "mime_type", "") or ""),
                            "date": ist_date.strftime("%d %b %H:%M") if ist_date else "",
                        })
                elif media_type == "voices" and isinstance(msg.media, MessageMediaDocument):
                    attributes = getattr(msg.media.document, 'attributes', [])
                    if any(getattr(a, 'voice', False) for a in attributes):
                        ist_date = msg.date + datetime.timedelta(hours=5, minutes=30)
                        extracted_items.append({
                            "id": msg.id,
                            "date": ist_date.strftime("%d %b %H:%M"),
                            "duration": "Voice Note Clip"
                        })
            oldest = messages[-1].id if messages else 0
            has_more = bool(messages) and len(messages) >= limit and not flooded
            _audit_log("/api/console/chat-media", operation_id, "chat_media", clean_phone, "success", time.time() - start)
            return {
                "status": "success",
                "media_type": media_type,
                "items": extracted_items,
                "limit": limit,
                "offset_id": offset_id,
                "next_offset_id": oldest if has_more else 0,
                "has_more": has_more,
            }
    except HTTPException:
        raise
    except PermissionError as e:
        _audit_log("/api/console/chat-media", operation_id, "chat_media", clean_phone, "error_session_unavailable", time.time() - start, "SESSION_UNAVAILABLE")
        raise HTTPException(status_code=409, detail=str(e))
    except Exception as e:
        _audit_log("/api/console/chat-media", operation_id, "chat_media", clean_phone, "error", time.time() - start, (classify_exception(e).category.name if isinstance(classify_exception(e), ConnectionResult) else type(e).__name__))
        logger.exception("Chat media failed for %s/%s", clean_phone, chat_id)
        raise HTTPException(status_code=500, detail=sanitize_error_message(e))

# =====================================================================
# 🛠️ ACTIONS (Join, Route, Forward, Delete)
# =====================================================================
@console_router.post("/api/console/join-chat")
async def api_console_join_chat(req: JoinActionRequest):
    operation_id = uuid.uuid4().hex
    start = time.time()
    global _db
    if not _db:
        _audit_log("/api/console/join-chat", operation_id, "join_chat", req.phone, "error_db_uninitialized", time.time() - start)
        raise HTTPException(status_code=503, detail="Database uninitialized")
    clean_phone = req.phone  # Already validated by Pydantic
    
    try:
        async with managed_web_session(clean_phone) as (client, _):
            target = parse_chat_id(req.chat_id)
            await client(JoinChannelRequest(target))
            _audit_log("/api/console/join-chat", operation_id, "join_chat", clean_phone, "success", time.time() - start)
            return {"status": "success", "message": "Successfully joined the chat"}
    except HTTPException:
        raise
    except PermissionError as e:
        _audit_log("/api/console/join-chat", operation_id, "join_chat", clean_phone, "error_session_unavailable", time.time() - start, "SESSION_UNAVAILABLE")
        raise HTTPException(status_code=409, detail=str(e))
    except Exception as e:
        _audit_log("/api/console/join-chat", operation_id, "join_chat", clean_phone, "error", time.time() - start, (classify_exception(e).category.name if isinstance(classify_exception(e), ConnectionResult) else type(e).__name__))
        logger.exception("Join chat failed for %s", clean_phone)
        raise HTTPException(status_code=500, detail=sanitize_error_message(e))


@console_router.post("/api/console/smart-route")
async def api_console_smart_route(req: SmartRouteRequest):
    operation_id = uuid.uuid4().hex
    start = time.time()
    global _db
    if not _db:
        _audit_log("/api/console/smart-route", operation_id, "smart_route", req.phone, "error_db_uninitialized", time.time() - start)
        raise HTTPException(status_code=503, detail="Database uninitialized")
    clean_phone = req.phone  # Already validated by Pydantic
    
    try:
        async with managed_web_session(clean_phone) as (client, _):
            raw_target = req.target.strip()
            is_private = False
            clean_token = raw_target
            
            if "joinchat/" in raw_target:
                is_private = True
                clean_token = raw_target.split("joinchat/")[-1]
            elif "t.me/+" in raw_target:
                is_private = True
                clean_token = raw_target.split("t.me/+")[-1]
            elif "+" in raw_target and not raw_target.startswith("@"):
                is_private = True
                clean_token = raw_target.replace("+", "")
            else:
                clean_token = raw_target.replace("https://t.me/", "").replace("@", "").strip()
                
            chat_id = None
            title = "Telegram Room"
            
            if is_private:
                clean_hash = clean_token.strip()
                try:
                    updates = await client(ImportChatInviteRequest(hash=clean_hash))
                    if getattr(updates, "chats", None):
                        entity = updates.chats[0]
                        chat_id = str(get_peer_id(entity))
                        title = getattr(entity, 'title', 'Private Group')
                except UserAlreadyParticipantError:
                    invite_info = await client(CheckChatInviteRequest(hash=clean_hash))
                    entity = getattr(invite_info, "chat", None)
                    if entity:
                        chat_id = str(get_peer_id(entity))
                        title = getattr(entity, 'title', 'Private Group')
            else:
                try:
                    entity = await client.get_entity(clean_token)
                    chat_id = str(get_peer_id(entity))
                    title = getattr(entity, 'title', f"{getattr(entity, 'first_name', '')} {getattr(entity, 'last_name', '')}".strip())
                    try:
                        await client(JoinChannelRequest(entity))
                    except UserAlreadyParticipantError:
                        pass
                except Exception:
                    try:
                        updates = await client(JoinChannelRequest(clean_token))
                        if getattr(updates, "chats", None):
                            entity = updates.chats[0]
                            chat_id = str(get_peer_id(entity))
                            title = getattr(entity, 'title', 'Public Chat')
                    except Exception as e:
                        logger.error(f"Smart route fallback failed: {e}")
                        
            if chat_id:
                _audit_log("/api/console/smart-route", operation_id, "smart_route", clean_phone, "success", time.time() - start)
                return {
                    "status": "success",
                    "chat_id": chat_id,
                    "title": title,
                    "message": "Successfully routed to target destination."
                }
            else:
                _audit_log("/api/console/smart-route", operation_id, "smart_route", clean_phone, "error_not_resolved", time.time() - start, "VALIDATION_ERROR")
                raise HTTPException(status_code=400, detail="Could not resolve target chat")
    except HTTPException:
        raise
    except PermissionError as e:
        _audit_log("/api/console/smart-route", operation_id, "smart_route", clean_phone, "error_session_unavailable", time.time() - start, "SESSION_UNAVAILABLE")
        raise HTTPException(status_code=409, detail=str(e))
    except Exception as e:
        _audit_log("/api/console/smart-route", operation_id, "smart_route", clean_phone, "error", time.time() - start, (classify_exception(e).category.name if isinstance(classify_exception(e), ConnectionResult) else type(e).__name__))
        logger.exception("Smart route failed for %s", clean_phone)
        raise HTTPException(status_code=500, detail=sanitize_error_message(e))


@console_router.get("/api/console/chat-photo/{phone}/{chat_id}")
async def api_console_chat_photo(phone: str, chat_id: str):
    operation_id = uuid.uuid4().hex
    start = time.time()
    global _db
    if not _db:
        _audit_log("/api/console/chat-photo", operation_id, "chat_photo", phone, "error_db_uninitialized", time.time() - start)
        raise HTTPException(status_code=503, detail="Database uninitialized")
    clean_phone = validate_phone(phone)
    chat_id = validate_chat_id(chat_id)
    
    try:
        async with managed_web_session(clean_phone) as (client, _):
            entity = await resolve_peer(client, chat_id)
            photo_buffer = io.BytesIO()
            await client.download_profile_photo(entity, file=photo_buffer, download_big=False)
            if photo_buffer.getvalue():
                photo_b64 = base64.b64encode(photo_buffer.getvalue()).decode('utf-8')
                _audit_log("/api/console/chat-photo", operation_id, "chat_photo", clean_phone, "success", time.time() - start)
                return {"status": "success", "photo": f"data:image/jpeg;base64,{photo_b64}"}
            _audit_log("/api/console/chat-photo", operation_id, "chat_photo", clean_phone, "success_no_photo", time.time() - start)
            return {"status": "success", "photo": None}
    except HTTPException:
        raise
    except PermissionError as e:
        _audit_log("/api/console/chat-photo", operation_id, "chat_photo", clean_phone, "error_session_unavailable", time.time() - start, "SESSION_UNAVAILABLE")
        raise HTTPException(status_code=409, detail=str(e))
    except Exception as e:
        _audit_log("/api/console/chat-photo", operation_id, "chat_photo", clean_phone, "error", time.time() - start, (classify_exception(e).category.name if isinstance(classify_exception(e), ConnectionResult) else type(e).__name__))
        logger.exception("Chat photo failed for %s/%s", clean_phone, chat_id)
        raise HTTPException(status_code=500, detail=sanitize_error_message(e))


@console_router.post("/api/console/forward")
async def api_console_forward_message(req: ForwardMessageRequest):
    operation_id = uuid.uuid4().hex
    start = time.time()
    global _db
    if not _db:
        _audit_log("/api/console/forward", operation_id, "forward_message", req.phone, "error_db_uninitialized", time.time() - start)
        raise HTTPException(status_code=503, detail="Database uninitialized")
    clean_phone = req.phone  # Already validated by Pydantic
    try:
        async with managed_web_session(clean_phone) as (client, _):
            from_peer = await resolve_peer(client, req.from_chat_id)
            to_peer = await resolve_peer(client, req.to_chat_id)
            await client.forward_messages(to_peer, req.msg_id, from_peer)
            _audit_log("/api/console/forward", operation_id, "forward_message", clean_phone, "success", time.time() - start)
            return {"status": "success", "message": "Message forwarded successfully"}
    except HTTPException:
        raise
    except PermissionError as e:
        _audit_log("/api/console/forward", operation_id, "forward_message", clean_phone, "error_session_unavailable", time.time() - start, "SESSION_UNAVAILABLE")
        raise HTTPException(status_code=409, detail=str(e))
    except Exception as e:
        _audit_log("/api/console/forward", operation_id, "forward_message", clean_phone, "error", time.time() - start, (classify_exception(e).category.name if isinstance(classify_exception(e), ConnectionResult) else type(e).__name__))
        logger.exception("Forward message failed for %s", clean_phone)
        raise HTTPException(status_code=500, detail=sanitize_error_message(e))


@console_router.post("/api/console/delete-message")
async def api_console_delete_message(req: DeleteMessageRequest):
    operation_id = uuid.uuid4().hex
    start = time.time()
    global _db
    if not _db:
        _audit_log("/api/console/delete-message", operation_id, "delete_message", req.phone, "error_db_uninitialized", time.time() - start)
        raise HTTPException(status_code=503, detail="Database uninitialized")
    clean_phone = req.phone  # Already validated by Pydantic
    try:
        async with managed_web_session(clean_phone) as (client, _):
            target_peer = await resolve_peer(client, req.chat_id)
            await client.delete_messages(target_peer, [req.msg_id], revoke=req.delete_for_everyone)
            _audit_log("/api/console/delete-message", operation_id, "delete_message", clean_phone, "success", time.time() - start)
            return {"status": "success", "message": "Message deleted successfully"}
    except HTTPException:
        raise
    except PermissionError as e:
        _audit_log("/api/console/delete-message", operation_id, "delete_message", clean_phone, "error_session_unavailable", time.time() - start, "SESSION_UNAVAILABLE")
        raise HTTPException(status_code=409, detail=str(e))
    except Exception as e:
        _audit_log("/api/console/delete-message", operation_id, "delete_message", clean_phone, "error", time.time() - start, (classify_exception(e).category.name if isinstance(classify_exception(e), ConnectionResult) else type(e).__name__))
        logger.exception("Delete message failed for %s", clean_phone)
        raise HTTPException(status_code=500, detail=sanitize_error_message(e))


# =====================================================================
# 📊 OPERATION STATUS ENDPOINT
# =====================================================================
@console_router.get("/api/console/operations/{operation_id}")
async def api_console_operation_status(operation_id: str):
    """Get status of a background operation."""
    op = get_operation_status(operation_id)
    if not op:
        raise HTTPException(status_code=404, detail="Operation not found")
    return op


# =====================================================================
# 🛡️ SECURITY HEADERS MIDDLEWARE
# =====================================================================
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request as StarletteRequest
from starlette.responses import Response as StarletteResponse

class SecurityHeadersMiddleware(BaseHTTPMiddleware):
    """Add security headers to all responses."""
    
    async def dispatch(self, request: StarletteRequest, call_next):
        response = await call_next(request)
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["X-Frame-Options"] = "DENY"
        response.headers["Referrer-Policy"] = "strict-origin-when-cross-origin"
        return response


# =====================================================================
# 🤖 TELEGRAM-PANEL FEATURE MERGE
# =====================================================================

MAX_BULK_CONCURRENCY = 5
_TELEGRAM_PANEL_BULK_SEMAPHORE = asyncio.Semaphore(MAX_BULK_CONCURRENCY)

# Settings keys
_KEYWORDS_SETTING = "panel_keywords"
_IGNORED_USERS_SETTING = "panel_ignored_users"
_GROUPS_SETTING = "panel_groups"


class ToggleAccountRequest(BaseModel):
    enabled: bool = True


class TargetRequest(BaseModel):
    phone: str = Field(..., min_length=10, max_length=15)
    target: str = Field(..., min_length=1, max_length=256)

    @validator('phone')
    def validate_phone_format(cls, v):
        return validate_phone(v)


class LinkReactionRequest(BaseModel):
    phone: str = Field(..., min_length=10, max_length=15)
    link: str = Field(..., min_length=1, max_length=512)
    reaction: str = Field(default="👍", min_length=1, max_length=8)

    @validator('phone')
    def validate_phone_format(cls, v):
        return validate_phone(v)


class BulkLinkReactionRequest(BaseModel):
    link: str = Field(..., min_length=1, max_length=512)
    reaction: str = Field(default="👍", min_length=1, max_length=8)
    account_limit: int = Field(default=1, ge=1, le=100)


class PollVoteRequest(BaseModel):
    phone: str = Field(..., min_length=10, max_length=15)
    link: str = Field(..., min_length=1, max_length=512)
    option: int = Field(..., ge=1, le=20)

    @validator('phone')
    def validate_phone_format(cls, v):
        return validate_phone(v)


class BulkPollVoteRequest(BaseModel):
    link: str = Field(..., min_length=1, max_length=512)
    option: int = Field(..., ge=1, le=20)
    account_limit: int = Field(default=1, ge=1, le=100)


class PrivateMessageRequest(BaseModel):
    phone: str = Field(..., min_length=10, max_length=15)
    target: str = Field(..., min_length=1, max_length=256)
    message: str = Field(..., min_length=1, max_length=4096)

    @validator('phone')
    def validate_phone_format(cls, v):
        return validate_phone(v)


class BulkPrivateMessageRequest(BaseModel):
    target: str = Field(..., min_length=1, max_length=256)
    message: str = Field(..., min_length=1, max_length=4096)
    account_limit: int = Field(default=1, ge=1, le=100)


class BulkTargetRequest(BaseModel):
    target: str = Field(..., min_length=1, max_length=256)
    account_limit: int = Field(default=1, ge=1, le=100)


class CommentRequest(BaseModel):
    phone: str = Field(..., min_length=10, max_length=15)
    link: str = Field(..., min_length=1, max_length=512)
    text: str = Field(..., min_length=1, max_length=4096)

    @validator('phone')
    def validate_phone_format(cls, v):
        return validate_phone(v)


class BulkCommentRequest(BaseModel):
    link: str = Field(..., min_length=1, max_length=512)
    text: str = Field(..., min_length=1, max_length=4096)
    account_limit: int = Field(default=1, ge=1, le=100)


class KeywordRequest(BaseModel):
    keyword: str = Field(..., min_length=1, max_length=128)


class IgnoredUserRequest(BaseModel):
    user_id: str = Field(..., min_length=1, max_length=64)


# Link parsing helpers ported from Telegram-Panel

def _clean_telegram_link(link: str) -> str:
    clean_link = link.replace("https://", "").replace("http://", "").strip()
    if "?" in clean_link:
        clean_link = clean_link.split("?")[0]
    if "#" in clean_link:
        clean_link = clean_link.split("#")[0]
    return clean_link


def _parse_private_channel_link(clean_link: str):
    if "/c/" not in clean_link:
        return None
    parts = clean_link.split("/c/")
    if len(parts) != 2:
        return None
    chat_and_msg = parts[1].split("/")
    if len(chat_and_msg) < 2:
        return None
    try:
        chat_id_str = chat_and_msg[0].strip()
        message_id_str = chat_and_msg[-1].strip()
        if not chat_id_str.isdigit() or not message_id_str.isdigit():
            return None
        chat_id = int("-100" + chat_id_str)
        message_id = int(message_id_str)
        if message_id <= 0:
            return None
        return chat_id, message_id
    except Exception:
        return None


async def _parse_public_channel_link(clean_link: str, client=None):
    if "t.me/" not in clean_link:
        return None
    parts = clean_link.split("t.me/")
    if len(parts) != 2:
        return None
    rest = parts[1].split("/")
    if len(rest) < 2:
        return None
    try:
        chat_username = rest[0].strip()
        message_id_str = rest[-1].strip()
        if not message_id_str.isdigit():
            return None
        message_id = int(message_id_str)
        if message_id <= 0:
            return None
        if client:
            try:
                entity = await client.get_entity(chat_username)
                return entity, message_id
            except Exception:
                return chat_username, message_id
        return chat_username, message_id
    except Exception:
        return None


async def parse_telegram_link(link: str, client=None):
    clean_link = _clean_telegram_link(link)
    result = _parse_private_channel_link(clean_link)
    if result is not None:
        return result
    result = await _parse_public_channel_link(clean_link, client)
    if result is not None:
        return result
    return None, None


async def _resolve_telegram_target(client, target: str):
    """Resolve a username, phone, numeric id, or t.me link to an entity."""
    raw = target.strip()
    if raw.startswith("@"):
        raw = raw[1:]
    if raw.startswith("https://t.me/"):
        raw = raw.replace("https://t.me/", "").replace("http://t.me/", "")
    if raw.lstrip("-").isdigit():
        return await client.get_entity(int(raw))
    return await client.get_entity(raw)


async def _bulk_run(account_phones: List[str], operation, limit: int = 100):
    """Run an async operation across many phones with bounded concurrency."""
    if not account_phones:
        return [], 0, 0, []
    phones = account_phones[:limit]
    results = []
    success = 0
    failed = 0

    async def run_one(phone):
        nonlocal success, failed
        try:
            async with _TELEGRAM_PANEL_BULK_SEMAPHORE:
                res = await operation(phone)
                results.append({"phone": phone, "ok": True, "result": res})
                success += 1
        except FloodWaitError as e:
            await asyncio.sleep(e.seconds)
            results.append({"phone": phone, "ok": False, "error": f"flood_wait_{e.seconds}"})
            failed += 1
        except Exception as e:
            results.append({"phone": phone, "ok": False, "error": sanitize_error_message(e)})
            failed += 1

    await asyncio.gather(*[run_one(p) for p in phones], return_exceptions=True)
    return results, success, failed, []


async def _list_active_phones() -> List[str]:
    global _db
    if not _db:
        return []
    accounts = await _db.get_all_suite_sessions() if hasattr(_db, "get_all_suite_sessions") else []
    return [
        "".join(c for c in str(a.get("phone") or "") if c.isdigit())
        for a in accounts
        if str(a.get("status") or "").lower() == "active"
    ]


# ─────────────────────────────────────────────────────────────────────
# Account management
# ─────────────────────────────────────────────────────────────────────

@console_router.post("/api/console/account/{phone}/toggle")
async def api_console_toggle_account(phone: str, req: ToggleAccountRequest):
    operation_id = uuid.uuid4().hex
    start = time.time()
    global _db
    if not _db:
        raise HTTPException(status_code=503, detail="Database uninitialized")
    clean_phone = validate_phone(phone)
    try:
        target_status = "active" if req.enabled else "inactive"
        if hasattr(_db, "update_session_status"):
            _db.update_session_status(clean_phone, target_status, reason="web_console_toggle")
        _audit_log("/api/console/account/toggle", operation_id, "toggle_account", clean_phone, "success", time.time() - start)
        return {"status": "success", "phone": clean_phone, "enabled": req.enabled}
    except Exception as e:
        logger.exception("Toggle account failed for %s", clean_phone)
        raise HTTPException(status_code=500, detail=sanitize_error_message(e))


@console_router.delete("/api/console/account/{phone}")
async def api_console_delete_account(phone: str):
    operation_id = uuid.uuid4().hex
    start = time.time()
    global _db
    if not _db:
        raise HTTPException(status_code=503, detail="Database uninitialized")
    clean_phone = validate_phone(phone)
    try:
        # SuiteDatabase has no delete_session/source_accounts — the real
        # removal path is remove_account_permanently (src_accounts delete).
        deleted = False
        if hasattr(_db, "remove_account_permanently"):
            deleted = bool(_db.remove_account_permanently(clean_phone))
        if not deleted and hasattr(_db, "src_accounts"):
            # Some docs may carry the phone with a "+" prefix.
            res = _db.src_accounts.delete_one(
                {"phone": {"$in": [clean_phone, f"+{clean_phone}"]}})
            deleted = res.deleted_count > 0
        if not deleted and hasattr(_db, "delete_session"):
            _db.delete_session(clean_phone)
            deleted = True
        if not deleted:
            raise HTTPException(status_code=404, detail="Account not found")
        _audit_log("/api/console/account/delete", operation_id, "delete_account", clean_phone, "success", time.time() - start)
        return {"status": "success", "phone": clean_phone, "deleted": True}
    except HTTPException:
        raise
    except Exception as e:
        logger.exception("Delete account failed for %s", clean_phone)
        raise HTTPException(status_code=500, detail=sanitize_error_message(e))


@console_router.post("/api/console/account/{target_phone}/report-status")
async def api_console_check_report_status(target_phone: str):
    operation_id = uuid.uuid4().hex
    start = time.time()
    global _db
    if not _db:
        raise HTTPException(status_code=503, detail="Database uninitialized")
    report_bot = CONFIG.get("REPORT_CHECK_BOT", "")
    if not report_bot:
        return {"status": "success", "reported": False, "message": "REPORT_CHECK_BOT not configured"}
    clean_target = validate_phone(target_phone)
    phones = await _list_active_phones()
    if not phones:
        return {"status": "success", "reported": False, "message": "No active accounts"}
    try:
        async with managed_web_session(phones[0]) as (client, _):
            bot_entity = await client.get_entity(report_bot)
            msg = await client.send_message(bot_entity, f"+{clean_target}")
            await asyncio.sleep(2)
            reported = False
            async for response in client.iter_messages(bot_entity, limit=1):
                text = (response.text or "").lower()
                reported = any(k in text for k in ("reported", "banned", "restricted", "blocked", "yes", "true", "1"))
                try:
                    await msg.delete()
                    await response.delete()
                except Exception:
                    pass
            _audit_log("/api/console/account/report-status", operation_id, "report_status", clean_target, "success", time.time() - start)
            return {"status": "success", "reported": reported}
    except Exception as e:
        logger.exception("Report status check failed for %s", clean_target)
        raise HTTPException(status_code=500, detail=sanitize_error_message(e))


# ─────────────────────────────────────────────────────────────────────
# Groups, Keywords, Ignored Users, Stats
# ─────────────────────────────────────────────────────────────────────

@console_router.post("/api/console/update-groups")
async def api_console_update_groups():
    operation_id = uuid.uuid4().hex
    start = time.time()
    global _db
    if not _db:
        raise HTTPException(status_code=503, detail="Database uninitialized")
    phones = await _list_active_phones()
    all_groups = {}

    async def collect(phone):
        try:
            async with managed_web_session(phone) as (client, _):
                dialogs = await client.get_dialogs(limit=200)
                groups = []
                for d in dialogs:
                    if d.is_group or d.is_channel:
                        groups.append({
                            "id": str(d.id),
                            "title": d.name or "Unknown",
                            "username": getattr(getattr(d, "entity", None), "username", "") or "",
                        })
                all_groups[phone] = groups
        except Exception as e:
            logger.debug("update-groups failed for %s: %s", phone, e)

    await asyncio.gather(*[collect(p) for p in phones], return_exceptions=True)
    if hasattr(_db, "set_setting"):
        _db.set_setting(_GROUPS_SETTING, all_groups)
    _audit_log("/api/console/update-groups", operation_id, "update_groups", f"{len(all_groups)} accounts", "success", time.time() - start)
    return {"status": "success", "accounts": len(all_groups), "groups": all_groups}


@console_router.get("/api/console/groups")
async def api_console_get_groups():
    global _db
    if not _db:
        raise HTTPException(status_code=503, detail="Database uninitialized")
    groups = _db.get_setting(_GROUPS_SETTING, {}) if hasattr(_db, "get_setting") else {}
    total = sum(len(v) for v in (groups.values() if isinstance(groups, dict) else []))
    return {"status": "success", "groups": groups, "total": total}


@console_router.get("/api/console/keywords")
async def api_console_get_keywords():
    global _db
    if not _db:
        raise HTTPException(status_code=503, detail="Database uninitialized")
    keywords = _db.get_setting(_KEYWORDS_SETTING, []) if hasattr(_db, "get_setting") else []
    return {"status": "success", "keywords": keywords}


@console_router.post("/api/console/keywords")
async def api_console_add_keyword(req: KeywordRequest):
    global _db
    if not _db:
        raise HTTPException(status_code=503, detail="Database uninitialized")
    keywords = _db.get_setting(_KEYWORDS_SETTING, []) if hasattr(_db, "get_setting") else []
    if req.keyword not in keywords:
        keywords.append(req.keyword)
        if hasattr(_db, "set_setting"):
            _db.set_setting(_KEYWORDS_SETTING, keywords)
    return {"status": "success", "keywords": keywords}


@console_router.delete("/api/console/keywords/{keyword}")
async def api_console_remove_keyword(keyword: str):
    global _db
    if not _db:
        raise HTTPException(status_code=503, detail="Database uninitialized")
    keywords = _db.get_setting(_KEYWORDS_SETTING, []) if hasattr(_db, "get_setting") else []
    if keyword in keywords:
        keywords.remove(keyword)
        if hasattr(_db, "set_setting"):
            _db.set_setting(_KEYWORDS_SETTING, keywords)
    return {"status": "success", "keywords": keywords}


@console_router.get("/api/console/ignored-users")
async def api_console_get_ignored_users():
    global _db
    if not _db:
        raise HTTPException(status_code=503, detail="Database uninitialized")
    users = _db.get_setting(_IGNORED_USERS_SETTING, []) if hasattr(_db, "get_setting") else []
    return {"status": "success", "ignored_users": users}


@console_router.post("/api/console/ignored-users")
async def api_console_add_ignored_user(req: IgnoredUserRequest):
    global _db
    if not _db:
        raise HTTPException(status_code=503, detail="Database uninitialized")
    users = _db.get_setting(_IGNORED_USERS_SETTING, []) if hasattr(_db, "get_setting") else []
    if req.user_id not in users:
        users.append(req.user_id)
        if hasattr(_db, "set_setting"):
            _db.set_setting(_IGNORED_USERS_SETTING, users)
    return {"status": "success", "ignored_users": users}


@console_router.delete("/api/console/ignored-users/{user_id}")
async def api_console_remove_ignored_user(user_id: str):
    global _db
    if not _db:
        raise HTTPException(status_code=503, detail="Database uninitialized")
    users = _db.get_setting(_IGNORED_USERS_SETTING, []) if hasattr(_db, "get_setting") else []
    if user_id in users:
        users.remove(user_id)
        if hasattr(_db, "set_setting"):
            _db.set_setting(_IGNORED_USERS_SETTING, users)
    return {"status": "success", "ignored_users": users}


@console_router.get("/api/console/stats")
async def api_console_panel_stats():
    global _db
    if not _db:
        raise HTTPException(status_code=503, detail="Database uninitialized")
    accounts = await _db.get_all_suite_sessions() if hasattr(_db, "get_all_suite_sessions") else []
    active = len([a for a in accounts if str(a.get("status") or "").lower() == "active"])
    groups = _db.get_setting(_GROUPS_SETTING, {}) if hasattr(_db, "get_setting") else {}
    total_groups = sum(len(v) for v in (groups.values() if isinstance(groups, dict) else []))
    keywords = _db.get_setting(_KEYWORDS_SETTING, []) if hasattr(_db, "get_setting") else []
    return {
        "status": "success",
        "total_accounts": len(accounts),
        "active_accounts": active,
        "total_groups": total_groups,
        "keywords": len(keywords),
        "ignored_users": len(_db.get_setting(_IGNORED_USERS_SETTING, []) if hasattr(_db, "get_setting") else []),
    }


# ─────────────────────────────────────────────────────────────────────
# Individual actions
# ─────────────────────────────────────────────────────────────────────

@console_router.post("/api/console/reaction")
async def api_console_reaction(req: LinkReactionRequest):
    operation_id = uuid.uuid4().hex
    start = time.time()
    global _db
    if not _db:
        raise HTTPException(status_code=503, detail="Database uninitialized")
    clean_phone = validate_phone(req.phone)
    try:
        async with managed_web_session(clean_phone) as (client, _):
            chat_entity, message_id = await parse_telegram_link(req.link, client)
            if chat_entity is None or message_id is None:
                raise HTTPException(status_code=400, detail="Could not parse Telegram link")
            if isinstance(chat_entity, str):
                chat_entity = await client.get_entity(chat_entity)
            await client(SendReactionRequest(peer=chat_entity, msg_id=message_id, reaction=[ReactionEmoji(emoticon=req.reaction)]))
            _audit_log("/api/console/reaction", operation_id, "reaction", clean_phone, "success", time.time() - start)
            return {"status": "success", "message": f"Reaction {req.reaction} applied"}
    except HTTPException:
        raise
    except Exception as e:
        logger.exception("Reaction failed for %s", clean_phone)
        raise HTTPException(status_code=500, detail=sanitize_error_message(e))


@console_router.post("/api/console/poll-vote")
async def api_console_poll_vote(req: PollVoteRequest):
    operation_id = uuid.uuid4().hex
    start = time.time()
    global _db
    if not _db:
        raise HTTPException(status_code=503, detail="Database uninitialized")
    clean_phone = validate_phone(req.phone)
    try:
        async with managed_web_session(clean_phone) as (client, _):
            chat_entity, message_id = await parse_telegram_link(req.link, client)
            if chat_entity is None or message_id is None:
                raise HTTPException(status_code=400, detail="Could not parse Telegram link")
            if isinstance(chat_entity, str):
                chat_entity = await client.get_entity(chat_entity)
            message = await client.get_messages(chat_entity, ids=message_id)
            if not message or not message.poll:
                raise HTTPException(status_code=400, detail="Link does not point to a poll")
            answers = message.poll.poll.answers
            option_index = req.option - 1
            if option_index < 0 or option_index >= len(answers):
                raise HTTPException(status_code=400, detail=f"Invalid option. Poll has {len(answers)} options.")
            await client(SendVoteRequest(peer=chat_entity, msg_id=message_id, options=[answers[option_index].option]))
            _audit_log("/api/console/poll-vote", operation_id, "poll_vote", clean_phone, "success", time.time() - start)
            return {"status": "success", "message": f"Voted for option {req.option}"}
    except HTTPException:
        raise
    except Exception as e:
        logger.exception("Poll vote failed for %s", clean_phone)
        raise HTTPException(status_code=500, detail=sanitize_error_message(e))


@console_router.post("/api/console/leave-chat")
async def api_console_leave_chat(req: TargetRequest):
    operation_id = uuid.uuid4().hex
    start = time.time()
    global _db
    if not _db:
        raise HTTPException(status_code=503, detail="Database uninitialized")
    clean_phone = validate_phone(req.phone)
    try:
        async with managed_web_session(clean_phone) as (client, _):
            entity = await _resolve_telegram_target(client, req.target)
            await client.delete_dialog(entity)
            _audit_log("/api/console/leave-chat", operation_id, "leave_chat", clean_phone, "success", time.time() - start)
            return {"status": "success", "message": f"Left {req.target}"}
    except Exception as e:
        logger.exception("Leave chat failed for %s", clean_phone)
        raise HTTPException(status_code=500, detail=sanitize_error_message(e))


@console_router.post("/api/console/block-user")
async def api_console_block_user(req: TargetRequest):
    operation_id = uuid.uuid4().hex
    start = time.time()
    global _db
    if not _db:
        raise HTTPException(status_code=503, detail="Database uninitialized")
    clean_phone = validate_phone(req.phone)
    try:
        async with managed_web_session(clean_phone) as (client, _):
            entity = await _resolve_telegram_target(client, req.target)
            await client(BlockRequest(entity))
            _audit_log("/api/console/block-user", operation_id, "block_user", clean_phone, "success", time.time() - start)
            return {"status": "success", "message": f"Blocked {req.target}"}
    except Exception as e:
        logger.exception("Block user failed for %s", clean_phone)
        raise HTTPException(status_code=500, detail=sanitize_error_message(e))


@console_router.post("/api/console/send-private")
async def api_console_send_private(req: PrivateMessageRequest):
    operation_id = uuid.uuid4().hex
    start = time.time()
    global _db
    if not _db:
        raise HTTPException(status_code=503, detail="Database uninitialized")
    clean_phone = validate_phone(req.phone)
    try:
        async with managed_web_session(clean_phone) as (client, _):
            entity = await _resolve_telegram_target(client, req.target)
            await client.send_message(entity, req.message)
            _audit_log("/api/console/send-private", operation_id, "send_private", clean_phone, "success", time.time() - start)
            return {"status": "success", "message": f"Message sent to {req.target}"}
    except Exception as e:
        logger.exception("Send private failed for %s", clean_phone)
        raise HTTPException(status_code=500, detail=sanitize_error_message(e))


@console_router.post("/api/console/comment")
async def api_console_comment(req: CommentRequest):
    operation_id = uuid.uuid4().hex
    start = time.time()
    global _db
    if not _db:
        raise HTTPException(status_code=503, detail="Database uninitialized")
    clean_phone = validate_phone(req.phone)
    try:
        async with managed_web_session(clean_phone) as (client, _):
            chat_entity, message_id = await parse_telegram_link(req.link, client)
            if chat_entity is None or message_id is None:
                raise HTTPException(status_code=400, detail="Could not parse Telegram link")
            if isinstance(chat_entity, str):
                chat_entity = await client.get_entity(chat_entity)
            await client.send_message(chat_entity, req.text, reply_to=message_id)
            _audit_log("/api/console/comment", operation_id, "comment", clean_phone, "success", time.time() - start)
            return {"status": "success", "message": "Comment posted"}
    except HTTPException:
        raise
    except Exception as e:
        logger.exception("Comment failed for %s", clean_phone)
        raise HTTPException(status_code=500, detail=sanitize_error_message(e))


# ─────────────────────────────────────────────────────────────────────
# Bulk actions
# ─────────────────────────────────────────────────────────────────────

async def _bulk_execute(req, single_op, result_msg: str):
    global _db
    if not _db:
        raise HTTPException(status_code=503, detail="Database uninitialized")
    phones = (await _list_active_phones())[:req.account_limit]
    if not phones:
        raise HTTPException(status_code=400, detail="No active accounts available")
    _, success, failed, _ = await _bulk_run(phones, single_op, req.account_limit)
    return {"status": "success", "success": success, "failed": failed, "message": result_msg}


@console_router.post("/api/console/bulk-reaction")
async def api_console_bulk_reaction(req: BulkLinkReactionRequest):
    async def op(phone):
        async with managed_web_session(phone) as (client, _):
            chat_entity, message_id = await parse_telegram_link(req.link, client)
            if chat_entity is None or message_id is None:
                raise ValueError("Could not parse link")
            if isinstance(chat_entity, str):
                chat_entity = await client.get_entity(chat_entity)
            await client(SendReactionRequest(peer=chat_entity, msg_id=message_id, reaction=[ReactionEmoji(emoticon=req.reaction)]))
    return await _bulk_execute(req, op, f"Bulk reaction {req.reaction} finished")


@console_router.post("/api/console/bulk-poll-vote")
async def api_console_bulk_poll_vote(req: BulkPollVoteRequest):
    async def op(phone):
        async with managed_web_session(phone) as (client, _):
            chat_entity, message_id = await parse_telegram_link(req.link, client)
            if chat_entity is None or message_id is None:
                raise ValueError("Could not parse link")
            if isinstance(chat_entity, str):
                chat_entity = await client.get_entity(chat_entity)
            message = await client.get_messages(chat_entity, ids=message_id)
            if not message or not message.poll:
                raise ValueError("Not a poll")
            answers = message.poll.poll.answers
            idx = req.option - 1
            if idx < 0 or idx >= len(answers):
                raise ValueError("Invalid option")
            await client(SendVoteRequest(peer=chat_entity, msg_id=message_id, options=[answers[idx].option]))
    return await _bulk_execute(req, op, f"Bulk poll vote option {req.option} finished")


@console_router.post("/api/console/bulk-leave")
async def api_console_bulk_leave(req: BulkTargetRequest):
    async def op(phone):
        async with managed_web_session(phone) as (client, _):
            entity = await _resolve_telegram_target(client, req.target)
            await client.delete_dialog(entity)
    return await _bulk_execute(req, op, "Bulk leave finished")


@console_router.post("/api/console/bulk-block")
async def api_console_bulk_block(req: BulkTargetRequest):
    async def op(phone):
        async with managed_web_session(phone) as (client, _):
            entity = await _resolve_telegram_target(client, req.target)
            await client(BlockRequest(entity))
    return await _bulk_execute(req, op, "Bulk block finished")


@console_router.post("/api/console/bulk-send-private")
async def api_console_bulk_send_private(req: BulkPrivateMessageRequest):
    async def op(phone):
        async with managed_web_session(phone) as (client, _):
            entity = await _resolve_telegram_target(client, req.target)
            await client.send_message(entity, req.message)
    return await _bulk_execute(req, op, "Bulk private message finished")


@console_router.post("/api/console/bulk-comment")
async def api_console_bulk_comment(req: BulkCommentRequest):
    async def op(phone):
        async with managed_web_session(phone) as (client, _):
            chat_entity, message_id = await parse_telegram_link(req.link, client)
            if chat_entity is None or message_id is None:
                raise ValueError("Could not parse link")
            if isinstance(chat_entity, str):
                chat_entity = await client.get_entity(chat_entity)
            await client.send_message(chat_entity, req.text, reply_to=message_id)
    return await _bulk_execute(req, op, "Bulk comment finished")


def _media_cache_path(key: str) -> Path:
    safe = re.sub(r"[^a-zA-Z0-9._-]+", "_", key)[:180]
    return _MEDIA_DIR / safe


def _media_mem_get(key: str):
    item = _media_mem.get(key)
    if not item:
        return None
    _media_mem.move_to_end(key)
    return item


def _media_mem_put(key: str, payload: tuple):
    _media_mem[key] = payload
    _media_mem.move_to_end(key)
    while len(_media_mem) > _MEDIA_MEM_MAX:
        _media_mem.popitem(last=False)


def _purge_media_disk():
    try:
        if not _MEDIA_DIR.exists():
            return
        now = time.time()
        for path in _MEDIA_DIR.iterdir():
            try:
                if now - path.stat().st_mtime > _MEDIA_TTL:
                    path.unlink(missing_ok=True)
            except Exception:
                continue
    except Exception:
        logger.debug("media disk purge skipped", exc_info=True)


def _parse_byte_range(header: Optional[str], size: int):
    if not header or not header.startswith("bytes=") or size <= 0:
        return None
    spec = header[6:].split(",")[0].strip()
    start_s, _, end_s = spec.partition("-")
    try:
        if start_s == "":
            length = int(end_s or 0)
            start = max(size - length, 0)
            end = size - 1
        else:
            start = int(start_s)
            end = int(end_s) if end_s else min(start + 512 * 1024 - 1, size - 1)
    except ValueError:
        return None
    if start < 0 or start >= size or end < start:
        return None
    return start, min(end, size - 1)


@console_router.get("/api/console/config")
async def api_console_config():
    return {
        "status": "success",
        "history_slice": 40,
        "dialog_limit": 100,
        "sse_chat_seconds": 2,
        "sse_dialog_seconds": 15,
        "web_hold_max": WEB_HOLD_MAX,
        "web_hold_idle": WEB_HOLD_IDLE_SECONDS,
    }


@console_router.post("/api/console/warm/{phone}")
async def api_console_warm(phone: str):
    clean_phone = validate_phone(phone)
    try:
        async with managed_web_session(clean_phone) as (client, _):
            await client.get_me()
        return {"status": "success", "phone": clean_phone}
    except HTTPException:
        raise
    except FloodWaitError as e:
        return _flood_response(e)
    except PermissionError as e:
        raise HTTPException(status_code=409, detail=str(e))


@console_router.get("/api/console/media/{phone}/{chat_id}/{msg_id}")
async def api_console_media(
    request: Request,
    phone: str,
    chat_id: str,
    msg_id: int,
    size: str = Query("thumb"),
    download: bool = Query(False),
    filename: str = Query(""),
):
    global _media_flood_until
    clean_phone = validate_phone(phone)
    chat_id = validate_chat_id(chat_id)
    kind = "full" if str(size).lower() == "full" else "thumb"
    cache_key = f"{clean_phone}_{chat_id}_{int(msg_id)}_{kind}"
    etag = hashlib.md5(cache_key.encode("utf-8")).hexdigest()
    if request.headers.get("if-none-match") == etag:
        return Response(status_code=304, headers={"ETag": etag, "Cache-Control": "public, max-age=604800, immutable"})
    cached = _media_mem_get(cache_key)
    disk = _media_cache_path(cache_key)
    body = None
    mime = "image/jpeg"
    if cached:
        body, mime = cached
    elif disk.exists() and time.time() - disk.stat().st_mtime < _MEDIA_TTL:
        body = disk.read_bytes()
        mime = "video/mp4" if kind == "full" else "image/jpeg"
        _media_mem_put(cache_key, (body, mime))
    if body is None:
        if time.time() < _media_flood_until:
            retry = int(_media_flood_until - time.time()) + 1
            return JSONResponse(
                status_code=429,
                content={"status": "error", "reason": f"Flood wait {retry}s", "retry_after": retry},
                headers={"Retry-After": str(retry)},
            )
        try:
            async with _media_sem:
                async with managed_web_session(clean_phone) as (client, _):
                    peer = await resolve_peer(client, chat_id)
                    msg = await client.get_messages(peer, ids=int(msg_id))
                    if not msg or not getattr(msg, "media", None):
                        raise HTTPException(status_code=404, detail="Media not found")
                    buf = io.BytesIO()
                    if kind == "thumb":
                        thumb = _preview_thumb(msg.media)
                        await client.download_media(msg, file=buf, thumb=thumb)
                    else:
                        await client.download_media(msg, file=buf)
                    body = buf.getvalue()
                    doc = getattr(getattr(msg, "media", None), "document", None)
                    mime = str(getattr(doc, "mime_type", "") or "") or ("image/jpeg" if kind == "thumb" else "application/octet-stream")
                    if isinstance(getattr(msg, "media", None), MessageMediaPhoto):
                        mime = "image/jpeg"
        except HTTPException:
            raise
        except FloodWaitError as e:
            _media_flood_until = time.time() + int(getattr(e, "seconds", 1) or 1)
            return _flood_response(e)
        except PermissionError as e:
            raise HTTPException(status_code=409, detail=str(e))
        except Exception:
            logger.debug("media download failed phone=%s msg=%s", clean_phone, msg_id, exc_info=True)
            raise HTTPException(status_code=404, detail="Media not found")
        if not body:
            raise HTTPException(status_code=404, detail="Media not found")
        _MEDIA_DIR.mkdir(parents=True, exist_ok=True)
        try:
            disk.write_bytes(body)
        except Exception:
            logger.debug("media disk write skipped", exc_info=True)
        _media_mem_put(cache_key, (body, mime))
        _purge_media_disk()
    headers = {
        "ETag": etag,
        "Cache-Control": "public, max-age=604800, immutable",
        "Accept-Ranges": "bytes",
        "Content-Type": mime,
    }
    if download:
        safe_name = re.sub(r"[^A-Za-z0-9._ -]+", "_", str(filename or "")).strip()[:120]
        if not safe_name:
            ext = {
                "image/jpeg": ".jpg",
                "image/png": ".png",
                "image/webp": ".webp",
                "video/mp4": ".mp4",
                "audio/mpeg": ".mp3",
                "audio/ogg": ".ogg",
                "application/pdf": ".pdf",
            }.get(mime, "")
            safe_name = f"media_{msg_id}{ext}"
        headers["Content-Disposition"] = f'attachment; filename="{safe_name}"'
    rng = _parse_byte_range(request.headers.get("range"), len(body))
    if rng:
        start, end = rng
        chunk = body[start:end + 1]
        headers["Content-Range"] = f"bytes {start}-{end}/{len(body)}"
        headers["Content-Length"] = str(len(chunk))
        return Response(content=chunk, status_code=206, headers=headers, media_type=mime)
    headers["Content-Length"] = str(len(body))
    return Response(content=body, status_code=200, headers=headers, media_type=mime)


@console_router.post("/api/console/read")
async def api_console_read(req: ReadChatRequest):
    clean_phone = validate_phone(req.phone)
    try:
        async with managed_web_session(clean_phone) as (client, _):
            peer = await resolve_peer(client, req.chat_id)
            await client.send_read_acknowledge(peer, max_id=req.max_id or None)
        return {"status": "success"}
    except HTTPException:
        raise
    except FloodWaitError as e:
        return _flood_response(e)
    except PermissionError as e:
        raise HTTPException(status_code=409, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=500, detail=sanitize_error_message(e))


@console_router.post("/api/console/typing")
async def api_console_typing(req: TypingRequest):
    clean_phone = validate_phone(req.phone)
    try:
        async with managed_web_session(clean_phone) as (client, _):
            peer = await resolve_peer(client, req.chat_id)
            await client(SetTypingRequest(peer=peer, action=SendMessageTypingAction()))
        return {"status": "success"}
    except HTTPException:
        raise
    except FloodWaitError as e:
        return _flood_response(e)
    except PermissionError as e:
        raise HTTPException(status_code=409, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=500, detail=sanitize_error_message(e))


@console_router.post("/api/console/react")
async def api_console_react_message(req: ReactMessageRequest):
    clean_phone = validate_phone(req.phone)
    try:
        async with managed_web_session(clean_phone) as (client, _):
            peer = await resolve_peer(client, req.chat_id)
            await client(SendReactionRequest(peer=peer, msg_id=req.msg_id, reaction=[ReactionEmoji(emoticon=req.reaction)]))
        return {"status": "success", "message": f"Reaction {req.reaction} applied"}
    except HTTPException:
        raise
    except FloodWaitError as e:
        return _flood_response(e)
    except PermissionError as e:
        raise HTTPException(status_code=409, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=500, detail=sanitize_error_message(e))


@console_router.post("/api/console/mute")
async def api_console_mute(req: MuteChatRequest):
    clean_phone = validate_phone(req.phone)
    try:
        async with managed_web_session(clean_phone) as (client, _):
            peer = await resolve_peer(client, req.chat_id)
            until = 2 ** 31 - 1 if req.mute else 0
            await client(UpdateNotifySettingsRequest(
                peer=InputNotifyPeer(peer=peer),
                settings=InputPeerNotifySettings(mute_until=until),
            ))
        return {"status": "success", "muted": req.mute}
    except HTTPException:
        raise
    except FloodWaitError as e:
        return _flood_response(e)
    except PermissionError as e:
        raise HTTPException(status_code=409, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=500, detail=sanitize_error_message(e))


@console_router.post("/api/console/pin-message")
async def api_console_pin_message(req: PinMessageRequest):
    clean_phone = validate_phone(req.phone)
    try:
        async with managed_web_session(clean_phone) as (client, _):
            peer = await resolve_peer(client, req.chat_id)
            await client(UpdatePinnedMessageRequest(peer=peer, id=req.msg_id, unpin=not req.pin))
        return {"status": "success", "pinned": req.pin}
    except HTTPException:
        raise
    except FloodWaitError as e:
        return _flood_response(e)
    except PermissionError as e:
        raise HTTPException(status_code=409, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=500, detail=sanitize_error_message(e))


@console_router.post("/api/console/poll-vote-message")
async def api_console_poll_vote_message(req: PollVoteMessageRequest):
    clean_phone = validate_phone(req.phone)
    try:
        async with managed_web_session(clean_phone) as (client, _):
            peer = await resolve_peer(client, req.chat_id)
            message = await client.get_messages(peer, ids=req.msg_id)
            poll = getattr(message, "poll", None) if message else None
            inner = getattr(poll, "poll", None) if poll is not None else None
            answers = list(getattr(inner, "answers", None) or [])
            option_index = req.option - 1
            if not answers or option_index < 0 or option_index >= len(answers):
                raise HTTPException(status_code=400, detail="Invalid poll option")
            await client(SendVoteRequest(peer=peer, msg_id=req.msg_id, options=[answers[option_index].option]))
        return {"status": "success", "message": f"Voted for option {req.option}"}
    except HTTPException:
        raise
    except FloodWaitError as e:
        return _flood_response(e)
    except PermissionError as e:
        raise HTTPException(status_code=409, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=500, detail=sanitize_error_message(e))


@console_router.post("/api/console/upload")
async def api_console_upload(
    phone: str = Form(...),
    chat_id: str = Form(...),
    caption: str = Form(""),
    file: UploadFile = File(...),
):
    clean_phone = validate_phone(phone)
    chat_id = validate_chat_id(chat_id)
    data = await file.read()
    if not data:
        raise HTTPException(status_code=400, detail="Empty file")
    if len(data) > 32 * 1024 * 1024:
        raise HTTPException(status_code=413, detail="File too large")
    try:
        async with managed_web_session(clean_phone) as (client, _):
            peer = await resolve_peer(client, chat_id)
            uploaded = await client.upload_file(data, file_name=file.filename or "upload.bin")
            sent = await client.send_file(peer, uploaded, caption=(caption or "")[:1024])
        return {"status": "success", "id": getattr(sent, "id", None)}
    except HTTPException:
        raise
    except FloodWaitError as e:
        return _flood_response(e)
    except PermissionError as e:
        raise HTTPException(status_code=409, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=500, detail=sanitize_error_message(e))


@console_router.get("/api/console/sessions/{phone}")
async def api_console_sessions(phone: str):
    clean_phone = validate_phone(phone)
    try:
        async with managed_web_session(clean_phone) as (client, _):
            result = await client(GetAuthorizationsRequest())
        rows = []
        for item in getattr(result, "authorizations", None) or []:
            rows.append({
                "hash": str(getattr(item, "hash", "")),
                "device": getattr(item, "device_model", "") or "",
                "platform": getattr(item, "platform", "") or "",
                "app": getattr(item, "app_name", "") or "",
                "ip": getattr(item, "ip", "") or "",
                "country": getattr(item, "country", "") or "",
                "current": bool(getattr(item, "current", False)),
                "date_active": int(getattr(item, "date_active", 0) or 0),
            })
        return {"status": "success", "sessions": rows}
    except HTTPException:
        raise
    except FloodWaitError as e:
        return _flood_response(e)
    except PermissionError as e:
        raise HTTPException(status_code=409, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=500, detail=sanitize_error_message(e))


def serialize_message(msg, clean_phone: str, chat_id: str) -> dict:
    """One canonical message row for chat-history AND live SSE events.

    Keeps buttons/entities/media identical everywhere so a live bot
    reply never clobbers the richer history row (or vice versa).
    """
    markup_kind, button_rows = _message_buttons(msg)
    service = isinstance(msg, MessageService) or type(msg).__name__ == "MessageService"
    text = str(getattr(msg, "message", "") or "").strip()
    ist_date = msg.date + datetime.timedelta(hours=5, minutes=30) if getattr(msg, "date", None) else None
    time_node = ist_date.strftime("%H:%M") if ist_date else ""
    media_type = "text"
    media_data = None
    is_round = False
    is_gif = False
    is_sticker = False

    if getattr(msg, "media", None):
        if isinstance(msg.media, MessageMediaPhoto):
            media_type = "photo"
            media_data = {"type": "photo", "url": None, "preview": True, "caption": text or ""}
        elif isinstance(msg.media, MessageMediaDocument):
            doc = msg.media.document
            attrs = doc.attributes
            file_name = "Document"
            is_voice = False
            is_video = False
            size = doc.size
            duration = 0
            for attr in attrs:
                if isinstance(attr, DocumentAttributeFilename):
                    file_name = attr.file_name
                elif isinstance(attr, DocumentAttributeAudio):
                    is_voice = attr.voice
                    duration = attr.duration
                elif isinstance(attr, DocumentAttributeVideo):
                    is_video = True
                    duration = attr.duration
                    is_round = bool(getattr(attr, "round_message", False))
                elif isinstance(attr, DocumentAttributeAnimated):
                    is_gif = True
                elif isinstance(attr, DocumentAttributeSticker):
                    is_sticker = True
            if is_sticker:
                media_type = "sticker"
                media_data = {"type": "sticker", "filename": file_name, "size": f"{size // 1024} KB", "url": None, "preview": True}
            elif is_gif:
                media_type = "gif"
                media_data = {"type": "gif", "filename": file_name, "size": f"{size // 1024} KB", "url": None, "preview": True}
            elif is_voice:
                media_type = "audio"
                media_data = {"type": "audio", "filename": file_name, "size": f"{size // 1024} KB", "duration": duration, "url": None, "preview": True, "voice": True}
            elif is_video:
                media_type = "video"
                media_data = {"type": "video", "filename": file_name, "size": f"{size // 1024} KB", "duration": duration, "url": None, "preview": True, "round": is_round}
            else:
                media_type = "file"
                media_data = {"type": "file", "filename": file_name, "size": f"{size // 1024} KB", "url": None, "preview": True}
        elif isinstance(msg.media, MessageMediaWebPage):
            media_type = "link"
            page = getattr(msg.media, "webpage", None)
            media_data = {"type": "link", "url": getattr(page, "url", None), "title": getattr(page, "title", None)}
        else:
            media_type = "document"
            media_data = {"type": "document", "url": None}

    if media_data is not None:
        media_data["stream_url"] = f"/api/console/media/{clean_phone}/{chat_id}/{msg.id}"
        media_data["stripped_thumb"] = _stripped_thumb_b64(msg.media)

    sender_name = "User"
    if getattr(msg, "sender", None):
        sender_name = getattr(msg.sender, "first_name", "") or getattr(msg.sender, "title", "User")

    fwd = getattr(msg, "fwd_from", None)
    forward_from = None
    if fwd is not None:
        forward_from = getattr(fwd, "from_name", None) or str(getattr(fwd, "from_id", "") or "") or "Forwarded"
    reply_header = getattr(msg, "reply_to", None)
    reply_to_id = getattr(msg, "reply_to_msg_id", None) or getattr(reply_header, "reply_to_msg_id", None)

    return {
        "id": msg.id,
        "text": text,
        "time": time_node,
        "date": int(msg.date.timestamp()) if getattr(msg, "date", None) else 0,
        "is_self": bool(getattr(msg, "out", False)),
        "outgoing": bool(getattr(msg, "out", False)),
        "media_type": media_type,
        "media": media_data,
        "sender_name": str(sender_name).strip(),
        "buttons": button_rows,
        "markup": markup_kind,
        "links": _message_links(msg),
        "entities": _serialize_entities(msg),
        "reactions": _serialize_reactions(msg),
        "poll": _serialize_poll(msg),
        "webpage": _serialize_webpage(msg),
        "edit_date": int(msg.edit_date.timestamp()) if getattr(msg, "edit_date", None) else 0,
        "edited": bool(getattr(msg, "edit_date", None)),
        "views": int(getattr(msg, "views", 0) or 0),
        "forward_from": forward_from,
        "reply_to_msg_id": reply_to_id,
        "reply_to_sender": str(sender_name).strip() if reply_to_id else "",
        "reply_to_text": "",
        "service": service,
        "call": _call_details(msg),
    }


@console_router.get("/api/console/events/{phone}")
async def api_console_events(
    phone: str,
    chat_id: Optional[str] = Query(None),
    min_id: int = Query(0, ge=0),
):
    clean_phone = validate_phone(phone)
    watch = validate_chat_id(chat_id) if chat_id else ""

    async def _stream():
        last_min = int(min_id or 0)
        last_dialogs = 0.0
        try:
            while True:
                now = time.time()
                payload = {"status": "ok", "phone": clean_phone, "messages": [], "dialogs": []}
                try:
                    async with managed_web_session(clean_phone) as (client, _):
                        if watch:
                            kwargs = {"limit": 20}
                            if last_min:
                                kwargs["min_id"] = last_min
                            fresh = await client.get_messages(await resolve_peer(client, watch), **kwargs)
                            batch = []
                            for msg in reversed(list(fresh or [])):
                                mid = int(getattr(msg, "id", 0) or 0)
                                if last_min and mid <= last_min:
                                    continue
                                # Full shape (same as chat-history rows) so live
                                # bot replies keep buttons/entities/media instead
                                # of thin rows clobbering the thread.
                                try:
                                    row = serialize_message(msg, clean_phone, watch)
                                except Exception:
                                    row = {
                                        "id": mid,
                                        "text": str(getattr(msg, "message", "") or ""),
                                        "date": int(msg.date.timestamp()) if getattr(msg, "date", None) else 0,
                                        "outgoing": bool(getattr(msg, "out", False)),
                                        "sender_name": str(getattr(getattr(msg, "sender", None), "first_name", "") or getattr(getattr(msg, "sender", None), "title", "") or "User"),
                                    }
                                batch.append(row)
                                if mid > last_min:
                                    last_min = mid
                            payload["messages"] = batch
                            if batch:
                                yield f"event: message.new\ndata: {json.dumps(payload)}\n\n"
                        if now - last_dialogs >= 14:
                            last_dialogs = now
                            dialogs = []
                            try:
                                for chat in await client.get_dialogs(limit=40):
                                    dialogs.append({
                                        "id": str(getattr(chat, "id", "")),
                                        "unread_count": getattr(chat, "unread_count", 0) or 0,
                                        "last_message": str(getattr(getattr(chat, "message", None), "message", "") or "")[:80],
                                        "last_date": int(chat.date.timestamp()) if getattr(chat, "date", None) else 0,
                                        "title": chat.name or "",
                                    })
                            except Exception:
                                dialogs = []
                            payload["dialogs"] = dialogs
                            yield f"event: dialogs.partial\ndata: {json.dumps(payload)}\n\n"
                        if not payload["messages"] and now - last_dialogs < 14:
                            yield "event: ping\ndata: {}\n\n"
                except HTTPException as exc:
                    if exc.status_code == 409:
                        yield f"event: busy\ndata: {json.dumps({'reason': str(exc.detail)})}\n\n"
                    elif exc.status_code == 429:
                        yield f"event: flood\ndata: {json.dumps({'reason': str(exc.detail)})}\n\n"
                    else:
                        yield f"event: broken\ndata: {json.dumps({'reason': str(exc.detail)})}\n\n"
                except FloodWaitError as e:
                    yield f"event: flood\ndata: {json.dumps({'retry_after': int(getattr(e, 'seconds', 1) or 1)})}\n\n"
                    await asyncio.sleep(int(getattr(e, "seconds", 1) or 1))
                    continue
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    yield f"event: broken\ndata: {json.dumps({'reason': type(exc).__name__})}\n\n"
                await asyncio.sleep(2)
        except asyncio.CancelledError:
            return

    return StreamingResponse(
        _stream(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


from web_panel_ops import register_panel_routes
from web_console_suite import register_suite_routes

register_panel_routes(console_router)
register_suite_routes(console_router)


# Export for app initialization
def get_console_router():
    """Return the console router with security middleware applied."""
    return console_router