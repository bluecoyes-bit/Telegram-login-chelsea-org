#!/usr/bin/env python3

import os, sys, asyncio, logging, random, time, pathlib, ssl, re, gc, socket, json, secrets
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Optional, Dict, List, Any, Callable, Set
from collections import OrderedDict
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from enum import Enum, auto
import uvicorn
from telethon import TelegramClient, events, Button
from telethon.sessions import StringSession
from telethon.tl.types import User, InputPeerChannel, InputPeerUser, CodeSettings
from telethon.tl.functions.channels import InviteToChannelRequest, JoinChannelRequest
from telethon.tl.functions.messages import (
    DeleteHistoryRequest, CheckChatInviteRequest, ImportChatInviteRequest,
)
from telethon.tl.functions.contacts import GetContactsRequest
from telethon.errors import *
from fastapi import FastAPI, HTTPException, Depends, Header, Query, Request
from fastapi.responses import HTMLResponse, FileResponse, Response, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field
import gc
import httpx
import subprocess

from config import CONFIG, profile_for, FARM_SALT, APP_VER, LANG_PACK, TZ, LANG
from bson import ObjectId
from database import (
    SuiteDatabase,
    RECOVERABLE_HEALTH_STATUSES,
    PERMANENT_DEAD_STATUSES,
    AUDITOR_POOL_STATUSES,
    MODULE_REST_FIELDS,
    is_usable_session_key,
    is_module_rest_active,
    BAD_SEED_API_IDS,
)
from resource_manager import (
    ProxyManager,
    ProxyLeaseManager,
    AccountLeaseManager,
    SessionManager,
    SessionAlreadyOwnedError,
    SessionLifecycleState,
    SessionLease,
    register_auditor_hooks,
    resolve_account_device,
    compute_session_fingerprint,
)
from exception_classifier import (
    ErrorCategory,
    classify_exception,
    classify_connection_error,
)

from collections import OrderedDict


# ── 🔥 TTL-BOUNDED CACHE for session authorization checks ──
class TTLCache(OrderedDict):
    """Simple TTL-bounded OrderedDict replacing unbounded dict."""
    def __init__(self, maxsize: int = 512, ttl: float = 300.0):
        super().__init__()
        self.maxsize = maxsize
        self.ttl = ttl
        self._timestamps: Dict[str, float] = {}

    def __contains__(self, key):
        if key not in self._timestamps:
            return False
        if time.time() - self._timestamps[key] > self.ttl:
            self._timestamps.pop(key, None)
            super().pop(key, None)
            return False
        return super().__contains__(key)

    def __getitem__(self, key):
        if key not in self._timestamps:
            raise KeyError(key)
        if time.time() - self._timestamps[key] > self.ttl:
            self._timestamps.pop(key, None)
            super().pop(key, None)
            raise KeyError(key)
        value = super().__getitem__(key)
        self.move_to_end(key)
        return value

    def __setitem__(self, key, value):
        if len(self) >= self.maxsize:
            oldest = next(iter(self))
            super().pop(oldest, None)
            self._timestamps.pop(oldest, None)
        super().__setitem__(key, value)
        self._timestamps[key] = time.time()
from scraper import MemberScraper
from videochat import CloudVoiceChatEngine
from adder import EnterpriseMemberAdder, AdderState, status_updater_loop, generate_status_ui
from dmsender import setup_dmsender_handlers
from starlette.middleware.gzip import GZipMiddleware
from web_console import (
    console_router, init_console_db, setup_console_routes,
    init_console_session_manager, shutdown_background_tasks, verify_api_token,
    SecurityHeadersMiddleware,
)


class SkipSseGZipMiddleware(GZipMiddleware):
    async def __call__(self, scope, receive, send):
        if scope["type"] == "http" and "/events/" in str(scope.get("path") or ""):
            await self.app(scope, receive, send)
            return
        await super().__call__(scope, receive, send)

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s")
logger = logging.getLogger("MasterSuiteBot")
logging.getLogger("telethon").setLevel(logging.WARNING)

# 🔥 FIX: Silence Telethon's repetitive internal network warnings when testing proxies
logging.getLogger("telethon.network.mtprotosender").setLevel(logging.ERROR)
logging.getLogger("telethon.network.connection.connection").setLevel(logging.ERROR)
# Silence urllib3 proxy-test retry spam (each failed proxy test logs 2+ useless
# "Tunnel connection failed" warnings per pass).
logging.getLogger("urllib3").setLevel(logging.ERROR)

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")


def _ensure_web_api_token() -> str:
    """Guarantee a stable WEB_API_TOKEN for this process and the dashboard.

    Env-configured tokens win. Otherwise reuse `.web_api_token` so restarts
    do not 401 in-flight browser tabs. Tests that import web_console without
    this helper still see a fail-closed 503 when CONFIG is empty.
    """
    token = str(CONFIG.get("WEB_API_TOKEN") or "").strip()
    if token:
        return token
    token_path = Path(__file__).resolve().parent / ".web_api_token"
    try:
        if token_path.is_file():
            stored = token_path.read_text(encoding="utf-8").strip()
            if stored:
                CONFIG["WEB_API_TOKEN"] = stored
                return stored
    except OSError:
        pass
    token = secrets.token_urlsafe(32)
    CONFIG["WEB_API_TOKEN"] = token
    try:
        token_path.write_text(token, encoding="utf-8")
    except OSError:
        logger.warning("Could not persist WEB_API_TOKEN to %s", token_path)
    logger.warning(
        "WEB_API_TOKEN was unset; generated a local token (saved to .web_api_token). "
        "Set WEB_API_TOKEN in the environment for production."
    )
    return token

# ──────────────────────────────────────────────
# TYPED CONFIGURATION
# ──────────────────────────────────────────────
# Ensure defaults for forward-compatibility
CONFIG.setdefault("BOT_TOKEN", os.environ.get("BOT_TOKEN", ""))
CONFIG.setdefault("ADMIN_ID", os.environ.get("ADMIN_ID"))
CONFIG.setdefault("WORKER_NODE_ID", os.environ.get("WORKER_NODE_ID", "worker_01"))

# ──────────────────────────────────────────────
# ENUMS & DATACLASSES
# ──────────────────────────────────────────────
class AccountStatus(str, Enum):
    ACTIVE = "active"
    PENDING = "pending"
    TWOFA_REQUIRED = "2fa_required"
    FAILED = "failed"
    BANNED = "banned"
    RESTRICTED = "restricted"
    REVOKED = "revoked"
    AUTH_KEY_DUPLICATED = "auth_key_duplicated"
    PROXY_ERROR = "proxy_error"
    NETWORK_ERROR = "network_error"
    QUARANTINED = "quarantined"


def account_status_key(acc) -> str:
    """Canonical lowercase status from a document or raw enum/str value."""
    raw = acc.get("status") if isinstance(acc, dict) else acc
    if hasattr(raw, "value"):
        raw = raw.value
    return str(raw or "").strip().lower()


def is_recoverable_health_account(acc: dict) -> bool:
    """Failed / restricted / banned — the orange 'Spam Muted' pool."""
    return account_status_key(acc) in RECOVERABLE_HEALTH_STATUSES


def is_auditor_pool_account(acc: dict) -> bool:
    """Accounts the session auditor may reconnect (must have a session)."""
    return account_status_key(acc) in AUDITOR_POOL_STATUSES


def is_permanent_dead_account(acc: dict) -> bool:
    return account_status_key(acc) in PERMANENT_DEAD_STATUSES


SPAM_RECHECK_HOURS = float(CONFIG.get("SPAM_RECHECK_HOURS", 24.0))
_DEAD_AUTH_ERROR_NAMES = frozenset({
    "AuthKeyUnregisteredError", "SessionRevokedError",
    "UserDeactivatedError", "UserDeactivatedBanError",
})


def is_auth_key_collision(exc: BaseException) -> bool:
    """Auth key used on two IPs / duplicated — quarantine, never 'proxy skip'."""
    if type(exc).__name__ in ("AuthKeyDuplicatedError",):
        return True
    msg = str(exc).lower()
    return "authorization key" in msg and (
        "two" in msg or "duplicat" in msg or "different" in msg
    )


def is_invalid_session_string_error(exc: BaseException) -> bool:
    return isinstance(exc, ValueError) and "not a valid string" in str(exc).lower()


INVALID_SESSION_ERROR = "invalid_session_string"


def is_known_invalid_session(acc: dict) -> bool:
    """Already flagged: do not reconnect or wait 3–6 min on this row again."""
    err = str(
        (acc or {}).get("last_error")
        or (acc or {}).get("revocation_reason")
        or ""
    ).lower()
    return (
        INVALID_SESSION_ERROR in err
        or "not a valid string" in err
        or "invalid session" in err
    )


def _health_scan_log(icon: str, phone: str, detail: str) -> None:
    logger.info(f"🏥 [HealthScan] {icon} +{phone} · {detail}")


def snapshot_proxy_pool(
    plm: Any,
    proxy_loaded: int = 0,
    provider: Optional[str] = None,
) -> Dict[str, int]:
    """Live proxy accounting for the console.

    Login reserve is a hold on *free* proxies, not a second lease count.
    20 workers leased + 2 reserved + 78 free = 100.
    """
    leased = 0
    resting = 0
    total = 0
    available = 0
    reserve = 0
    try:
        nodes = getattr(plm, "proxy_nodes", None) or {}
        cooldown = getattr(plm, "proxy_cooldown", None) or set()
        total = sum(
            1 for node in nodes.values()
            if not provider
            or str(getattr(node, "provider", "") or "").lower() == provider
        )
        if nodes:
            for node in nodes.values():
                if provider and str(getattr(node, "provider", "") or "").lower() != provider:
                    continue
                if bool(getattr(node, "is_leased", False)):
                    leased += 1
                    continue
                in_cd = False
                check = getattr(node, "is_in_cooldown", None)
                if callable(check):
                    in_cd = bool(check())
                pid = getattr(node, "proxy_id", None)
                if in_cd or (pid is not None and pid in cooldown):
                    resting += 1
        else:
            resting = len(cooldown)
            stats = getattr(plm, "stats", None) or {}
            leased = int(stats.get("current_active_leases", 0) or 0)
        getter = getattr(plm, "get_available_count", None)
        if callable(getter):
            try:
                available = int(getter(provider) if provider else getter() or 0)
            except TypeError:
                available = int(getter() or 0)
        else:
            available = max(0, total - leased - resting)
        limiter = getattr(plm, "login_reserve_limit", None)
        if callable(limiter):
            reserve = int(limiter(provider) or 0)
    except Exception:
        pass
    if total <= 0:
        total = int(proxy_loaded or 0)
        if available <= 0:
            available = total
    reserve = max(0, min(int(reserve), int(available)))
    return {
        "total": int(total),
        "leased": int(leased),
        "resting": int(resting),
        "reserved": int(reserve),
        "free": max(0, int(available) - reserve),
    }


def format_proxy_pool_line(snap: Dict[str, int], next_free_eta: Optional[float] = None) -> str:
    line = (
        f"🛡️ Proxy Pool: `{snap['free']}` free • `{snap['resting']}` resting • "
        f"`{snap['leased']}` leased • 🔐 `{snap['reserved']}` reserved for login "
        f"(of `{snap['total']}`)"
    )
    if snap["free"] == 0 and snap["resting"] > 0 and next_free_eta is not None:
        line += f" • next free in ~{_fmt_eta(next_free_eta)}"
    return line


def is_dead_auth_error(exc: BaseException) -> bool:
    return type(exc).__name__ in _DEAD_AUTH_ERROR_NAMES


def spam_cooldown_active(acc: dict, now: Optional[datetime] = None) -> bool:
    """TAO spam_until: live but limited — skip campaigns until the recheck time."""
    until = acc.get("spam_until") if isinstance(acc, dict) else None
    if not until:
        return False
    now = now or datetime.now(timezone.utc)
    if isinstance(until, datetime):
        if until.tzinfo is None:
            until = until.replace(tzinfo=timezone.utc)
        if now.tzinfo is None:
            now = now.replace(tzinfo=timezone.utc)
        return until > now
    try:
        return float(until) > time.time()
    except (TypeError, ValueError):
        return False


def needs_spam_recheck(acc: dict, now: Optional[datetime] = None) -> bool:
    """True when a previous SpamBot park has expired (TAO recheck)."""
    if not (acc or {}).get("spam_until"):
        return False
    return not spam_cooldown_active(acc, now)


def is_campaign_healthy(acc: dict, now: Optional[datetime] = None) -> bool:
    """TAO healthy_ids: authorized + status=active + not inside spam_until."""
    if account_status_key(acc) != AccountStatus.ACTIVE:
        return False
    if not safe_session_str(acc if isinstance(acc, dict) else {}):
        return False
    if is_known_invalid_session(acc):
        return False
    if spam_cooldown_active(acc, now):
        return False
    return True


def classify_spambot_reply(reply: str) -> str:
    """Parse @SpamBot text. active | spam_block | spam_block_perm | unknown.

    Unknown must never be stored as healthy (TAO: 宁可不写库，也不能误判为健康).
    """
    text = (reply or "").strip()
    if not text:
        return "unknown"
    low = text.lower()
    if any(s in low for s in ("good news", "no limits", "free as a bird")):
        return "active"
    if re.search(r"until\s+\S", text, re.I) or "limited until" in low:
        return "spam_block"
    if any(s in low for s in ("limited", "restricted", "cannot", "sorry")):
        return "spam_block_perm"
    return "unknown"


class ExplorerFilter(str, Enum):
    ACTIVE = "active"
    SPAM = "spam"
    REVOKED = "revoked"
    PENDING = "pending"
    TODAY = "today"
    ALL = "all"


@dataclass
class AuthState:
    """Thread-safe state container for active login flows."""
    client: TelegramClient
    phone_code_hash: str
    device: dict
    created_at: float = field(default_factory=time.time)

    def is_expired(self, ttl: int = 300) -> bool:
        return (time.time() - self.created_at) > ttl


@dataclass
# ──────────────────────────────────────────────
# MODIFICATION in GlobalState.initialize()
# ──────────────────────────────────────────────
class GlobalState:
    _instance: Optional['GlobalState'] = None

    def __new__(cls) -> 'GlobalState':
        if cls._instance is None:
            cls._instance = super().__new__(cls)
            cls._instance._initialized = False
        return cls._instance

    def initialize(self) -> None:
        if self._initialized:
            return
        self._lock = asyncio.Lock()
        self._auth_lock = asyncio.Lock()
        self._nav_lock = asyncio.Lock()

        # Navigation state
        self.current_page: int = 1
        self.explorer_filter: str = "active"
        self.search_query: Optional[str] = None

        # Auth states (bounded)
        self.auth_states: Dict[str, AuthState] = {}

        # ── 🔥 STATUS BAR CACHE ──
        self._status_bar_cache: str = ""
        self._status_bar_expires: float = 0.0
        self._status_bar_ttl: int = 30

        # Health check flag — follows AUDITOR_ENABLED so startup reporting
        # matches whether the auditor task actually runs (default: off).
        self.health_check_active: bool = bool(CONFIG.get("AUDITOR_ENABLED", False))

        # Live monitor task (/live real-time console)
        self._live_task: Optional[asyncio.Task] = None

        # ── 🔥 BACKGROUND ACTIVITY STATE (auditor / recovery) ──
        # Live status published by the background loops and rendered in the
        # Telegram console status bar.
        self.auditor_state: Dict[str, Any] = {
            "phase": "starting", "pass_no": 0, "pool": 0, "due": 0,
            "batch": 0, "batches": 0, "ok": 0, "dead": 0, "busy": 0,
            "no_proxy": 0, "errors": 0, "skipped": 0,
            "current": {}, "next_batch_at": None, "next_pass_at": None,
            "updated_at": 0.0,
        }
        self.recovery_state: Dict[str, Any] = {
            "phase": "waiting", "next_sweep_in": None,
            "last_recovered": None, "updated_at": 0.0,
        }
        # Rolling feed of recent per-account results, shown live in the console.
        self.live_feed: "OrderedDict[float, str]" = OrderedDict()

        # Background task registry
        self.background_tasks: Set[asyncio.Task] = set()

        self._initialized = True

    # ── 🔥 NEW: Cached status bar ──

    # ── YEH DO METHODS GlobalState class ke ANDAR DAALO ──
    async def get_status_bar(self, all_sessions: list, live: bool = False) -> str:
        """Return cached status bar, recompute only if expired.

        live=True always recomputes fresh (used by the /live real-time monitor).
        """
        now = time.time()
        if (
            not live
            and now < self._status_bar_expires
            and self._status_bar_cache
            and self.auditor_state.get("phase") != "paused"
        ):
            return self._status_bar_cache
        
        # Cache miss — compute fresh
        total = len(all_sessions)
        spam_parked_cnt = sum(
            1 for x in all_sessions
            if account_status_key(x) == AccountStatus.ACTIVE and spam_cooldown_active(x)
        )
        active_cnt = sum(
            1 for x in all_sessions
            if account_status_key(x) == AccountStatus.ACTIVE and not spam_cooldown_active(x)
        )
        pending_cnt = sum(1 for x in all_sessions if account_status_key(x) in (
            AccountStatus.PENDING, AccountStatus.TWOFA_REQUIRED))
        failed_cnt = sum(1 for x in all_sessions if is_recoverable_health_account(x))
        revoked_cnt = sum(
            1 for x in all_sessions
            if account_status_key(x) in PERMANENT_DEAD_STATUSES
            or account_status_key(x) in (
                AccountStatus.REVOKED, AccountStatus.QUARANTINED, "permanently_failed",
            )
        )
        worker_id = CONFIG.get("WORKER_NODE_ID", "worker_01")
        selected_provider = selected_proxy_provider()
        selected_manager = selected_proxy_manager()
        selected_progress = selected_proxy_progress()
        proxy_loaded = int(getattr(selected_manager, "count", 0) or 0)
        if selected_provider == "free":
            proxy_count = len(getattr(selected_manager, "working_proxies", []) or [])
        else:
            proxy_count = int(getattr(selected_manager, "working_count", 0) or 0)
            if proxy_count <= 0:
                proxy_count = proxy_loaded

        # ── 🔥 LIVE SYSTEM ACTIVITY (auditor / proxy pool / recovery) ──
        now_ts = time.time()
        try:
            snap = snapshot_proxy_pool(
                proxy_lease_manager,
                proxy_loaded,
                provider=selected_provider,
            )
            free_proxies = snap["free"]
            total_proxies = snap["total"]
            resting_proxies = snap["resting"]
            leased_proxies = snap["leased"]
            cooling_until = []
            nodes = getattr(proxy_lease_manager, "proxy_nodes", None) or {}
            cooling_until = [
                n.cooldown_until for n in nodes.values()
                if callable(getattr(n, "is_in_cooldown", None)) and n.is_in_cooldown()
            ]
            next_free_eta = (min(cooling_until) - now_ts) if cooling_until else None
        except Exception:
            snap = snapshot_proxy_pool(None, proxy_loaded)
            free_proxies = snap["free"]
            total_proxies = snap["total"]
            resting_proxies = snap["resting"]
            leased_proxies = snap["leased"]
            next_free_eta = None

        a = self.auditor_state
        a_phase = a.get("phase", "starting")
        if a_phase == "scanning":
            auditor_line = (
                f"🔍 Pass #{a.get('pass_no', 0)} • batch {a.get('batch', 0)}/{a.get('batches', 0)} "
                f"({a.get('due', 0)} due) • ✅ {a.get('ok', 0)} 🪦 {a.get('dead', 0)} "
                f"⏭ {a.get('busy', 0) + a.get('skipped', 0) + a.get('no_proxy', 0)} ⚠️ {a.get('errors', 0)}"
            )
        elif a_phase == "resting":
            npa = a.get("next_pass_at")
            auditor_line = (
                f"💤 Resting • next pass in ~{_fmt_eta(npa - now_ts)}"
                if npa else "💤 Resting"
            )
        elif a_phase == "waiting_proxy":
            auditor_line = "⏳ Waiting for free proxy (pool resting after last use)"
        elif a_phase == "paused":
            auditor_line = "⏸ Paused • operation running"
        else:
            auditor_line = "🚀 Starting..."

        activity_lines = [f"🧠 Auditor: {auditor_line}"]
        if a_phase == "scanning":
            current_phones = sorted((a.get("current") or {}).keys())
            if current_phones:
                shown = ", ".join(f"+{p}" for p in current_phones[:3])
                more = len(current_phones) - 3
                activity_lines.append(
                    f"   ↳ Testing now: {shown}" + (f" (+{more} more)" if more > 0 else ""))
            else:
                activity_lines.append("   ↳ Connecting next account...")
            nba = a.get("next_batch_at")
            if nba and nba > now_ts:
                activity_lines.append(f"   ↳ Next batch in ~{_fmt_eta(nba - now_ts)}")

        r = self.recovery_state
        if r.get("phase") == "sweeping":
            recovery_line = "🩹 Sweeping failed accounts (human-paced)..."
        elif r.get("next_sweep_in") is not None:
            recovery_line = f"💤 Idle • next sweep in ~{_fmt_eta(r.get('next_sweep_in'))}"
        else:
            recovery_line = "💤 Idle"
        if r.get("last_recovered") is not None:
            recovery_line += f" • last: 🟢 {r.get('last_recovered')} recovered"

        proxy_line = format_proxy_pool_line(snap, next_free_eta)
        if selected_provider == "free":
            tested = int(selected_progress.get("tested", 0) or 0)
            raw_total = int(selected_progress.get("total", 0) or 0)
            batch = int(selected_progress.get("batch", 0) or 0)
            batches = int(selected_progress.get("batches", 0) or 0)
            progress_status = str(selected_progress.get("status", "idle") or "idle")
            if progress_status == "testing":
                testing_working = int(selected_progress.get("working", 0) or 0)
                free_status = (
                    f"🧪 Free proxy testing: `{tested}/{raw_total}` "
                    f"batch `{batch}/{batches}` • found `{testing_working}` usable "
                    f"(pool `{proxy_count}`)"
                )
            elif raw_total > 0:
                free_status = (
                    f"🧪 Free proxy pool: `{proxy_count}` working / "
                    f"`{raw_total}` tested"
                )
            else:
                free_status = "🧪 Free proxy scraper: waiting for first batch"
        else:
            free_status = f"🧩 Custom proxy pool selected: `{proxy_count}` working"

        feed_lines = []
        for ts, line in list(self.live_feed.items())[-6:]:
            clock = datetime.fromtimestamp(ts).strftime("%H:%M:%S")
            feed_lines.append(f"`{clock}` {line}")

        yellow_line = f"🟡 `{pending_cnt}` Pending / 2FA"
        adder_rest_cnt = sum(
            1 for x in all_sessions
            if account_status_key(x) == AccountStatus.ACTIVE and is_module_rest_active(x, "adder")
        )
        dm_rest_cnt = sum(
            1 for x in all_sessions
            if account_status_key(x) == AccountStatus.ACTIVE and is_module_rest_active(x, "dmsender")
        )
        active_all = sum(
            1 for x in all_sessions if account_status_key(x) == AccountStatus.ACTIVE
        )
        adder_free = sum(
            1 for x in all_sessions
            if account_status_key(x) == AccountStatus.ACTIVE
            and not is_module_rest_active(x, "adder")
            and not spam_cooldown_active(x)
        )
        dm_free = sum(
            1 for x in all_sessions
            if account_status_key(x) == AccountStatus.ACTIVE
            and not is_module_rest_active(x, "dmsender")
            and not spam_cooldown_active(x)
        )
        self._status_bar_cache = (
            "**Workspace Overview**\n"
            f"Total Inventory: `{total}` Accounts\n"
            f"🟢 `{active_all}` Active\n"
            f"**Adder spam**\n"
            f"🟢 `{adder_free}` free · 🟡 `{adder_rest_cnt}` spam\n"
            f"**DM Sender spam**\n"
            f"🟢 `{dm_free}` free · 🟡 `{dm_rest_cnt}` spam\n"
            f"🐦 `{spam_parked_cnt}` SpamBot limited (recheck {int(SPAM_RECHECK_HOURS)}h)\n"
            f"{yellow_line}\n"
            f"🟠 `{failed_cnt}` Failed / Recoverable\n"
            f"🔴 `{revoked_cnt}` Revoked / Dead\n"
            f"Infrastructure: ⚡ Node `{worker_id}` • 🛡️ `{selected_provider}` `{proxy_count}`"
            + (f"/`{proxy_loaded}`" if proxy_loaded > proxy_count else "")
            + " Proxies Healthy\n"
            "\n"
            "**⚙️ System Activity**\n"
            + "\n".join(activity_lines) + "\n"
            + proxy_line + "\n"
            + free_status + "\n"
            + f"🏥 Recovery: {recovery_line}\n"
            + ("\n**📜 Live Feed**\n" + "\n".join(feed_lines) + "\n" if feed_lines else "")
        )
        self._status_bar_expires = now + self._status_bar_ttl
        return self._status_bar_cache

    async def invalidate_status_bar_cache(self) -> None:
        """Force cache refresh on next call."""
        self._status_bar_expires = 0.0

    # ── Navigation ──
    async def get_nav_state(self) -> dict:
        async with self._nav_lock:
            return {
                "current_page": self.current_page,
                "explorer_filter": self.explorer_filter,
                "search_query": self.search_query,
            }

    async def set_nav_state(self, **kwargs) -> None:
        async with self._nav_lock:
            for k, v in kwargs.items():
                if hasattr(self, k):
                    setattr(self, k, v)

    async def set_search_query(self, val: Optional[str]) -> None:
        async with self._nav_lock:
            self.search_query = val

    # ── Auth States ──
    async def _expire_auth_key(self, phone_key: str) -> None:
        try:
            await session_manager.release_login(phone_key, f"login:{phone_key}")
        except Exception:
            pass
        try:
            await db.clear_pending_login_state_async(phone_key)
        except Exception:
            pass

    async def get_auth_state(self, phone_key: str) -> Optional[AuthState]:
        expired_key = None
        async with self._auth_lock:
            state = self.auth_states.get(phone_key)
            if state and state.is_expired():
                # Clean expired. The login reservation must be released too —
                # otherwise the phone stays OTP_WAITING-blocked until the
                # auditor's periodic sweep (or forever if it is disabled).
                del self.auth_states[phone_key]
                state = None
                expired_key = phone_key
        if expired_key:
            await self._expire_auth_key(expired_key)
        return state

    def set_auth_state(self, phone_key: str, state: AuthState) -> None:
        # Refreshing OTP->2FA must reset the TTL window; otherwise a login
        # that entered 2FA near the original deadline expires immediately
        # and leaves the DB row stuck at pending.
        state.created_at = time.time()
        self.auth_states[phone_key] = state

    async def pop_auth_state(self, phone_key: str) -> Optional[AuthState]:
        async with self._auth_lock:
            return self.auth_states.pop(phone_key, None)

    async def cleanup_stale_auth_states(self) -> int:
        async with self._auth_lock:
            stale = [k for k, v in self.auth_states.items() if v.is_expired()]
            for k in stale:
                self.auth_states.pop(k, None)
        for key in stale:
            await self._expire_auth_key(key)
        return len(stale)

    # ── Health Check ──
    async def is_health_check_active(self) -> bool:
        async with self._lock:
            return self.health_check_active

    async def set_health_check(self, active: bool) -> None:
        async with self._lock:
            self.health_check_active = active

    # ── Background Activity ──
    def update_auditor_state(self, **kwargs) -> None:
        """Publish live auditor progress for the Telegram console status bar."""
        self.auditor_state.update(kwargs)
        self.auditor_state["updated_at"] = time.time()

    def mark_audit_account_started(self, phone: str) -> None:
        """Register an account as currently under test (shown live in console)."""
        self.auditor_state.setdefault("current", {})[str(phone)] = time.time()

    def mark_audit_account_finished(self, phone: str) -> None:
        self.auditor_state.get("current", {}).pop(str(phone), None)

    def push_live_event(self, line: str) -> None:
        """Record a per-account result for the console live feed (keep last 6)."""
        self.live_feed[time.time()] = line
        while len(self.live_feed) > 6:
            self.live_feed.popitem(last=False)

    # ── Live Monitor (/live) ──
    def set_live_task(self, task: Optional[asyncio.Task]) -> None:
        self._live_task = task

    def get_live_task(self) -> Optional[asyncio.Task]:
        return self._live_task

    def update_recovery_state(self, **kwargs) -> None:
        """Publish live recovery-loop progress for the Telegram console status bar."""
        self.recovery_state.update(kwargs)
        self.recovery_state["updated_at"] = time.time()

    # ── Background Tasks ──
    def register_task(self, task: asyncio.Task) -> None:
        self.background_tasks.add(task)
        task.add_done_callback(self.background_tasks.discard)


def _fmt_eta(seconds: Any) -> str:
    """Human-friendly countdown: 1h 23m / 4m 30s / 45s."""
    try:
        s = max(0, int(seconds))
    except (TypeError, ValueError):
        return "?"
    if s >= 3600:
        return f"{s // 3600}h {(s % 3600) // 60}m"
    if s >= 60:
        return f"{s // 60}m {s % 60}s"
    return f"{s}s"


# Initialize global state
GLOBAL = GlobalState()
GLOBAL.initialize()


# ──────────────────────────────────────────────
# DATABASE & SERVICE INSTANCES
# ──────────────────────────────────────────────
db = SuiteDatabase()

# Two proxy pools:
#   free    -> public scraper pool (login reserve protected, campaigns bounded)
#   custom  -> dashboard-entered proxies (Monitoring UI, DB-backed, replaces proxies.txt)
proxy_manager_free = ProxyManager(provider_name="free")
proxy_manager_custom = ProxyManager(provider_name="custom", db=db)
proxy_lease_manager = ProxyLeaseManager(
    {
        "free": proxy_manager_free,
        "custom": proxy_manager_custom,
    },
    default_provider=CONFIG.get("DEFAULT_PROXY_PROVIDER", "free"),
    free_modules=CONFIG.get("FREE_PROXY_MODULES", {"login", "auditor", "adder", "dmsender"}),
    db=db,
)

# Backward-compatible alias: code that still references proxy_manager uses free.
proxy_manager = proxy_manager_free

# 🔥 Centralized managers — the SINGLE source of truth for sessions & accounts
session_manager = SessionManager(
    db=db,
    proxy_manager=proxy_manager_free,
    proxy_lease_manager=proxy_lease_manager,
    max_active_clients=CONFIG.get("MAX_POOL_ABSOLUTE", 200),
    session_idle_ttl=float(CONFIG.get("SESSION_IDLE_TTL", 600.0)),
)
account_lease_manager = AccountLeaseManager(db=db)

scraper_engine = MemberScraper(db, proxy_manager, proxy_lease_manager, session_manager, account_lease_manager)
voice_engine = CloudVoiceChatEngine(db, proxy_manager, proxy_lease_manager, session_manager, account_lease_manager)
adder_engine = EnterpriseMemberAdder(db, proxy_manager, proxy_lease_manager, session_manager, account_lease_manager)

# ──────────────────────────────────────────────
# TELETHON BOT PROXY (Solves Event Loop Mismatch in Uvicorn)
# ──────────────────────────────────────────────
class BotProxy:
    def __init__(self):
        self._bot = None
        self._pending_handlers = []

    def on(self, event_builder):
        def decorator(func):
            if self._bot is not None:
                self._bot.add_event_handler(func, event_builder)
            else:
                self._pending_handlers.append((func, event_builder))
            return func
        return decorator

    def add_event_handler(self, callback, event=None):
        if self._bot is not None:
            self._bot.add_event_handler(callback, event)
        else:
            self._pending_handlers.append((callback, event))

    def initialize(self, *args, **kwargs):
        self._bot = TelegramClient(*args, **kwargs)
        for callback, event_builder in self._pending_handlers:
            self._bot.add_event_handler(callback, event_builder)
        self._pending_handlers.clear()
        return self._bot

    def __getattr__(self, name):
        if self._bot is None:
            raise RuntimeError(f"Bot not initialized yet. Cannot access '{name}'. Call initialize() first.")
        return getattr(self._bot, name)

bot = BotProxy()
dm_engine = setup_dmsender_handlers(bot, db, proxy_manager, proxy_lease_manager,
                                    session_manager=session_manager,
                                    account_lease_manager=account_lease_manager)

# ──────────────────────────────────────────────
# HELPER FUNCTIONS
# ──────────────────────────────────────────────

from telethon.errors import QueryIdInvalidError

async def safe_answer(event, text=None, alert=False):
    try:
        await event.answer(text, alert=alert)
    except QueryIdInvalidError:
        pass  # Query already expired, ignore silently
    except Exception:
        pass

async def evaluate_spambot(client) -> str:
    """Read @SpamBot reply. TAO: free bird / temp block / perm block / unknown."""
    await client.send_message("SpamBot", "/start")
    await asyncio.sleep(4)
    reply = ""
    try:
        async for m in client.iter_messages("SpamBot", limit=5):
            if getattr(m, "out", False):
                continue
            reply = (getattr(m, "message", None) or "").strip()
            if reply:
                break
    except Exception:
        return "unknown"
    return classify_spambot_reply(reply)


def selected_proxy_provider() -> str:
    """Return the provider selected by the global /use_proxy setting."""
    provider = str(getattr(proxy_lease_manager, "default_provider", "free") or "free").lower()
    return provider if provider in {"free", "custom"} else "free"


def selected_proxy_manager() -> Any:
    provider = selected_proxy_provider()
    managers = getattr(proxy_lease_manager, "proxy_managers", {}) or {}
    return managers.get(provider) or proxy_manager


def selected_proxy_progress() -> Dict[str, Any]:
    manager = selected_proxy_manager()
    getter = getattr(manager, "get_testing_progress", None)
    if callable(getter):
        try:
            return getter() or {}
        except Exception:
            pass
    return {}


def get_proxy_count() -> int:
    try:
        manager = selected_proxy_manager()
        provider_name = str(getattr(getattr(manager, "provider", None), "name", "") or "")
        live = getattr(manager, "working_proxies", None)
        if provider_name == "free" and isinstance(live, list):
            return len(live)
        working = int(getattr(manager, "working_count", 0) or 0)
        if working > 0:
            return working
        loaded = int(getattr(manager, "count", 0) or 0)
        if loaded > 0:
            return loaded
        return len(live or [])
    except Exception:
        return 0

def clean_phone_input(phone_str: str) -> str:
    if not phone_str:
        return ""
    digits_only = "".join(c for c in str(phone_str) if c.isdigit())
    if not digits_only:
        return ""
    # Indian fallback: if 10 digits and doesn't start with 91
    if not digits_only.startswith("91") and len(digits_only) == 10:
        digits_only = "91" + digits_only
    return f"+{digits_only}"


def normalize_phone(phone: str) -> str:
    """Strip everything non-digit (strip +)."""
    return "".join(c for c in phone if c.isdigit())


def is_admin(sender_id) -> bool:
    admin_id = CONFIG.get("ADMIN_ID")
    if not admin_id:
        logger.error("🚨 ADMIN_ID is not set! Rejecting all commands for security.")
        return False
    return str(sender_id) == str(admin_id).strip()


def safe_session_str(record: dict) -> Optional[str]:
    """Normalize session key: try session_string, then session.

    Reason/error prose (e.g. 'Account terminated: you're banned...') is not
    a Telethon key and must not be handed to StringSession().
    """
    for key in ("session_string", "session"):
        value = (record or {}).get(key)
        if is_usable_session_key(value):
            return str(value).strip()
    return None


def until_eta(until: Any, now: Optional[datetime] = None) -> str:
    """Remaining park time for console labels (`18h`, `40m`, `due`)."""
    if not until:
        return ""
    now = now or datetime.now(timezone.utc)
    if isinstance(until, datetime):
        if until.tzinfo is None:
            until = until.replace(tzinfo=timezone.utc)
        if now.tzinfo is None:
            now = now.replace(tzinfo=timezone.utc)
        secs = (until - now).total_seconds()
        if secs <= 0:
            return "due"
        if secs >= 3600:
            return f"{int(secs // 3600)}h"
        return f"{max(1, int(secs // 60))}m"
    return ""


def spam_park_eta(acc: dict, now: Optional[datetime] = None) -> str:
    """Remaining SpamBot park time for console labels (`18h`, `40m`, `due`)."""
    return until_eta((acc or {}).get("spam_until"), now)


def module_park_eta(acc: dict, module: str, now: Optional[datetime] = None) -> str:
    """Remaining adder/DM module spam rest for console labels."""
    field = MODULE_REST_FIELDS.get(str(module or "").strip().lower())
    if not field:
        return ""
    return until_eta((acc or {}).get(field), now)


def format_account_spam_block(record: dict) -> str:
    """Profile lines: adder spam, DM spam, and SpamBot stay independent."""
    lines: List[str] = []
    if is_module_rest_active(record, "adder"):
        eta = module_park_eta(record, "adder") or "24h"
        note = str(record.get("adder_rest_note") or "").strip()
        extra = f" — `{note[:80]}`" if note else ""
        lines.append(f"🟡 **Adder spam** `{eta}`{extra}")
    else:
        lines.append("🟢 **Adder:** free")
    if is_module_rest_active(record, "dmsender"):
        eta = module_park_eta(record, "dmsender") or "24h"
        note = str(record.get("dmsender_rest_note") or "").strip()
        extra = f" — `{note[:80]}`" if note else ""
        lines.append(f"🟡 **DM Sender spam** `{eta}`{extra}")
    else:
        lines.append("🟢 **DM Sender:** free")
    if spam_cooldown_active(record):
        eta = spam_park_eta(record) or "soon"
        lines.append(f"🐦 **SpamBot:** limited `{eta}`")
        note = str(record.get("last_error") or "").strip()
        if note:
            lines.append(f"SpamBot: `{note[:80]}`")
    elif account_status_key(record) == AccountStatus.ACTIVE:
        lines.append("🐦 **SpamBot:** Free as a bird (campaign-ready)")
    return "\n".join(lines) + "\n"


def get_account_label(acc: dict) -> str:
    """Build button label for account explorer."""
    phone_num = str(acc.get("phone", ""))
    status_val = acc.get("status", AccountStatus.PENDING)
    if spam_cooldown_active(acc):
        eta = spam_park_eta(acc) or f"{int(SPAM_RECHECK_HOURS)}h"
        return f"🟡 +{phone_num} • 🚫 spam {eta}"

    status_icon = {
        AccountStatus.ACTIVE: "🟢",
        AccountStatus.REVOKED: "🔴",
        AccountStatus.PENDING: "🟡",
        AccountStatus.TWOFA_REQUIRED: "🟡",
        AccountStatus.FAILED: "🟠",
        AccountStatus.BANNED: "🔴",
        AccountStatus.RESTRICTED: "🟠",
    }.get(status_val, "⚪")

    rest_tags = []
    if is_module_rest_active(acc, "adder"):
        eta = module_park_eta(acc, "adder") or "24h"
        rest_tags.append(f"adder spam {eta}")
    if is_module_rest_active(acc, "dmsender"):
        eta = module_park_eta(acc, "dmsender") or "24h"
        rest_tags.append(f"DM spam {eta}")
    if rest_tags:
        return f"{status_icon} +{phone_num} • {' · '.join(rest_tags)}"

    first_name = str(acc.get("first_name") or "").strip()
    name_lbl = f"👤 {first_name} | " if first_name and first_name != "None" else ""

    login_time_raw = acc.get("authenticated_at") or acc.get("timestamp") or acc.get("last_updated")
    if isinstance(login_time_raw, (int, float)):
        login_time_raw = datetime.utcfromtimestamp(login_time_raw)
    
    # 🔥 FIX: Convert DB UTC time to IST for Explorer display UI
    if isinstance(login_time_raw, datetime):
        ist_time = login_time_raw + timedelta(hours=5, minutes=30)
        date_str = ist_time.strftime("%d-%m-%Y | %H:%M")
    else:
        date_str = "N/A Date"

    return f"{status_icon} {name_lbl}+{phone_num} • 🗓️ {date_str}"



async def build_premium_status_bar(all_sessions: list, live: bool = False) -> str:
    """Cache-enabled SaaS-style operational summary. Async wrapper for GLOBAL cache."""
    return await GLOBAL.get_status_bar(all_sessions, live=live)


# ──────────────────────────────────────────────
# 1b. LIVE MONITOR (real-time console, /live)
# ──────────────────────────────────────────────

LIVE_REFRESH_SECONDS = 5.0


async def _live_monitor_loop(message) -> None:
    """Continuously re-edit the monitor message with fresh state."""
    try:
        while True:
            try:
                all_sessions = await db.get_all_suite_sessions()
                bar = await build_premium_status_bar(all_sessions, live=True)
                now_str = datetime.now().strftime("%H:%M:%S")
                text = (
                    "🔴 **LIVE MONITOR** — auto-refresh every 5s\n\n"
                    f"{bar}"
                    f"\n_Updated: {now_str}_"
                )
                await message.edit(
                    text,
                    buttons=[[Button.inline("⏹ Stop Live", data="live_stop")]],
                    parse_mode="md",
                )
            except FloodWaitError as e:
                await asyncio.sleep(min(float(e.seconds) + 1.0, 60.0))
                continue
            except Exception as e:
                logger.error(f"Live monitor refresh failed: {e}")
            await asyncio.sleep(LIVE_REFRESH_SECONDS)
    except asyncio.CancelledError:
        try:
            await message.edit("🔴 **LIVE MONITOR** stopped.", buttons=None)
        except Exception:
            pass
        raise


@bot.on(events.NewMessage(pattern='/live$'))
async def live_monitor_start(event) -> None:
    if not is_admin(event.sender_id):
        return
    old = GLOBAL.get_live_task()
    if old and not old.done():
        old.cancel()
    msg = await event.reply("🔴 **LIVE MONITOR** starting...")
    task = asyncio.create_task(_live_monitor_loop(msg))
    GLOBAL.register_task(task)
    GLOBAL.set_live_task(task)


@bot.on(events.NewMessage(pattern='/liveoff$'))
async def live_monitor_stop_cmd(event) -> None:
    if not is_admin(event.sender_id):
        return
    task = GLOBAL.get_live_task()
    if task and not task.done():
        task.cancel()
        await event.reply("⏹ Live monitor stopped.")
    else:
        await event.reply("No live monitor is running.")


@bot.on(events.CallbackQuery(data="live_stop"))
async def live_monitor_stop_button(event) -> None:
    if not is_admin(event.sender_id):
        return
    task = GLOBAL.get_live_task()
    if task and not task.done():
        task.cancel()
    await safe_answer(event, "Live monitor stopped.")


@asynccontextmanager
async def managed_client(record: dict, *, module: str = "managed_client",
                         skip_idle_cleanup: bool = False):
    phone = normalize_phone(str(record.get("phone", "")))

    async with session_manager.acquire(
        phone,
        module=module,
        worker_id=module,
        auto_release=True,
        skip_idle_cleanup=skip_idle_cleanup,
    ) as lease:
        if not lease:
            raise ConnectionError(f"No eligible session for {phone}")
        yield lease.client


async def _human_jit_pause(bounds, default=(2.0, 8.0)) -> None:
    """Short human-like dwell. Zero/negative bounds are a no-op (tests)."""
    try:
        lo, hi = tuple(bounds if bounds is not None else default)
    except (TypeError, ValueError):
        lo, hi = default
    delay = random.uniform(float(lo), float(hi))
    if delay > 0:
        await asyncio.sleep(delay)


_health_scan_lock = asyncio.Lock()


async def apply_tao_health_and_spam(client, phone: str) -> str:
    """TAO split: get_me is session health; SpamBot is free-bird vs limited.

    Returns: active | muted | unknown | dead | empty
    Live profile always promotes to active. Spam never revokes.
    Unknown SpamBot reply does not guess healthy and does not park.
    """
    try:
        me = await asyncio.wait_for(client.get_me(), timeout=10.0)
    except (UserDeactivatedError, UserDeactivatedBanError,
            SessionRevokedError, AuthKeyUnregisteredError):
        return "dead"
    if not me:
        return "empty"

    session_str = None
    try:
        session_str = client.session.save()
    except Exception:
        session_str = None
    await db.promote_authorized_account_async(phone, session_str)

    try:
        verdict = await evaluate_spambot(client)
    except Exception:
        return "unknown"
    if verdict == "active":
        await db.clear_spam_until_async(phone)
        return "active"
    if verdict == "unknown":
        return "unknown"
    await db.park_spam_limited_async(
        phone, f"SpamBot:{verdict}", SPAM_RECHECK_HOURS)
    return "muted"


async def execute_health_scan(*, limit: Optional[int] = None) -> dict:
    """TAO health + spam: get_me then SpamBot. Auditor paused for the pass.

    Shared by the Telegram button, `/health_scan`, and POST /api/health-scan.
    """
    if _health_scan_lock.locked():
        logger.warning("🏥 [HealthScan] ⏳ already running · skipped")
        return {"already_running": True, "scanned": 0, "restored": 0}

    async with _health_scan_lock:
        stop_auditor()
        try:
            restore_stats = await db.unquarantine_recoverable_sessions_async()
            all_accounts = await db.get_all_accounts_raw()
            recoverable = [acc for acc in all_accounts if is_recoverable_health_account(acc)]
            spam_due = [
                acc for acc in all_accounts
                if account_status_key(acc) == AccountStatus.ACTIVE
                and needs_spam_recheck(acc)
            ]
            seen_phones = set()
            queued = []
            for acc in recoverable + spam_due:
                phone_key = normalize_phone(str(acc.get("phone", "")))
                if not phone_key or phone_key in seen_phones:
                    continue
                seen_phones.add(phone_key)
                queued.append(acc)
            skipped_invalid = [
                acc for acc in queued
                if is_known_invalid_session(acc) or not safe_session_str(acc)
            ]
            targets = [
                acc for acc in queued
                if not is_known_invalid_session(acc) and safe_session_str(acc)
            ]
            if limit and limit > 0:
                targets = targets[: int(limit)]

            recovered = 0
            still_restricted = 0
            no_proxy = 0
            busy = 0
            dead = 0
            invalid_new = 0
            scan_sem = asyncio.Semaphore(max(1, int(CONFIG.get("HEALTH_SCAN_CONCURRENCY", 10))))
            scan_delay = CONFIG.get("RECOVERY_ACCOUNT_DELAY", (180, 360))

            logger.info(
                f"🏥 [HealthScan] 🚀 start · restored {restore_stats.get('restored', 0)} · "
                f"queue {len(targets)} · skip-invalid {len(skipped_invalid)} · "
                f"workers {scan_sem._value} · wait {scan_delay[0]}-{scan_delay[1]}s"
            )

            async def _scan_one(acc):
                nonlocal recovered, still_restricted, no_proxy, busy, dead, invalid_new
                phone = normalize_phone(str(acc.get("phone", "")))
                if is_known_invalid_session(acc) or not safe_session_str(acc):
                    still_restricted += 1
                    _health_scan_log("🧩", phone, "bad/missing session · skipped")
                    return
                if await account_lease_manager.is_busy(phone) or await session_manager.is_owned(phone):
                    busy += 1
                    _health_scan_log("🔒", phone, "busy · skipped")
                    return
                async with scan_sem:
                    await asyncio.sleep(random.uniform(float(scan_delay[0]), float(scan_delay[1])))
                    try:
                        async with managed_client(
                            acc, module="health_scan", skip_idle_cleanup=True,
                        ) as client:
                            if not client.is_connected():
                                try:
                                    await asyncio.wait_for(client.connect(), timeout=15.0)
                                except Exception as conn_err:
                                    if is_auth_key_collision(conn_err):
                                        dead += 1
                                        await db.mark_account_revoked_async(
                                            phone, "AuthKeyDuplicatedError")
                                        _health_scan_log("⚠️", phone, "auth-key collision → quarantined")
                                        return
                                    if is_invalid_session_string_error(conn_err):
                                        invalid_new += 1
                                        await db.mark_account_failed_async(
                                            phone, INVALID_SESSION_ERROR)
                                        _health_scan_log("🧩", phone, "Not a valid string → skip forever")
                                        return
                                    no_proxy += 1
                                    _health_scan_log("🛡️", phone, f"no proxy · skipped ({conn_err})")
                                    return
                            outcome = await apply_tao_health_and_spam(client, phone)
                            if outcome == "dead":
                                dead += 1
                                await db.mark_account_revoked_async(
                                    phone, "Permanently Banned / Revoked by Telegram.")
                                _health_scan_log("🪦", phone, "unauthorized / no profile → REVOKED")
                                return
                            if outcome == "empty":
                                still_restricted += 1
                                _health_scan_log("🟠", phone, "get_me empty · left FAILED")
                                return
                            if outcome == "active":
                                recovered += 1
                                _health_scan_log("✅", phone, "get_me + SpamBot free as a bird → ACTIVE")
                                return
                            if outcome == "muted":
                                still_restricted += 1
                                _health_scan_log(
                                    "🟡", phone,
                                    f"live session · SpamBot limited · parked "
                                    f"{int(SPAM_RECHECK_HOURS)}h (not dead)"
                                )
                                return
                            recovered += 1
                            _health_scan_log(
                                "⏭️", phone,
                                "get_me ok → ACTIVE · SpamBot unknown (not guessed)"
                            )
                    except SessionAlreadyOwnedError:
                        busy += 1
                        _health_scan_log("🔒", phone, "owned at acquire · skipped")
                    except (UserDeactivatedError, UserDeactivatedBanError,
                            SessionRevokedError, AuthKeyUnregisteredError) as e:
                        dead += 1
                        await db.mark_account_revoked_async(
                            phone, "Permanently Banned / Revoked by Telegram.")
                        _health_scan_log("🪦", phone, f"{type(e).__name__} → REVOKED")
                    except ValueError as e:
                        invalid_new += 1
                        await db.mark_account_failed_async(phone, INVALID_SESSION_ERROR)
                        _health_scan_log("🧩", phone, "Not a valid string → skip forever")
                    except ConnectionError as e:
                        no_proxy += 1
                        _health_scan_log("🛡️", phone, f"no proxy · skipped ({e})")
                    except Exception as e:
                        if is_auth_key_collision(e):
                            dead += 1
                            _health_scan_log("⚠️", phone, "auth-key collision → quarantined")
                            return
                        still_restricted += 1
                        await db.mark_account_failed_async(phone, "Unstable connectivity")
                        _health_scan_log("🟠", phone, f"{type(e).__name__} · left FAILED")

            if targets:
                await asyncio.gather(*[asyncio.create_task(_scan_one(a)) for a in targets])

            updated_all = await db.get_all_accounts_raw()
            total_active = sum(
                1 for x in updated_all if account_status_key(x) == AccountStatus.ACTIVE
            )
            stats = {
                "already_running": False,
                "restored": restore_stats.get("restored", 0),
                "skipped_permanent": restore_stats.get("skipped_permanent", 0),
                "no_session": restore_stats.get("no_session", 0),
                "skipped_invalid": len(skipped_invalid) + invalid_new,
                "scanned": len(targets),
                "recovered": recovered,
                "still_restricted": still_restricted,
                "dead": dead,
                "no_proxy": no_proxy,
                "busy": busy,
                "active_pool": total_active,
            }
            logger.info(
                f"🏥 [HealthScan] 🏁 done · ✅ {recovered} free-bird · 🟡 {still_restricted} spam-parked · "
                f"🪦 {dead} dead · 🧩 {stats['skipped_invalid']} bad-session · "
                f"🛡️ {no_proxy} no-proxy · 🔒 {busy} busy · 🟢 pool {total_active}"
            )
            return stats
        finally:
            start_auditor()


def format_health_scan_report(stats: dict) -> str:
    if stats.get("already_running"):
        return "⏳ **Health scan already running.** Try again when the current pass finishes."
    if not stats.get("scanned"):
        restored_n = stats.get("restored", 0)
        if restored_n:
            return (
                f"♻️ `{restored_n}` wrongly-killed accounts restored to `failed`, "
                "but none currently have a usable session for SpamBot recovery."
            )
        return "✅ **System Health Excellent:** Koi bhi account 'failed' ya 'muted' state mein nahi hai."
    return (
        "🏥 **Health Scan & Recovery Complete!**\n"
        "━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"♻️ **Restored wrongly-killed:** `{stats.get('restored', 0)}`\n"
        f"🔍 **Scanned:** `{stats.get('scanned', 0)}` accounts\n"
        f"🧩 **Bad session (won't retry):** `{stats.get('skipped_invalid', 0)}`\n"
        f"🟢 **Free as a bird:** `{stats.get('recovered', 0)}`\n"
        f"🟡 **Live but SpamBot-limited:** `{stats.get('still_restricted', 0)}` "
        f"(recheck in {int(SPAM_RECHECK_HOURS)}h)\n"
        f"🔴 **Unauthorized / Dead:** `{stats.get('dead', 0)}`\n"
        f"🛡️ **Skipped (No Proxy Available):** `{stats.get('no_proxy', 0)}`\n"
        f"🔒 **Skipped (Busy on Another Task):** `{stats.get('busy', 0)}`\n"
        "━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"📊 **New Active Pool Size:** `{stats.get('active_pool', 0)}` Accounts ready for use."
    )


# ──────────────────────────────────────────────
# OTP HANDLER REGISTRY (avoid duplicate listeners)
# ──────────────────────────────────────────────


def ensure_otp_listener(client: TelegramClient, phone_key: str) -> None:
    """Register OTP listener only once per phone key."""
    if getattr(client, "_otp_registered", False):
        return
    client._otp_registered = True

    @client.on(events.NewMessage(from_users=777000))
    async def telegram_service_handler(event) -> None:
        if event.message and event.message.message:
            try:
                db.log_received_otp(phone_key, "777000", event.message.message)
                logger.debug(f"OTP captured for {phone_key}")
            except Exception as e:
                logger.error(f"Failed to log OTP for {phone_key}: {e}")


async def fetch_past_otps(client: TelegramClient, phone_key: str) -> None:
    """Fetch recent OTP messages from Telegram service.

    Kept for explicit callers that need historical OTPs. Normal post-login
    completion no longer calls this: every successful login was making an
    extra ``get_messages(777000)`` round-trip even though the live OTP
    listener already handles newly arriving service messages.
    """
    try:
        past_messages = await client.get_messages(777000, limit=3)
        for msg in past_messages:
            if msg and msg.message:
                db.log_received_otp(phone_key, "777000", msg.message)
    except Exception as e:
        logger.debug(f"Past OTP fetch failed for {phone_key}: {e}")


# ──────────────────────────────────────────────
# SHARED LOGIN PROCESS (LEASE-OWNED PROXY ROTATION)
# ──────────────────────────────────────────────

def _login_proxy_label(client: TelegramClient) -> str:
    """Human label for the proxy lease currently used by a login client."""
    try:
        conn = getattr(client, "_connection", None)
        proxy = getattr(conn, "_proxy", None)
        if not proxy:
            return "Lease-managed (resolved)"
        host = proxy.get("addr") or proxy.get("host") or getattr(proxy, "addr", None)
        port = proxy.get("port") or getattr(proxy, "port", None)
        return f"{host}:{port}" if host else "Lease-managed (resolved)"
    except Exception:
        return "Lease-managed (resolved)"


async def shared_login_process(phone: str, login_owner: str) -> dict:
    """Request a login code for `phone`.

    NEW accounts: allocate an official API pair, build the deterministic profile
    and PERSIST it (cohort="official") before SendCodeRequest. No fallback to
    CONFIG API_ID is allowed — if no pair is available the signup fails and is
    re-queued by the caller.

    LEGACY accounts: read the pinned fields verbatim; never re-roll, never send
    lang_pack with the custom pair.
    """
    clean_phone = normalize_phone(phone)
    existing = db.get_session_by_phone(clean_phone)
    is_new_signup = not existing or str(existing.get("cohort") or "") != "official"

    pair = None
    account_id = existing.get("_id") if existing else None

    if is_new_signup:
        from bson import ObjectId
        account_id = account_id or ObjectId()
        account = {
            "_id": account_id,
            "phone": clean_phone,
            "fp_seed": f"{FARM_SALT}:{account_id}",
        }
        # Allocate -> profile -> PERSIST, in that order, before any code request.
        for _attempt in range(8):
            pair = db.allocate_api_pair()
            if not pair:
                raise Exception("No official API pair available — signup re-queued")
            profile = profile_for(account, pair)
            if db.pin_account_profile(
                clean_phone, profile,
                pair_id=pair.get("_id"), cohort="official", account_id=account_id,
            ):
                break
            db.release_api_pair_slot(pair.get("_id"))
            pair = None
        else:
            raise Exception("Could not pin account profile — signup re-queued")
    else:
        profile = resolve_account_device(existing)
        pair = {
            "_id": existing.get("api_pair_id"),
            "api_id": existing.get("api_id"),
            "api_hash": existing.get("api_hash"),
            "platform": existing.get("platform"),
        }

    # Resolve the rotating seed pair for build_login_client. Env API_ID/API_HASH
    # no longer exist. New signups already allocated+pinned above; legacy
    # accounts keep their pinned pair unless it is missing or cooled down.
    _need_pair = not (pair and pair.get("api_id") and pair.get("api_hash")) or (
        pair is not None and pair.get("api_id") in BAD_SEED_API_IDS
    )
    if not _need_pair and not is_new_signup and pair.get("_id") is not None:
        _need_pair = await asyncio.to_thread(db.is_api_pair_cooled, pair.get("_id"))
    if _need_pair:
        if is_new_signup:
            raise Exception("No official API pair available — login re-queued")
        _fresh_pair = await asyncio.to_thread(db.allocate_api_pair)
        if not _fresh_pair:
            raise Exception("No official API pair available — login re-queued")
        pair = _fresh_pair
        profile = profile_for(
            {"_id": account_id, "phone": clean_phone,
             "fp_seed": f"{FARM_SALT}:{account_id}"},
            pair,
        )
        await asyncio.to_thread(
            db.pin_account_profile, clean_phone, profile,
            pair_id=pair.get("_id"), cohort="official", account_id=account_id,
        )

    # Two proxy rotations are enough to distinguish a bad lease from a
    # Telegram/phone-side failure. Four attempts multiplied connect and
    # SendCode traffic without materially improving success.
    max_attempts = 2
    last_error = None

    for attempt in range(1, max_attempts + 1):
        # Every failed attempt rotates the proxy lease (see the generic
        # except below): retrying the same dead/slow proxy three times
        # burned the whole login while healthy proxies sat idle.

        client = await session_manager.build_login_client(
            clean_phone,
            login_owner,
            session_str=StringSession().save(),
            api_id=int(pair["api_id"]),
            api_hash=str(pair["api_hash"]),
            device=profile,
            proxy=None,
        )

        if client is None:
            last_error = RuntimeError("No proxy lease available / login client build failed")
            await session_manager.release_login(clean_phone, login_owner)
            if not await session_manager.reserve_login(clean_phone, login_owner):
                raise Exception("Login reservation lost — phone is owned by another module. Try again later.")
            continue

        try:
            async def _proxy_req():
                if not client.is_connected():
                    await asyncio.wait_for(client.connect(), timeout=12.0)
                return await asyncio.wait_for(
                    client.send_code_request(phone),
                    timeout=12.0,
                )

            send_code_result = await _proxy_req()
            code_hash = send_code_result.phone_code_hash

            db.save_pending_session(
                clean_phone,
                client.session.save(),
                AccountStatus.PENDING,
                code_hash,
                profile,
            )

            return {
                "status": "code_sent",
                "phone": phone,
                "db_clean_phone": clean_phone,
                "code_hash": code_hash,
                "device": profile,
                "client": client,
                "proxy_used": _login_proxy_label(client),
            }
        except ApiIdPublishedFloodError as e:
            last_error = e
            # Pair is flooded: retire it for 24h, undo this slot, take the next
            # pair and re-pin a fresh profile. Same proxy lease is retained.
            if pair and pair.get("_id") is not None:
                db.mark_api_pair_flood(pair["_id"])
                db.release_api_pair_slot(pair["_id"])
            if not is_new_signup:
                raise
            next_pair = db.allocate_api_pair()
            if not next_pair:
                raise Exception("All official API pairs are in cooldown — signup re-queued")
            account = {
                "_id": account_id, "phone": clean_phone,
                "fp_seed": f"{FARM_SALT}:{account_id}",
            }
            profile = profile_for(account, next_pair)
            if not db.pin_account_profile(
                clean_phone, profile,
                pair_id=next_pair.get("_id"), cohort="official", account_id=account_id,
            ):
                db.release_api_pair_slot(next_pair.get("_id"))
                raise Exception("Could not pin replacement profile — signup re-queued")
            pair = next_pair
            await session_manager.release_login(clean_phone, login_owner)
            if not await session_manager.reserve_login(clean_phone, login_owner):
                raise Exception("Login reservation lost during API pair rotation")
            logger.warning(f"ApiIdPublishedFloodError on +{clean_phone}; rotated to next official pair")
            continue
        except Exception as e:
            last_error = e
            # Rotate on EVERY failure: release the current lease/client and
            # re-reserve so the next attempt builds on a different proxy.
            await session_manager.release_login(clean_phone, login_owner)
            if attempt < max_attempts:
                if not await session_manager.reserve_login(clean_phone, login_owner):
                    raise Exception("Login reservation lost during proxy rotation — phone is owned by another module. Try again later.")
            logger.warning(f"Login proxy attempt {attempt}/{max_attempts} failed ({type(e).__name__}: {e}). Rotating proxy lease...")
            continue

    logger.error(f"Strict Proxy Policy: Exhausted all {max_attempts} attempts. Last error: {type(last_error).__name__}: {last_error}")
    _stats = await proxy_lease_manager.get_stats()
    raise Exception(
        f"Proxy Connection Failed! 🛑 {max_attempts} proxies try ki, sab drop. "
        f"free available={_stats.get('available_proxies')} "
        f"nodes={_stats.get('total_proxy_nodes')} — /proxy_refresh chalao."
    )

# ──────────────────────────────────────────────
# 1. HELP PANEL
# ──────────────────────────────────────────────

@bot.on(events.NewMessage(pattern='/help'))
async def master_help_panel(event) -> None:
    if not is_admin(event.sender_id):
        return
    all_sessions = await db.get_all_suite_sessions()
    status_bar = await build_premium_status_bar(all_sessions)

    text = (
        "🏢 **Telegram Console**\n\n"
        f"{status_bar}\n"
        "**Workspaces**"
    )
    buttons = [
        [Button.inline("Accounts", data="nav_lvl1_accounts"),
         Button.inline("Monitoring", data="nav_lvl1_diag")],
        [Button.inline("Extraction", data="nav_lvl1_data"),
         Button.inline("Campaigns", data="nav_lvl1_campaigns")],
        [Button.inline("Search", data="nav_lvl1_search"),
         Button.inline("Analytics", data="nav_lvl1_stats")],
    ]
    await event.reply(text, buttons=buttons)


# ──────────────────────────────────────────────
# 2. START PANEL (same layout as help)
# ──────────────────────────────────────────────

@bot.on(events.NewMessage(pattern='/start'))
async def master_start_panel(event) -> None:
    if not is_admin(event.sender_id):
        return
    all_sessions = await db.get_all_suite_sessions()
    status_bar = await build_premium_status_bar(all_sessions)

    text = (
        "🏢 **Telegram Console**\n\n"
        f"{status_bar}\n"
        "Welcome to the administration workspace. Select a core engine module below to begin operations."
    )
    buttons = [
        [Button.inline("Accounts", data="nav_lvl1_accounts"),
         Button.inline("Monitoring", data="nav_lvl1_diag")],
        [Button.inline("Extraction", data="nav_lvl1_data"),
         Button.inline("Campaigns", data="nav_lvl1_campaigns")],
        [Button.inline("Search", data="nav_lvl1_search"),
         Button.inline("Analytics", data="nav_lvl1_stats")],
    ]
    await event.reply(text, buttons=buttons)


# ──────────────────────────────────────────────
# 3. CENTRALIZED UI ROUTER
# ──────────────────────────────────────────────

async def _centralized_ui_router_inner(event) -> None:
    if not is_admin(event.sender_id):
        await event.answer("Access Denied.", alert=True)
        return

    route = event.data.decode('utf-8')
    all_sessions = await db.get_all_suite_sessions()
    status_bar = await build_premium_status_bar(all_sessions)
    back_to_lvl1 = [[Button.inline("Back", data="nav_lvl1_main")]]

    # ── LEVEL 1: MAIN ──
    if route == "nav_lvl1_main":
        text = (
            "🏢 **Telegram Console**\n\n"
            f"{status_bar}\n"
            "**Workspaces**"
        )
        buttons = [
            [Button.inline("Accounts", data="nav_lvl1_accounts"),
             Button.inline("Monitoring", data="nav_lvl1_diag")],
            [Button.inline("Extraction", data="nav_lvl1_data"),
             Button.inline("Campaigns", data="nav_lvl1_campaigns")],
            [Button.inline("Search", data="nav_lvl1_search"),
             Button.inline("Analytics", data="nav_lvl1_stats")],
        ]
        await safe_edit(event, text, buttons)

    # ── LEVEL 1: ACCOUNTS ──
    elif route == "nav_lvl1_accounts":
        text = (
            "**Accounts Administration**\n\n"
            f"{status_bar}\n"
            "Manage your unified account pool and synchronization tasks.\n\n"
            "🌐 **Global proxy provider:** "
            f"`{selected_proxy_provider()}`\n"
            "Change provider with:\n"
            "• `/use_proxy free`\n"
            "• `/use_proxy custom`\n\n"
            "📱 **Device Profiles:**\n"
            "• `/shuffle_device_profiles` — MongoDB me sabhi accounts ke device profiles shuffle kare"
        )
        buttons = [
            [Button.inline("Login New Account", data="action_init_login"),
             Button.inline("Account Explorer", data="nav_lvl2_explorer")],
            [Button.inline("🟢 Active", data="set_exp_active"),
             Button.inline("🐦 SpamBot", data="set_exp_spam")],
            [Button.inline("🟡 Adder spam", data="set_exp_adder_spam"),
             Button.inline("🟡 DM spam", data="set_exp_dm_spam")],
            [Button.inline("Reload Sessions", data="action_trigger_reload"),
             Button.inline("Clean Revoked", data="action_trigger_clean")],
            [Button.inline("🏥 Health Scan & Recover Muted", data="action_health_scan")],
            [Button.inline("⬅️ Back to Main Console", data="nav_lvl1_main")],
        ]
        await event.edit(text, buttons=buttons)

    # ── ACTION: INIT LOGIN ──
    elif route == "action_init_login":
        await GLOBAL.set_search_query("AWAITING_LOGIN_INPUT")
        await event.edit(
            "📱 **Manual Account Authentication Wizard**\n\n"
            "Kripya niche chat box mein apna full target phone number send karein.\n"
            "👉 **Format Example:** `+919430163152` ya `919430163152`",
            buttons=[[Button.inline("❌ Cancel Operations", data="nav_lvl1_accounts")]],
        )
        await event.answer()

    # ── LEVEL 1: DATA EXTRACTION ──
    elif route == "nav_lvl1_data":
        scraped_rows = await db.count_scraped_data()
        text = (
            "🛰️ **CORE DATA EXTRACTION CONTROL ROOM**\n"
            "━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"{status_bar}\n"
            "📦 **DATA STORAGE REPOSITORY SNAPSHOT:**\n"
            f"• Synchronized Database Pool: `{scraped_rows}` unique profiles saved\n\n"
            "⚡ **LIVE SCRAPER GRID MODULES:**\n"
            "👉 *Copy parameters to run directly inside the chat window:*\n\n"
            "🆔 **Targeted Specific Account Scraper:**\n"
            "• `/scrape_group_all <group_link> <phone_number>`\n\n"
            "🔹 **Global Aggregate Full Scrape:**\n"
            "• `/scrape_all <group_link>`\n\n"
            "🔹 **Scrape via Group ID (Direct Access):**\n"
            "• `/scrape_from_group_id <group_id>`\n\n"
            "🔹 **Aggressive 24h Active Scan:**\n"
            "• `/scrape_active_24h <group_link>`\n\n"
            "🔹 **7-Day Activity Interval Crawler:**\n"
            "• `/scrape_weekly <group_link>`\n\n"
            "🔹 **Deep Interaction Log Analyzer:**\n"
            "• `/scrape_hidden <group_link>`\n\n"
            "🔹 **Live VoiceChat Call Tracker:**\n"
            "• `/scrape_from_voicechat <group_link>`\n\n"
            "📥 **Direct Contacts Utility Engine:**\n"
            "• `/contact_scraper <phone_number>`\n"
            "━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
        )
        buttons = [
            [Button.inline("📊 Repo Analytics", data="nav_lvl1_stats"),
             Button.inline("🗑️ Clear Scraped Data", data="action_clear_scraped")],
            [Button.inline("⬅️ Back to Main Console", data="nav_lvl1_main")],
        ]
        await event.edit(text, buttons=buttons)

    # ── LEVEL 1: CAMPAIGNS ──
    elif route == "nav_lvl1_campaigns":
        text = (
            "⚔️ **CAMPAIGNS & LIVE EXECUTION**\n"
            "━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"{status_bar}\n"
            "Deploy parallel actions to your account pool using these commands:\n\n"
            "🚀 **Mass Member Adder Engine:** `/addmembers <link>`\n"
            "🛡️ **Direct-fall Adder (no proxy, one-by-one):** `/directfall_addmembers <link> [accounts]`\n"
            "🎙️ **Voice Chat Cluster Deployment:** `/run_voicechat <link> [count]`\n"
            "💬 **Direct Message Blast Campaigns:** `/send_dmsender`\n"
            "🌍 **Global Mass DM (All Groups):** `/send_dmsender_all`\n"
            "━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
        )
        buttons = [
            [Button.inline("🛑 Halt DM Sender", data="action_halt_dm"),
             Button.inline("🔇 Stop Voice Chat", data="action_halt_voice")],
            [Button.inline("🛑 Halt Member Adder", data="action_halt_adder")],
            [Button.inline("⬅️ Back to Main Console", data="nav_lvl1_main")],
        ]
        await event.edit(text, buttons=buttons)

    # ── LEVEL 1: SEARCH ──
    elif route == "nav_lvl1_search":
        await GLOBAL.set_search_query("AWAITING_INPUT")
        await event.edit(
            "**Global Search**\n\n"
            "Send any phone number (e.g. `919430163152`), username, or Telegram ID in the chat to look up an account profile.",
            buttons=back_to_lvl1,
        )

    # ── LEVEL 1: STATS ──
    elif route == "nav_lvl1_stats":
        scraped_rows = await db.count_scraped_data()
        selected_provider = selected_proxy_provider()
        text = (
            "**Analytics & System Health**\n\n"
            f"**Storage**\n"
            f"Database: `DB 1 (telegram_bot_db)`\n"
            f"Extracted Users: `{scraped_rows}`\n\n"
            f"**Campaign Status**\n"
            f"Voice Engine: " + ("🟢 Running" if voice_engine.is_running else "⚪ Inactive") + "\n"
            f"Member Adder: " + ("🟢 Running" if adder_engine.is_running else "⚪ Inactive") + "\n\n"
            f"**Infrastructure**\n"
            f"Selected Proxy Provider: `{selected_provider}`\n"
            f"Healthy Proxies ({selected_provider}): `{get_proxy_count()}`"
        )
        await safe_edit(event, text, buttons=back_to_lvl1)

    # ── LEVEL 1: DIAGNOSTICS ──
    elif route == "nav_lvl1_diag":
        worker_id = CONFIG.get("WORKER_NODE_ID", "worker_01")
        health_active = await GLOBAL.is_health_check_active()
        selected_provider = selected_proxy_provider()
        selected_progress = selected_proxy_progress()
        testing = (
            f"{selected_progress.get('tested', 0)}/{selected_progress.get('total', 0)} "
            f"(batch {selected_progress.get('batch', 0)}/{selected_progress.get('batches', 0)})"
            if selected_provider == "free"
            else "Custom dashboard pool"
        )

        text = (
            "🛡️ **INFRASTRUCTURE DIAGNOSTICS & SYSTEM MONITORING**\n"
            "━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"{status_bar}\n"
            "🖥️ **RUNTIME INFRASTRUCTURE LOGS:**\n"
            f"• Core Worker Node: `{worker_id}`\n"
            f"• Shared Task Queues: `🟢 SYSTEM IDLE / READY`\n\n"
            f"• Auditor State: `{'🟢 ACTIVE' if health_active else '🔴 PAUSED'}`\n"
            f"• Selected Proxy: `{selected_provider}` • Healthy: `{get_proxy_count()}`\n"
            f"• Proxy Testing: `{testing}`\n"
            "📡 **LIVE TELEMETRY PARAMETERS:**\n"
            "👉 *Niche diye gaye actions ko trigger karke metrics check karein:*\n\n"
            "🔑 **Dynamic OTP Operations:**\n"
            "• `/otp +91XXXXXXXXXX` (Fetch latest server token)\n"
            "• `/otp_wait +91XXXXXXXXXX` (Live polling monitor)\n\n"
            "🔄 **On-Demand Maintenance Pipelines:**\n"
            "• `/clean_banned_accounts` (Purge dead MTProto nodes)\n"
            "• `/reload_accounts` (Sync sessions folder storage)\n"
            "━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
        )
        buttons = [
            [Button.inline("📡 Scan Proxies", data="diag_proxy_health"),
             Button.inline("⏳ Runtime Stats", data="diag_runtime_stats")],
            [Button.inline("📨 View Last OTP", data="diag_otp_view"),
             Button.inline("🚨 OTP Live Wait", data="diag_otp_wait")],
            [Button.inline("⏸️ Pause Auditor", data="diag_pause_auditor"),
             Button.inline("▶️ Resume Auditor", data="diag_resume_auditor")],
            [Button.inline("⬅️ Return to Master Console", data="nav_lvl1_main")],
        ]
        await event.edit(text, buttons=buttons)

    # ── LEVEL 2: ACCOUNT EXPLORER ──
    elif route.startswith("nav_lvl2_explorer") or route.startswith("set_exp_"):
        if "set_exp_" in route:
            filter_mode = route.replace("set_exp_", "")
            await GLOBAL.set_nav_state(explorer_filter=filter_mode, current_page=1)

        nav_state = await GLOBAL.get_nav_state()
        current_filter = nav_state["explorer_filter"]
        page = nav_state["current_page"]

        # Filter
        now = datetime.now(timezone.utc)
        today_start = now.replace(hour=0, minute=0, second=0, microsecond=0)

        filter_map = {
            "active": lambda x: (
                x.get("status") == AccountStatus.ACTIVE and not spam_cooldown_active(x)
            ),
            "spam": lambda x: spam_cooldown_active(x),
            "adder_spam": lambda x: is_module_rest_active(x, "adder"),
            "dm_spam": lambda x: is_module_rest_active(x, "dmsender"),
            "revoked": lambda x: x.get("status") == AccountStatus.REVOKED,
            "pending": lambda x: x.get("status") in (AccountStatus.PENDING, AccountStatus.TWOFA_REQUIRED),
            "today": lambda x: (
            # 🔥 FIX: Strictly check original login/creation time, ignore health checks
            (last_up := x.get("authenticated_at") or x.get("timestamp") or x.get("last_updated")) is not None and
            (isinstance(last_up, datetime) and last_up >= today_start or
             isinstance(last_up, (int, float)) and datetime.utcfromtimestamp(last_up) >= today_start)
            ),
        }
        pred = filter_map.get(current_filter, lambda x: True)
        filtered = [x for x in all_sessions if pred(x)]

        header_map = {
            "active": "Active",
            "spam": "SpamBot limited",
            "adder_spam": "Adder spam",
            "dm_spam": "DM Sender spam",
            "revoked": "Revoked Pool",
            "pending": "Pending Interceptions",
            "today": "Today's Logins",
        }
        header_lbl = header_map.get(current_filter, "All Accounts")

        ITEMS_PER_PAGE = 8
        total_items = len(filtered)
        total_pages = max(1, (total_items + ITEMS_PER_PAGE - 1) // ITEMS_PER_PAGE)

        # Pagination from route
        if route.startswith("nav_lvl2_explorer_page_"):
            page = int(route.replace("nav_lvl2_explorer_page_", ""))
            await GLOBAL.set_nav_state(current_page=page)

        start_idx = (page - 1) * ITEMS_PER_PAGE
        end_idx = start_idx + ITEMS_PER_PAGE
        page_items = filtered[start_idx:end_idx]

        explorer_text = (
            "🏢 **ENTERPRISE ACCOUNT INVENTORY EXPLORER**\n"
            "━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"⚡ **Current View Filter:** `[{header_lbl}]`\n"
            f"📦 **Segment Record:** Showing `{start_idx + 1}–{min(end_idx, total_items)}` of `{total_items}` entries\n"
            "━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
            "Select a phone to open its profile. Adder spam and DM spam are separate. 🐦 SpamBot is its own list."
        )

        explorer_buttons = []
        for acc in page_items:
            btn_label = get_account_label(acc)
            phone_num = acc.get("phone", "")
            explorer_buttons.append([Button.inline(btn_label, data=f"view_prof_{phone_num}")])

        prev_data = f"nav_lvl2_explorer_page_{max(1, page - 1)}"
        next_data = f"nav_lvl2_explorer_page_{min(total_pages, page + 1)}"
        explorer_buttons.append([
            Button.inline("⏮️ Previous", data=prev_data),
            Button.inline(f"PAGE {page} OF {total_pages}", data="noop"),
            Button.inline("Next ⏭️", data=next_data),
        ])
        explorer_buttons.append([
            Button.inline("🟢 Active", data="set_exp_active"),
            Button.inline("🐦 SpamBot", data="set_exp_spam"),
            Button.inline("🔴 Revoked", data="set_exp_revoked"),
        ])
        explorer_buttons.append([
            Button.inline("🟡 Adder spam", data="set_exp_adder_spam"),
            Button.inline("🟡 DM spam", data="set_exp_dm_spam"),
        ])
        explorer_buttons.append([
            Button.inline("🟡 Pending", data="set_exp_pending"),
            Button.inline("📅 Today", data="set_exp_today"),
        ])
        explorer_buttons.append([
            Button.inline("⬅️ Return to Accounts Admin", data="nav_lvl1_accounts"),
        ])

        await safe_edit(event, explorer_text, explorer_buttons)

    # ── LEVEL 3: ACCOUNT PROFILE ──
    elif route.startswith("view_prof_"):
        target_phone = route.replace("view_prof_", "")
        record = db.get_session_by_phone(target_phone)

        if not record:
            await event.answer("Record not found.", alert=True)
            return

        last_check_raw = record.get("last_checked_time") or record.get("last_updated") or datetime.now(timezone.utc)
        time_diff = datetime.now(timezone.utc) - last_check_raw if isinstance(last_check_raw, datetime) else timedelta(0)
        minutes_ago = int(time_diff.total_seconds() // 60)
        check_lbl = f"{minutes_ago}m ago" if minutes_ago > 0 else "Just now"

        status_val = record.get("status", AccountStatus.PENDING)
        status_labels = {
            AccountStatus.ACTIVE: ("Active", "🟢"),
            AccountStatus.REVOKED: ("Revoked", "🔴"),
            AccountStatus.PENDING: ("Pending", "🟡"),
            AccountStatus.TWOFA_REQUIRED: ("2FA Needed", "🟡"),
            AccountStatus.FAILED: ("Failed", "🟠"),
            AccountStatus.BANNED: ("Banned", "🔴"),
        }
        status_label, status_icon = status_labels.get(status_val, ("Unknown", "⚪"))
        spam_line = format_account_spam_block(record)
        if spam_cooldown_active(record):
            status_icon, status_label = "🟡", "Active (SpamBot limited)"

        profile_text = (
            f"**Account Profile**\n\n"
            f"**Identity**\n"
            f"Phone: `+{record.get('phone')}`\n"
            f"Status: {status_icon} {status_label}\n"
            f"{spam_line}\n"
            f"**Device Configuration**\n"
            f"Model: `{record.get('device_model', 'Ubuntu Desktop')}`\n"
            f"OS: `{record.get('system_version', 'Linux Core')}`\n\n"
            f"**Infrastructure**\n"
            f"Node: `{CONFIG.get('WORKER_NODE_ID', 'worker_01')}` (Batch `{record.get('account_sequence_index', 1)}`)\n"
            f"Proxy: `{record.get('device_metadata', {}).get('proxy', 'IN-MUMBAI-01')}`\n\n"
            f"**Activity**\n"
            f"Last Check: `{check_lbl}`\n"
            f"Error Log: `{record.get('revocation_reason', 'None')}`"
        )
        profile_buttons = [
            [Button.inline("Run Audit", data=f"action_audit_{target_phone}")],
            [Button.inline("Remove Account", data=f"action_logout_{target_phone}")],
            [Button.inline("Back", data="nav_lvl2_explorer")],
        ]
        await event.edit(profile_text, buttons=profile_buttons)

    # ── ACTION: RELOAD SESSIONS ──
    elif route == "action_trigger_reload":
        await event.edit("🚀 **Initializing Matrix Storage Connection...**\nPreparing dynamic accounts reload routing...", buttons=None)
        try:
            result = await db.reload_local_accounts(event=event)
            report = (
                "🔄 **Reload Accounts Complete**\n\n"
                f"📊 **Final Storage Audit:**\n"
                f"• Total Processed: `{result.get('staged', 0) + result.get('failed', 0) + result.get('skipped', 0)}`\n"
                f"• Success Active: `{result.get('migrated', 0)}`\n"
                f"• Defective/Banned: `{result.get('failed', 0)}`\n"
                f"• Missing Sessions: `{result.get('skipped', 0)}`"
            )
            errors = result.get("errors", [])
            for idx, err in enumerate(errors, 1):
                clean_phone = str(err.get('phone', '?')).replace('+', '')
                line = f"`{idx}.` `+{clean_phone}` ➜ {err.get('error', 'Unknown')}\n"
                if len(report) + len(line) > 3900:
                    await event.edit(report)
                    event = await event.respond("⏳ **Processing Next Batch of Issues...**")
                    report = "📋 **Issues Detected (Continued):**\n\n"
                report += line
            await event.edit(report)
        except Exception as e:
            logger.error(f"Reload error: {e}", exc_info=True)
            await event.edit(f"❌ **Account Reload Failed!**\nReason: `{str(e)}`")
        await event.answer()

    # ── ACTION: CLEAN REVOKED ──
    elif route == "action_trigger_clean":
        await event.edit("Running account cleanup workflow...", buttons=None)
        try:
            result = await voice_engine.clean_banned_accounts_handler()
            report = (
                "🔄 **Cleaned Accounts Complete**\n\n"
                "📊 **Final Storage Audit:**\n"
                f"• Total Processed: `{result.get('processed', 0)}`\n"
                f"• Success Active: `{result.get('active', 0)}`\n"
                f"• Defective/Banned: `{result.get('failed', 0)}`\n"
                f"• Missing Sessions: `{result.get('skipped', 0)}`"
            )
            errors = result.get("errors", [])
            for idx, err in enumerate(errors, 1):
                raw_phone = str(err.get('phone', '?')).strip()
                formatted_phone = f"+{raw_phone}" if not raw_phone.startswith("+") else raw_phone
                line = f"`{idx}.` `{formatted_phone}` ➜ {err.get('error', 'Unknown')}\n"
                if len(report) + len(line) > 3900:
                    await event.reply(report)
                    report = "📋 **Issues Detected (Continued):**\n\n"
                report += line
            await event.reply(report)
        except Exception as e:
            logger.error(f"Clean error: {e}", exc_info=True)
            await event.reply(f"Execution Error: {e}")
        await event.answer()

    # ── ACTION: HEALTH SCAN ──
    elif route == "action_health_scan":
        await event.edit(
            "⚕️ **Global Health Scan & Auto-Recovery Initiated!**\n\n"
            "Restoring wrongly-killed sessions, then scanning failed/muted accounts...",
            buttons=None,
        )
        stats = await execute_health_scan()
        await event.edit(
            format_health_scan_report(stats),
            buttons=[[Button.inline("⬅️ Back to Accounts", data="nav_lvl1_accounts")]],
        )

    # ── ACTION: HALT VOICE ──
    elif route == "action_halt_voice":
        await event.edit("🛑 **Initiating Voice Chat Emergency Shutdown...**\nClearing processes and releasing cluster locks...", buttons=None)
        try:
            # 🔥 FIXED: Added await to actually execute the async method
            await voice_engine.terminate_voice_cluster()
            await event.reply("🎯 **Voice Chat Cluster Offline!**\n• All WebRTC streams violently terminated.\n• Telethon client node sessions disconnected.\n• Master inventory storage database locks fully cleared.")
        except Exception as halt_err:
            logger.error(f"Force stop error: {halt_err}")
            await event.reply(f"❌ **Emergency Halt Failed:** `{str(halt_err)}`")
        await event.answer()

    # ── ACTION: HALT DM ──
    elif route == "action_halt_dm":
        # 🔥 FIXED: Actually halt the DM campaign
        await event.answer("⏳ Halting DM campaign...", alert=True)
        if dm_engine.is_running:
            dm_engine.halt_campaign()
            await event.edit("🛑 **DM Campaign execution halted.** Releasing system buffers...", buttons=back_to_lvl1)
        else:
            await event.edit("ℹ️ No DM campaign is currently running.", buttons=back_to_lvl1)

    # ── ACTION: HALT ADDER ──
    elif route == "action_halt_adder":
        if adder_engine.is_running:
            adder_engine.halt_engine()
            await safe_answer(event, "🛑 Member Adder halted safely.", alert=True)
            await event.edit("🛑 **Member Adder Campaign Halted.** Active processes terminated and locks released.",
                             buttons=[[Button.inline("⬅️ Back", data="nav_lvl1_campaigns")]])
        else:
            await event.answer("ℹ️ Koi Adder process active nahi hai.", alert=True)

    # ── ACTION: CLEAR SCRAPED ──
    elif route == "action_clear_scraped":
        try:
            total = await db.count_scraped_data()
            await db.clear_scraped_data()
            await event.edit(f"🗑️ **Cloud Database Purged Clean!**\nPurged `{total}` profile rows from repository collections.",
                             buttons=back_to_lvl1)
        except Exception as e:
            await event.edit(f"❌ **Purge Failed:** `{str(e)}`", buttons=back_to_lvl1)
        await event.answer()

    # ── DIAGNOSTICS HOOKS ──
    elif route == "diag_otp_view":
        await event.reply("To view the latest OTP, use the command:\n`/otp +91XXXXXXXXXX`")
        await event.answer()

    elif route == "diag_otp_wait":
        await event.reply("To start the OTP listener, use the command:\n`/otp_wait +91XXXXXXXXXX [duration]`")
        await event.answer()

    elif route == "diag_proxy_health":
        await event.answer("Scanning proxy health...", alert=True)
        
        # Start background testing thread
        selected_provider = selected_proxy_provider()
        selected_manager = selected_proxy_manager()
        selected_manager.start_background_testing()
        
        working = get_proxy_count()
        progress = selected_proxy_progress()
        total = int(progress.get("total", 0) or getattr(selected_manager, "count", 0) or 0)
        if selected_provider == "free":
            testing_line = (
                f"Testing batch `{progress.get('batch', 0)}/{progress.get('batches', 0)}` "
                f"({progress.get('tested', 0)}/{total})"
            )
        else:
            testing_line = "Custom provider (dashboard list)"
        
        await event.edit(
            f"**✅ Proxy Scan Initiated**\n"
            f"Provider: `{selected_provider}`\n"
            f"Currently tracking `{working}` healthy proxies out of `{total}` total.\n"
            f"{testing_line}\n"
            f"Free pool refresh: every {CONFIG.get('FREE_PROXY_REFRESH_HOURS', 12)} hours.",
            buttons=back_to_lvl1,
        )

    elif route == "diag_runtime_stats":
        await event.edit(
            f"**Runtime Status**\n\nActive Workers: `4`\nTask Queue: `Idle`\nCached Connections: `0` (pool removed)",
            buttons=back_to_lvl1,
        )

    elif route == "diag_pause_auditor":
        CONFIG["AUDITOR_ENABLED"] = False
        await GLOBAL.set_health_check(False)
        stop_auditor()  # actually cancel the background auditor + recovery tasks
        logger.warning("🛑 Auditor paused via UI.")
        await event.edit("⏸️ **Auditor Health Checks PAUSED.**", buttons=back_to_lvl1)
        await event.answer()

    elif route == "diag_resume_auditor":
        CONFIG["AUDITOR_ENABLED"] = True
        await GLOBAL.set_health_check(True)
        start_auditor()  # actually restart the background auditor + recovery tasks
        logger.info("✅ Auditor resumed via UI.")
        await event.edit("▶️ **Auditor Health Checks RESUMED.**", buttons=back_to_lvl1)
        await event.answer()

    # ── NO-OP ──
    elif route == "noop":
        await event.answer()


@bot.on(events.CallbackQuery)
async def centralized_ui_router(event) -> None:
    """Safety wrapper: a failing branch must never swallow the click
    silently (button spins forever / nothing appears to happen)."""
    try:
        await _centralized_ui_router_inner(event)
    except Exception as e:
        logger.exception("Inline button route failed: %s", e)
        try:
            await event.answer(f"Error: {e}"[:180], alert=True)
        except Exception:
            pass


# ──────────────────────────────────────────────
# 4. SEARCH / LOGIN TEXT INTERCEPTOR
# ──────────────────────────────────────────────

@bot.on(events.NewMessage)
async def catch_global_search_inputs(event) -> None:
    # Ignore commands
    if event.text and event.text.startswith('/'):
        return
    if not is_admin(event.sender_id):
        return

    nav_state = await GLOBAL.get_nav_state()
    current_state = nav_state.get("search_query")

    # ── LOGIN FLOW ──
    if current_state == "AWAITING_LOGIN_INPUT":
        raw_number = event.text.strip()
        await GLOBAL.set_search_query(None)
        # Build a fake pattern_match for login_handler compatibility
        import types
        event.pattern_match = types.SimpleNamespace(group=lambda: raw_number, group1=raw_number)
        await login_handler(event)
        return

    # ── SEARCH ──
    elif current_state == "AWAITING_INPUT":
        raw_query = event.text.strip().replace("+", "").replace("@", "")
        await GLOBAL.set_search_query(None)

        all_sessions = await db.get_all_suite_sessions()
        matched_doc = None
        for doc in all_sessions:
            phone = str(doc.get("phone", ""))
            device = str(doc.get("device_model", "")).lower()
            if raw_query in phone or raw_query.lower() in device:
                matched_doc = doc
                break

        if matched_doc:
            phone_num = matched_doc.get("phone")
            status_val = matched_doc.get("status", "unknown")
            status_icon = {"active": "🟢", "revoked": "🔴"}.get(status_val, "⚪")
            await event.reply(
                f"**Search Result**\n\n"
                f"Phone: `+{phone_num}`\n"
                f"Status: {status_icon} {status_val.capitalize()}\n"
                f"Device: `{matched_doc.get('device_model', 'N/A')}`",
                buttons=[[Button.inline("Open Account Profile", data=f"view_prof_{phone_num}")]],
            )
        else:
            await event.reply("No account found matching your search criteria.")

async def safe_edit(event, text, buttons=None):
    """Edit a message, silently ignoring 'not modified' and 'query expired' errors."""
    try:
        await event.edit(text, buttons=buttons)
    except (MessageNotModifiedError, QueryIdInvalidError) as e:
        # Log at debug level to avoid clutter
        logger.debug(f"Edit skipped: {e}")            


# ──────────────────────────────────────────────
# 5. LOGIN HANDLER
# ──────────────────────────────────────────────

@bot.on(events.NewMessage(pattern=r'/login\s+(.+)'))
async def login_handler(event) -> None:
    if not is_admin(event.sender_id):
        return

    raw_phone = event.pattern_match.group(1)
    phone = clean_phone_input(raw_phone)
    db_clean_phone = normalize_phone(phone)
    login_owner = f"login:{db_clean_phone}"

    await event.reply(f"⏳ **Initializing Login Pipeline for:** `{phone}`...\nConnecting to Telegram Core Matrix...")
    logger.info(f"⚙️ Login request for: {phone}")

    # Reserve the phone for login so no other module can acquire it concurrently
    reserved = await session_manager.reserve_login(db_clean_phone, login_owner)
    if not reserved:
        await event.reply("❌ **Login Blocked:** Phone is already owned by another module (login/auditor/DM/adder/scraper/videochat/web). Try again later.")
        return

    try:
        # shared_login_process routes through build_login_client(), so the
        # client is already registered on the reservation by SessionManager.
        login_result = await shared_login_process(phone, login_owner)
        client = login_result["client"]
        device = login_result["device"]
        code_hash = login_result["code_hash"]
        proxy_used = login_result.get("proxy_used", "Lease-managed (resolved)")

        # Move the reservation to OTP_WAITING (same client reused across OTP/2FA)
        await session_manager.set_login_stage(
            db_clean_phone, login_owner, SessionLifecycleState.OTP_WAITING
        )

        # Store auth state with TTL (NON-OWNING reference; SessionManager owns
        # the client, its proxy lease and its counts.)
        await GLOBAL.set_auth_state(db_clean_phone, AuthState(
            client=client,
            phone_code_hash=code_hash,
            device=device,
        ))

        await event.reply(
            f"📥 **OTP Code Sent Successfully!**\n"
            f"👤 **Phone:** `{phone}`\n"
            f"📱 **Device Profile:** `{device.get('device_model', 'Unknown')}`\n"
            f"🛡️ **Proxy Used:** `{proxy_used}`\n\n"  # 🔥 Display proxy details
            f"🔑 Ab input verify karein use karke:\n`/verify {db_clean_phone} CODE`"
        )
        logger.info(f"✅ OTP sent for {phone}")


    except asyncio.TimeoutError:
        await session_manager.release_login(db_clean_phone, login_owner)
        logger.error(f"Timeout for {phone}")
        await event.reply("❌ **Network Connection Timeout:** Telegram core server ne response nahi diya. Please check your system internet or proxies.")
    except FloodWaitError as fwe:
        await session_manager.release_login(db_clean_phone, login_owner)
        logger.error(f"FloodWait {fwe.seconds}s for {phone}")
        await event.reply(f"❌ **FloodWait:** Telegram ne `{fwe.seconds}` seconds ka wait karne ko kaha hai.")
    except asyncio.CancelledError:
        await session_manager.release_login(db_clean_phone, login_owner)
        raise
    except Exception as e:
        await session_manager.release_login(db_clean_phone, login_owner)
        logger.error(f"Login error for {phone}: {e}", exc_info=True)
        await event.reply(f"❌ **Login Initiation Failed!**\nReason: `{str(e)}`")


# ──────────────────────────────────────────────
# 6. VERIFY HANDLER
# ──────────────────────────────────────────────

@bot.on(events.NewMessage(pattern=r'/verify\s+(\+?\d+)\s+(\d+)'))
async def verify_handler(event) -> None:
    if not is_admin(event.sender_id):
        return

    phone_in = event.pattern_match.group(1)
    code = str(event.pattern_match.group(2)).strip()
    clean_phone_with_plus = clean_phone_input(phone_in)
    db_clean_phone = normalize_phone(clean_phone_with_plus)
    login_owner = f"login:{db_clean_phone}"

    await event.reply(f"⚡ **Submitting Verification Token `{code}`** for `{clean_phone_with_plus}`...")

    # Get auth state
    state = await GLOBAL.get_auth_state(db_clean_phone)
    client = state.client if state else None
    phone_code_hash = state.phone_code_hash if state else None
    device = state.device if state else None

    # If no live login client in memory, fall back to the DB pending session.
    # This is still a login-flow client, so it must go through reserve_login.
    if not client or not phone_code_hash:
        # Fallback: try DB
        if not await session_manager.reserve_login(db_clean_phone, login_owner):
            await event.reply("❌ **Error:** Phone is owned by another module. Run `/login` fresh.")
            return
        record = db.get_session_by_phone(db_clean_phone)
        if not record or not safe_session_str(record):
            await session_manager.release_login(db_clean_phone, login_owner)
            await event.reply("❌ **Error:** No active login state found for this phone. Run `/login` first.")
            return
        device = resolve_account_device(record)
        _rec_api_id = record.get("api_id") if record.get("api_id") not in BAD_SEED_API_IDS else None
        _api_id = _rec_api_id or device.get("api_id")
        _api_hash = (record.get("api_hash") if _rec_api_id else None) or device.get("api_hash")
        if not _api_id or not _api_hash:
            _pair = await asyncio.to_thread(db.allocate_api_pair)
            if _pair:
                _api_id, _api_hash = _pair.get("api_id"), _pair.get("api_hash")
                device["api_id"], device["api_hash"] = _api_id, _api_hash
        if not _api_id or not _api_hash:
            await session_manager.release_login(db_clean_phone, login_owner)
            await event.reply("❌ **Error:** No API pair available for this login. Try again later.")
            return
        client = await session_manager.build_login_client(
            db_clean_phone,
            login_owner,
            session_str=safe_session_str(record),
            api_id=int(_api_id),
            api_hash=str(_api_hash),
            device=device,
            proxy=record.get("proxy"),
        )
        if client is None:
            await session_manager.release_login(db_clean_phone, login_owner)
            await event.reply("❌ **Error:** Phone is no longer reserved for login. Run `/login` fresh.")
            return
        try:
            await asyncio.wait_for(client.connect(), timeout=20.0)
        except Exception as connect_exc:
            await session_manager.release_login(db_clean_phone, login_owner)
            await event.reply(f"❌ **Error:** Proxy connect fail ({type(connect_exc).__name__}). Run `/login` fresh.")
            return
        phone_code_hash = record.get("phone_code_hash")

    try:
        await client.sign_in(phone=clean_phone_with_plus, code=code, phone_code_hash=phone_code_hash)

        session_str = client.session.save()
        # One authoritative write. The previous code called
        # update_session_status() and then save_authorized_session() with the
        # same payload, doubling Mongo writes and invoking backup logic twice.
        db.save_authorized_session(db_clean_phone, session_str, AccountStatus.ACTIVE, device, two_fa_password=None)

        # OTP setup. Do not fetch historical OTPs here: the live listener
        # captures new service messages without another Telegram round-trip.
        ensure_otp_listener(client, db_clean_phone)

        await GLOBAL.pop_auth_state(db_clean_phone)
        await session_manager.release_login(db_clean_phone, login_owner)
        await event.reply(f"✅ **Login Successful!**\nSession for `{clean_phone_with_plus}` is now live and saved in DB 1 ecosystem.")

    except SessionPasswordNeededError:
        session_str = client.session.save()
        # This is not an authorized/active session yet. Persist the exact
        # intermediate state so the dashboard shows "2FA required" instead
        # of misleading the account as active, then refresh the auth TTL.
        db.save_authorized_session(db_clean_phone, session_str, AccountStatus.TWOFA_REQUIRED, device, two_fa_password=None)
        # Stay reserved in TWOFA_WAITING — same client is reused by /verify_2fa
        await session_manager.set_login_stage(db_clean_phone, login_owner, SessionLifecycleState.TWOFA_WAITING)
        # Re-store state (client still alive, not disconnected)
        await GLOBAL.set_auth_state(db_clean_phone, AuthState(client=client, phone_code_hash=phone_code_hash, device=device))
        await event.reply(
            f"🔒 **Two-Factor Authentication (2FA) is Active!**\n"
            f"Execute the following command sequence path:\n"
            f"`/verify_2fa {db_clean_phone} PASSWORD`"
        )
    except asyncio.CancelledError:
        await GLOBAL.pop_auth_state(db_clean_phone)
        await session_manager.release_login(db_clean_phone, login_owner)
        raise
    except PhoneCodeInvalidError:
        # Wrong code: session stays alive so the user can retry (like Telegram).
        await event.reply("❌ **Wrong code.** Dobara sahi OTP daalo — `/verify <phone> <code>`")
        return
    except PhoneCodeExpiredError:
        await GLOBAL.pop_auth_state(db_clean_phone)
        await session_manager.release_login(db_clean_phone, login_owner)
        await event.reply("❌ **Code expire ho gaya.** `/login` dobara chalao.")
        return
    except Exception as e:
        await event.reply(f"❌ **Verification Failed!**\nTraceback: `{str(e)}`")
        await GLOBAL.pop_auth_state(db_clean_phone)
        await session_manager.release_login(db_clean_phone, login_owner)


# ──────────────────────────────────────────────
# 7. VERIFY 2FA HANDLER
# ──────────────────────────────────────────────

@bot.on(events.NewMessage(pattern=r'/verify_2fa\s+(\+\d+|\d+)\s+(.+)'))
async def verify_2fa_handler(event) -> None:
    if not is_admin(event.sender_id):
        return
    phone_in = event.pattern_match.group(1)
    password = str(event.pattern_match.group(2)).strip()
    clean_phone_with_plus = clean_phone_input(phone_in)
    db_clean_phone = normalize_phone(clean_phone_with_plus)
    login_owner = f"login:{db_clean_phone}"

    await event.reply(f"🔒 **Submitting 2FA security matrix password** for `{clean_phone_with_plus}`...")

    state = await GLOBAL.get_auth_state(db_clean_phone)
    client = state.client if state else None
    device = state.device if state else None

    if not client:
        # No live login client — must reserve before creating one.
        if not await session_manager.reserve_login(db_clean_phone, login_owner):
            await event.reply("❌ **Error:** Phone is owned by another module. Run `/login` fresh.")
            return
        record = db.get_session_by_phone(db_clean_phone)
        if not record:
            await session_manager.release_login(db_clean_phone, login_owner)
            await event.reply("❌ **Error:** No session data located for this index.")
            return
        device = resolve_account_device(record)
        _rec_api_id = record.get("api_id") if record.get("api_id") not in BAD_SEED_API_IDS else None
        _api_id = _rec_api_id or device.get("api_id")
        _api_hash = (record.get("api_hash") if _rec_api_id else None) or device.get("api_hash")
        if not _api_id or not _api_hash:
            _pair = await asyncio.to_thread(db.allocate_api_pair)
            if _pair:
                _api_id, _api_hash = _pair.get("api_id"), _pair.get("api_hash")
                device["api_id"], device["api_hash"] = _api_id, _api_hash
        if not _api_id or not _api_hash:
            await session_manager.release_login(db_clean_phone, login_owner)
            await event.reply("❌ **Error:** No API pair available for this login. Try again later.")
            return
        client = await session_manager.build_login_client(
            db_clean_phone,
            login_owner,
            session_str=safe_session_str(record),
            api_id=int(_api_id),
            api_hash=str(_api_hash),
            device=device,
            proxy=record.get("proxy"),
        )
        if client is None:
            await session_manager.release_login(db_clean_phone, login_owner)
            await event.reply("❌ **Error:** Phone is no longer reserved for login. Run `/login` fresh.")
            return
        try:
            await asyncio.wait_for(client.connect(), timeout=20.0)
        except Exception as connect_exc:
            await session_manager.release_login(db_clean_phone, login_owner)
            await event.reply(f"❌ **Error:** Proxy connect fail ({type(connect_exc).__name__}). Run `/login` fresh.")
            return

    try:
        await client.sign_in(password=password)
        final_session_str = client.session.save()

        # 2FA password is intentionally NOT persisted — no plaintext secret
        # written to logs or the database.
        db.save_authorized_session(
            db_clean_phone,
            final_session_str,
            AccountStatus.ACTIVE,      # enum – database.py handles .value
            device,
            two_fa_password=None
        )

        # OTP setup. Avoid the extra historical get_messages() round-trip.
        ensure_otp_listener(client, db_clean_phone)

        await GLOBAL.pop_auth_state(db_clean_phone)
        await session_manager.release_login(db_clean_phone, login_owner)
        await event.reply(f"🎉 **2FA Bypass Complete!**\n`{clean_phone_with_plus}` status elevated to `active` inside DB 1.")

    except asyncio.CancelledError:
        await GLOBAL.pop_auth_state(db_clean_phone)
        await session_manager.release_login(db_clean_phone, login_owner)
        raise
    except PasswordHashInvalidError:
        # Wrong 2FA password: session stays alive for retry.
        await event.reply("❌ **Wrong 2FA password.** Dobara try karo — `/verify_2fa <phone> <password>`")
        return
    except Exception as e:
        await event.reply(f"❌ **2FA Submission Rejected:** `{str(e)}`")
        # Clean up the login reservation, in-memory login client and proxy lease
        # through the public SessionManager API.
        await GLOBAL.pop_auth_state(db_clean_phone)
        await session_manager.release_login(db_clean_phone, login_owner)


# ──────────────────────────────────────────────
# 8. DETAILS COMMAND
# ──────────────────────────────────────────────

@bot.on(events.NewMessage(pattern=r'/details\s+(.+)'))
async def details_handler(event) -> None:
    if not is_admin(event.sender_id):
        return
    phone_in = event.pattern_match.group(1)
    clean_phone_with_plus = clean_phone_input(phone_in)
    db_clean_phone = normalize_phone(clean_phone_with_plus)

    record = db.get_session_by_phone(db_clean_phone)
    if not record:
        await event.reply(f"❌ No records matching phone context: `{clean_phone_with_plus}` found in DB 1 cluster.")
        return

    text = (
        f"📋 **ACCOUNT PROFILE INFORMATION DETAILS**\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"📱 **Phone Link:** `+{record.get('phone')}`\n"
        f"⚡ **Status Node:** `{record.get('status', 'unknown').upper()}`\n"
        f"🛠️ **Device Model:** `{record.get('device_model', 'N/A')}`\n"
        f"💻 **OS Environment:** `{record.get('system_version', 'N/A')}`\n"
        f"⚙️ **Client Core App Version:** `{record.get('app_version', 'N/A')}`\n"
        f"🔑 **API ID Configuration:** `{record.get('api_id') or 'seed pair (rotating)'}`\n"
        f"📦 **String Session Token (Truncated):** `{(safe_session_str(record) or '')[:25]}...`"
    )
    await event.reply(text)


# ──────────────────────────────────────────────
# 9. LIST COMMAND
# ──────────────────────────────────────────────

@bot.on(events.NewMessage(pattern='/list'))
async def list_handler(event) -> None:
    if not is_admin(event.sender_id):
        return
    all_sessions = await db.get_all_suite_sessions()
    if not all_sessions:
        await event.reply("📂 **DB 1 Layer is empty.** Active or pending node lines zero.")
        return

    active_lines = []
    pending_lines = []
    for item in all_sessions:
        phone = item.get("phone", "Unknown")
        status = item.get("status", AccountStatus.PENDING)
        dev = item.get("device_model", "Unknown Device")
        line = f"• `+{phone}` — _Device: {dev}_"
        if status == AccountStatus.ACTIVE:
            active_lines.append(line)
        else:
            pending_lines.append(f"{line} [**{status.upper()}**]")

    text = "📊 **TELEGRAM ENGINE SECTOR INVENTORY**\n━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n\n"
    text += "🟢 **ACTIVE SESSIONS CORE:**\n" + ("\n".join(active_lines) if active_lines else "_No active nodes online._")
    text += "\n\n⏳ **PENDING / 2FA INTERCEPTIONS:**\n" + ("\n".join(pending_lines) if pending_lines else "_No current login registrations pending._")
    await event.reply(text)


# ──────────────────────────────────────────────
# 10. OTP COMMAND
# ──────────────────────────────────────────────

@bot.on(events.NewMessage(pattern=r'/otp\s+(.+)'))
async def otp_handler(event) -> None:
    if not is_admin(event.sender_id):
        return
    phone_in = event.pattern_match.group(1)
    clean_phone_with_plus = clean_phone_input(phone_in)
    db_clean_phone = normalize_phone(clean_phone_with_plus)

    latest_log = db.get_latest_otp(db_clean_phone)
    if not latest_log:
        await event.reply(f"📭 No verified logs found inside database schema matching query `+{db_clean_phone}`.")
        return

    text = (
        f"📨 **LATEST SERVICE MESSAGE INTERCEPTED**\n"
        f"📱 **Account Target:** `+{db_clean_phone}`\n"
        f"📡 **Source Node:** `{latest_log.get('sender')}`\n"
        f"⏰ **Timestamp Node:** `{latest_log.get('date_received')}`\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"💬 **Message Payload:**\n`{latest_log.get('message')}`"
    )
    await event.reply(text)


# ──────────────────────────────────────────────
# 11. OTP WAIT COMMAND
# ──────────────────────────────────────────────

@bot.on(events.NewMessage(pattern=r'/otp_wait\s+(\+?\d+)(?:\s+(\d+))?'))
async def otp_wait_handler(event) -> None:
    if not is_admin(event.sender_id):
        return
    phone_in = event.pattern_match.group(1)
    duration_str = event.pattern_match.group(2)
    duration = int(duration_str) if duration_str else 60
    clean_phone_with_plus = clean_phone_input(phone_in)
    db_clean_phone = normalize_phone(clean_phone_with_plus)

    status_msg = await event.reply(
        f"🛰️ **Polling Engine Initiated:** Watching for new incoming 777000 data strings "
        f"for `{clean_phone_with_plus}` (Timeout: `{duration}s`)..."
    )

    start_time = time.time()
    initial_otp = db.get_latest_otp(db_clean_phone)
    initial_ts = initial_otp.get("timestamp", 0) if initial_otp else 0

    while time.time() - start_time < duration:
        await asyncio.sleep(3)
        current_otp = db.get_latest_otp(db_clean_phone)
        if current_otp and current_otp.get("timestamp", 0) > initial_ts:
            text = (
                f"🚨 **NEW INCOMING TIMELINE OTP DETECTED!**\n"
                f"📱 **Phone:** `{clean_phone_with_plus}`\n"
                f"━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
                f"💬 **Content:**\n`{current_otp.get('message')}`"
            )
            await status_msg.edit(text)
            return

    await status_msg.edit(f"⏰ **Timeout reached (`{duration}s`)!** No newer state notifications caught inside logs for `{clean_phone_with_plus}`.")


# ──────────────────────────────────────────────
# 12. LOGOUT COMMAND
# ──────────────────────────────────────────────

@bot.on(events.NewMessage(pattern='/logout'))
async def terminate_manual_login(event) -> None:
    args = event.text.split()
    if len(args) < 2:
        await event.reply("❌ **Syntax Error:** Missing parameters. Format: `/logout +91XXXXXXXXXX`")
        return

    phone = args[1].strip().replace(" ", "")
    status_msg = await event.reply(f"⚡ **Initiating termination pipeline context for `{phone}`...**")

    target_sessions = await db.get_active_target_sessions()
    matched_acc = next((acc for acc in target_sessions if str(acc.get("phone")) == phone), None)
    if not matched_acc:
        await status_msg.edit(f"⚠️ **Query Exception:** `{phone}` Target DB clusters me nahi mila.")
        return

    clean_phone = normalize_phone(phone)

    async with managed_client(matched_acc) as client:
        try:
            await client.log_out()
        except Exception:
            pass

    db.remove_account_permanently(phone)
    await status_msg.edit(f"🗑️ **Revocation Complete:** Account session linked to `{phone}` has been closed, unauthorized, and wiped out of MongoDB records completely.")


# ──────────────────────────────────────────────
# 13. RELOAD ACCOUNTS
# ──────────────────────────────────────────────

@bot.on(events.NewMessage(pattern=r'/reload(?:_accounts|\s+accounts)?$'))
async def reload_accounts_router(event) -> None:
    status_msg = await event.reply("🔄 **Reloading Local Accounts...** `sessions/` aur `vars.txt` ko database schema ke sath sync kiya ja raha hai.")
    try:
        result = await db.reload_local_accounts(event=status_msg)
        report = (
            "✅ **Reload Accounts Complete**\n"
            f"📥 Staged into source DB: `{result.get('staged', 0)}`\n"
            f"🔐 Verified sessions updated: `{result.get('migrated', 0)}`\n"
            f"⚠️ Failed: `{result.get('failed', 0)}`\n"
            f"⏭️ Skipped: `{result.get('skipped', 0)}`\n"
        )
        errors = result.get("errors", [])
        if errors:
            report += "\n📋 **Issues:**\n"
            for idx, err in enumerate(errors[:10], 1):
                report += f"`{idx}.` `{err.get('phone', '?')}` ➜ {err.get('error', 'Unknown')}\n"
        await status_msg.edit(report)
    except Exception as ex:
        await status_msg.edit(f"❌ **Reload Accounts Failed:** `{str(ex)}`")


# ──────────────────────────────────────────────
# 14. REFRESH ACCOUNTS
# ──────────────────────────────────────────────

@bot.on(events.NewMessage(pattern='/refresh_accounts'))
async def accounts_refresh_router(event) -> None:
    status_msg = await event.reply("🔄 **Initiating Global Dual-DB Account Migration...** Verification sequences triggered.")
    try:
        success, failed, errors = await voice_engine.process_cross_migration()
        report = (
            "🎯 **Migration Operations Report Complete**\n"
            "━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"✅ Successfully Verified & Migrated: `{success}` accounts.\n"
            f"❌ Expired/Banned Skips: `{failed}` accounts.\n\n"
        )
        if errors:
            report += "📋 **Detailed Error Log Trace Matrix:**\n"
            for idx, err in enumerate(errors, 1):
                report += f" `{idx}.` 📱 Phone: `{err.get('phone', '?')}` ➔ 🛑 {err.get('error', 'Unknown')}\n"
        await status_msg.edit(report)
    except Exception as ex:
        await status_msg.edit(f"❌ **Core Migration Matrix Failed:** `{str(ex)}`")


# ──────────────────────────────────────────────
# 15. CLEAN BANNED ACCOUNTS
# ──────────────────────────────────────────────

@bot.on(events.NewMessage(pattern='/clean_banned_accounts'))
async def clean_banned_accounts_router(event) -> None:
    if not is_admin(event.sender_id):
        return
    status_msg = await event.reply(
        "📡 **On-Demand Connectivity Check Triggered!**\n\n"
        "⚙️ Saare database accounts ki live connectivity aur validity check ki ja rahi hai... Isme thoda samay lag sakta hai, kripya pratiksha karein."
    )
    try:
        result = await voice_engine.clean_banned_accounts_handler()
        report = (
            "🔄 **Cleaned Accounts Complete**\n\n"
            "📊 **Final Storage Audit:**\n"
            f"• Total Processed: `{result.get('processed', 0)}`\n"
            f"• Success Active: `{result.get('active', 0)}`\n"
            f"• Defective/Banned: `{result.get('failed', 0)}`\n"
            f"• Missing Sessions: `{result.get('skipped', 0)}`"
        )
        errors = result.get("errors", [])
        if errors:
            report += "\n\n📋 **Issues Detected:**\n"
            for idx, err in enumerate(errors, 1):
                raw_phone = str(err.get('phone', '?')).strip()
                formatted_phone = f"+{raw_phone}" if not raw_phone.startswith("+") else raw_phone
                line = f"`{idx}.` `{formatted_phone}` ➜ {err.get('error', 'Unknown')}\n"
                if len(report) + len(line) > 3900:
                    await status_msg.edit(report)
                    status_msg = await event.respond("⏳ **Processing Next Batch of Issues...**")
                    report = "📋 **Issues Detected (Continued):**\n\n"
                report += line
        await status_msg.edit(report)
    except Exception as ex:
        logger.error(f"Clean banned error: {ex}", exc_info=True)
        await status_msg.edit(f"❌ **Cleanup Execution Failed:** `{str(ex)}`")


# ──────────────────────────────────────────────
# 15b. RESTORE ACCOUNTS WRONGLY KILLED BY SPAM MISCLASSIFICATION
# ──────────────────────────────────────────────

@bot.on(events.NewMessage(pattern='/restore_spambanned'))
async def restore_spambanned_router(event) -> None:
    """
    Restore accounts that were incorrectly marked terminal (banned / revoked /
    quarantined / permanently_failed) while they still have a usable session.

    Uses the live session string first, then `session_backups`. Never restores
    `auth_key_duplicated`, `deactivated`, or `invalid`. Restored rows go back
    to `failed` so the auditor (authorized → active) and SpamBot health scan
    (free as a bird → active) can re-verify them.
    """
    if not is_admin(event.sender_id):
        return

    status_msg = await event.reply(
        "🛠️ **Wrongly-Killed Session Restore Initiated**\n\n"
        "Moving banned/revoked/quarantined accounts that still have a session back to `failed`..."
    )

    try:
        stats = await db.unquarantine_recoverable_sessions_async()
        restored_count = stats.get("restored", 0)
        no_session_count = stats.get("no_session", 0)
        skipped_permanent = stats.get("skipped_permanent", 0)

        report = (
            "✅ **Session Restore Complete**\n"
            "━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"🟢 **Restored to `failed`:** `{restored_count}`\n"
            f"🟠 **Terminal with no usable session:** `{no_session_count}`\n"
            f"🔴 **Permanent dead (not restored):** `{skipped_permanent}`\n"
            "\n━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
            "ℹ️ Restored accounts: auditor marks **authorized → active**; "
            "health scan marks **SpamBot free as a bird → active**."
        )
        await status_msg.edit(report)
    except Exception as ex:
        logger.error(f"Restore spam-banned error: {ex}", exc_info=True)
        await status_msg.edit(f"❌ **Restore Failed:** `{str(ex)}`")


# ──────────────────────────────────────────────
# 16. REMOVE ACCOUNT
# ──────────────────────────────────────────────

@bot.on(events.NewMessage(pattern='/remove_account'))
async def account_purge_router(event) -> None:
    args = event.text.split()
    if len(args) < 2:
        await event.reply("❌ **Syntax Error:** Use: `/remove_account +91XXXXXXXXXX`")
        return
    phone = args[1].strip()
    clean_phone = normalize_phone(phone)
    if db.remove_account_permanently(phone):
        await event.reply(f"🗑️ **Data Record Dropped:** `{phone}` completely purged from system clusters.")
    else:
        await event.reply(f"⚠️ Record match inside system sets failed.")


# ──────────────────────────────────────────────
# 17. HEALTH SCAN COMMAND
# ──────────────────────────────────────────────

@bot.on(events.NewMessage(pattern='/health_scan'))
async def global_health_scan_router(event) -> None:
    if not is_admin(event.sender_id):
        return

    status_msg = await event.reply(
        "⚕️ **Global Health Scan & Auto-Recovery Initiated!**\n\n"
        "Restoring wrongly-killed sessions, then scanning failed/muted accounts..."
    )
    stats = await execute_health_scan()
    await status_msg.edit(format_health_scan_report(stats))


# ──────────────────────────────────────────────
# 18. TOGGLE HEALTH COMMANDS
# ──────────────────────────────────────────────

@bot.on(events.NewMessage(pattern=r'/turnof_health'))
async def turn_off_health_cmd(event) -> None:
    if not is_admin(event.sender_id):
        return
    CONFIG["AUDITOR_ENABLED"] = False
    await GLOBAL.set_health_check(False)
    stop_auditor()  # actually cancel the background auditor + recovery tasks
    logger.warning("🛑 Admin disabled health auditor.")
    await event.reply("🛑 **System Health Check / Auditor has been TURNED OFF.**\nBackground account validations, get_me() requests, and checks are now completely paused.")


@bot.on(events.NewMessage(pattern=r'/turnon_health'))
async def turn_on_health_cmd(event) -> None:
    if not is_admin(event.sender_id):
        return
    CONFIG["AUDITOR_ENABLED"] = True
    await GLOBAL.set_health_check(True)
    start_auditor()  # actually restart the background auditor + recovery tasks
    logger.info("✅ Admin enabled health auditor.")
    await event.reply("✅ **System Health Check / Auditor has been TURNED ON.**\nBackground account validations have resumed.")


# ──────────────────────────────────────────────
# 19. GENERIC SCRAPE RUNNER
# ──────────────────────────────────────────────

async def generic_scrape_runner(event, mode: str, title_label: str) -> None:
    raw_text = event.text.strip()
    input_segments = raw_text.split(maxsplit=2)

    if len(input_segments) < 2:
        await event.reply(
            f"❌ **Syntax Error:** Proper target command input required!\n"
            f"👉 **Format:** `/{event.text.split()[0].lstrip('/')} <group_link>`"
        )
        return

    target_link = input_segments[1].strip().replace("<", "").replace(">", "").replace('"', '').replace("'", "")

    selected_worker = None
    if mode == 'specific_phone':
        if len(input_segments) < 3:
            await event.reply("❌ **Syntax Error:** Target phone number missing!\n👉 **Format:** `/scrape_group_all <group_link> <phone_number>`")
            return
        target_phone_input = input_segments[2].strip()
        target_phone = normalize_phone(clean_phone_input(target_phone_input))
        record = db.get_session_by_phone(target_phone)
        if not record or not safe_session_str(record) or record.get("status") != AccountStatus.ACTIVE:
            await event.reply(f"❌ **Operation Dropped:** Provided account `+{target_phone}` is either not in DB, missing session, or not Active.")
            return
        selected_worker = dict(record)
        selected_worker["phone"] = target_phone
        selected_worker["session"] = safe_session_str(record)
        selected_worker["session_string"] = selected_worker["session"]
    else:
        active_sessions = await db.get_active_target_sessions()
        if not active_sessions:
            await event.reply("❌ **Operation Dropped:** Verified processing modules are empty. Run `/reload_accounts` first.")
            return
        selected_worker = random.choice(active_sessions)
    #
    status_msg = await event.reply(
        f"📡 **Launching {title_label} Scan Engine...**\n"
        f"⚡ Connecting via targeted node endpoint `+{selected_worker['phone']}`..."
    )

    try:
        if mode == 'hidden':
            count = await scraper_engine.scrape_hidden_matrix(selected_worker, target_link)
        elif mode == 'voicechat':
            count = await scraper_engine.scrape_voicechat_matrix(selected_worker, target_link)
        else:
            scrape_mode = 'all' if mode == 'specific_phone' else mode
            count = await scraper_engine.scrape_standard_pool(selected_worker, target_link, scrape_mode)

        report = (
            f"🏆 **[{title_label}] Sequence Complete!**\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"📊 **Metrics Summary Output:**\n"
            f"• Scraper Account: `+{selected_worker['phone']}`\n"
            f"• Destination Registry: `scraped_data` repository\n"
            f"• Total Extracted Rows: `{count}` unique profiles saved\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"✨ *Dataset is fully synced and ready for target multi-account campaigns.*"
        )
        await status_msg.edit(report)
    except Exception as e:
        logger.error(f"Scrape error: {e}")
        await status_msg.edit(f"❌ **Scraper Infrastructure Exception:** `{str(e)[:150]}`")


# ── Scrape command registrations ──

@bot.on(events.NewMessage(pattern=r'/scrape_from_group_id(\s+|$)'))
async def scrape_group_id_cmd(event):
    # Mode 'all' ke sath ID-based full scraping execute karega
    await generic_scrape_runner(event, 'all', 'ID-Based Aggregate Scrape')

@bot.on(events.NewMessage(pattern=r'/scrape_group_all(\s+|$)'))
async def scrape_group_all_cmd(event):
    await generic_scrape_runner(event, 'specific_phone', 'Targeted Single-Account Full Scrape')


@bot.on(events.NewMessage(pattern=r'/scrape_from_voicechat(\s+|$)'))
async def scrape_vc_cmd(event):
    await generic_scrape_runner(event, 'voicechat', 'Live VoiceChat Call Tracker')


@bot.on(events.NewMessage(pattern=r'/scrape_all(\s+|$)'))
async def scrape_all_cmd(event):
    await generic_scrape_runner(event, 'all', 'Global Aggregate Full Scrape')


@bot.on(events.NewMessage(pattern=r'/scrape_active_24h(\s+|$)'))
async def scrape_24h_cmd(event):
    await generic_scrape_runner(event, '24h', 'Aggressive 24h Active Scan')


@bot.on(events.NewMessage(pattern=r'/scrape_weekly(\s+|$)'))
async def scrape_weekly_cmd(event):
    await generic_scrape_runner(event, 'weekly', '7-Day Activity Interval Crawler')


@bot.on(events.NewMessage(pattern=r'/scrape_hidden(\s+|$)'))
async def scrape_hidden_cmd(event):
    await generic_scrape_runner(event, 'hidden', 'Deep Interaction Log Analyzer')


# ──────────────────────────────────────────────
# 20. DELETE SCRAPED FILES
# ──────────────────────────────────────────────

@bot.on(events.NewMessage(pattern='/delete_scraped_files'))
async def delete_scraped_files_cmd(event) -> None:
    try:
        total = await db.count_scraped_data()
        if total == 0:
            await event.reply("📂 **Database Notice:** Your cloud memory `scraped_members` collection layer is already completely empty.")
            return
        await db.clear_scraped_data()
        await event.reply(f"🗑️ **Cloud Database Purged Clean!**\n\nSuccessfully dropped and cleared `{total}` user rows from your live MongoDB database server.")
    except Exception as e:
        logger.error(f"Delete scraped error: {e}")
        await event.reply(f"❌ **Database Execution Fault:** Cannot drop active records lines: {e}")


# ──────────────────────────────────────────────
# 21. CONTACT SCRAPER
# ──────────────────────────────────────────────

def clean_db_name(name: str) -> str:
    match = re.search(r'db[\s-]*(\d+)', name, re.IGNORECASE)
    if match:
        return f"DB {match.group(1).zfill(3)}"
    return name.strip()


@bot.on(events.NewMessage(pattern=r'/contact_scraper(?:\s+(.+))?'))
async def direct_contact_csv_scraper(event) -> None:
    if not is_admin(event.sender_id):
        return
    raw_input = event.pattern_match.group(1)
    if not raw_input:
        await event.reply("❌ **Syntax Error:** Proper input parameters required.\n👉 **Format:** `/contact_scraper <phone_number>`")
        return

    phone = clean_phone_input(raw_input.strip())
    db_clean_phone = normalize_phone(phone)

    status_msg = await event.reply(f"📡 **Accessing account session `+{db_clean_phone}`...**")

    record = db.get_session_by_phone(db_clean_phone)
    if not record or not safe_session_str(record):
        await status_msg.edit(f"❌ **Operation Failed:** Account `+{db_clean_phone}` session DB mein nahi mila.")
        return

    try:
        async with managed_client(record) as client:
            if not await client.is_user_authorized():
                await status_msg.edit(f"🔴 **Session Revoked:** Account `+{db_clean_phone}` access denied.")
                return

            contacts_result = await client(GetContactsRequest(hash=0))
            contacts_list = contacts_result.users

            if not contacts_list:
                await status_msg.edit(f"ℹ️ Account `+{db_clean_phone}` has no saved contacts.")
                return

            await status_msg.edit("📊 **Generating clean TXT structure...**")

            file_path = f"contacts_{db_clean_phone}.txt"
            with open(file_path, "w", encoding="utf-8") as f:
                for contact in contacts_list:
                    if contact.deleted:
                        continue
                    raw_name = f"{contact.first_name or ''} {contact.last_name or ''}".strip() or "No Name"
                    clean_name = clean_db_name(raw_name)
                    clean_name = clean_name.replace("\n", " ").replace("\r", " ").replace("'", "\\'")
                    phone_num = str(contact.phone).strip() if contact.phone else ""
                    f.write(f"{{ PhoneNumber: '{phone_num}', UserName: '{clean_name}' }}\n")

            await bot.send_file(
                event.chat_id,
                file_path,
                caption=f"📥 **Contacts Exported (TXT)!**\n\n• **Account:** `+{db_clean_phone}`\n• **Count Saved Extracted:** `{len(contacts_list)}`",
            )
            if os.path.exists(file_path):
                os.remove(file_path)
            await status_msg.delete()

    except Exception as err:
        logger.error(f"Contact scraper error: {err}", exc_info=True)
        await status_msg.edit(f"❌ **Error:** `{str(err)}`")


# ──────────────────────────────────────────────
# 22. MEMBER ADDER
# ──────────────────────────────────────────────

@bot.on(events.NewMessage(pattern=r"^/addmembers\s+(\S+)(?:\s+(\d+))?"))
async def run_member_adder_matrix(event) -> None:
    if not is_admin(event.sender_id):
        return

    if adder_engine.is_running:
        await event.reply("⚠️ Member Adding background engine processing pool is occupied right now.")
        return

    chat_id = event.chat_id
    target_group_link = event.pattern_match.group(1).strip().replace("<", "").replace(">", "").replace('"', '').replace("'", "")
    requested_workers = None
    try:
        requested_workers = int(event.pattern_match.group(2)) if event.pattern_match.group(2) else None
    except (ValueError, TypeError):
        requested_workers = None

    # Session ownership is handled by SessionManager/AccountLeaseManager
    logger.info(
        f"⚡ Launching enterprise adder to target: {target_group_link} "
        f"(requested_workers={requested_workers})"
    )

    try:
        # 1. Initialize State Tracker
        adder_state = AdderState(
            total_target=0,
            max_workers=requested_workers or int(CONFIG.get("ADDER_MAX_WORKER_SESSIONS", 90)),
        )

        # 2. Send initial status message to get message_id
        status_msg_obj = await bot.send_message(chat_id, generate_status_ui(adder_state))

        # 3. Background updater task (tracked so it is observable and cancelled
        #    with the rest of the suite at shutdown)
        updater_task = asyncio.create_task(
            status_updater_loop(bot, chat_id, status_msg_obj.id, adder_state)
        )
        GLOBAL.register_task(updater_task)

        async def dummy_callback(text):
            pass

        # 4. Start Worker Queue with state tracker
        result_text = await adder_engine.execute_adding_pipeline(
            target_group_link=target_group_link,
            update_callback=dummy_callback,
            adder_state=adder_state,
            requested_workers=requested_workers,
        )

        # 5. Send final summary report (shutdown-safe: bot may be disconnecting)
        try:
            await bot.send_message(chat_id, result_text)
        except Exception as send_err:
            logger.error(f"Could not deliver adder result (bot shutting down?): {send_err}")

    except Exception as e:
        logger.error(f"Adder error: {e}")
        try:
            await event.reply(f"❌ **Adder System Exception:** `{str(e)[:200]}`")
        except Exception as reply_err:
            logger.error(f"Could not deliver adder error reply: {reply_err}")


@bot.on(events.NewMessage(pattern=r"^/directfall_addmembers(?:@\S+)?\s+(\S+)(?:\s+(\d+))?\s*$"))
async def run_directfall_member_adder(event) -> None:
    if not is_admin(event.sender_id):
        return

    if adder_engine.is_running:
        await event.reply("⚠️ Member Adding background engine processing pool is occupied right now.")
        return

    chat_id = event.chat_id
    target_group_link = event.pattern_match.group(1).strip().replace("<", "").replace(">", "").replace('"', '').replace("'", "")
    requested_workers = None
    try:
        requested_workers = int(event.pattern_match.group(2)) if event.pattern_match.group(2) else None
    except (ValueError, TypeError):
        requested_workers = None
    if requested_workers is not None and requested_workers < 1:
        await event.reply(
            "❌ Account count `1` ya usse zyada hona chahiye.\n"
            "Example: `/directfall_addmembers https://t.me/group 10`"
        )
        return

    live_cap = int(CONFIG.get("DIRECTFALL_MAX_LIVE", 100))
    logger.info(
        "⚡ Launching DIRECT-FALL adder to target: %s (accounts=%s)",
        target_group_link, requested_workers if requested_workers else "all",
    )

    try:
        adder_state = AdderState(
            total_target=0,
            max_workers=requested_workers or live_cap,
        )
        status_msg_obj = await bot.send_message(
            chat_id,
            generate_status_ui(adder_state),
        )
        updater_task = asyncio.create_task(
            status_updater_loop(bot, chat_id, status_msg_obj.id, adder_state)
        )
        GLOBAL.register_task(updater_task)

        async def live_callback(text):
            return

        result_text = await adder_engine.execute_adding_pipeline(
            target_group_link=target_group_link,
            update_callback=live_callback,
            adder_state=adder_state,
            requested_workers=requested_workers,
            direct_fall=True,
        )
        try:
            await bot.send_message(chat_id, result_text)
        except Exception as send_err:
            logger.error(f"Could not deliver direct-fall adder result: {send_err}")
    except Exception as e:
        logger.error(f"Direct-fall adder error: {e}")
        try:
            await event.reply(f"❌ **Direct-fall Adder Exception:** `{str(e)[:200]}`")
        except Exception as reply_err:
            logger.error(f"Could not deliver direct-fall error reply: {reply_err}")


# ──────────────────────────────────────────────
# 22b. FLOODCHECK — forensic single-account invite test
# ──────────────────────────────────────────────

async def _floodcheck_single(acc_doc: dict, group_link: str) -> str:
    """Run ONE account through the full invite pipeline step-by-step and
    return a short verdict string. Every step is timed and logged."""
    phone = normalize_phone(str(acc_doc.get("phone", "")))
    clean_phone = phone
    is_private, token = adder_engine.scraper_helper.resolve_group_link(group_link)
    t0 = time.monotonic()

    async with session_manager.acquire(
        clean_phone,
        module="floodcheck",
        worker_id=f"floodcheck:{clean_phone}",
        auto_release=True,
        timeout=60.0,
    ) as lease:
        if lease is None:
            return "no_lease"
        client = lease.client
        if not client.is_connected():
            await client.connect()
        if not await client.is_user_authorized():
            audit_logger.info(f"[FloodCheck] +{phone} UNAUTHORIZED")
            return "unauthorized"
        audit_logger.info(
            f"[FloodCheck] +{phone} step1 connect+auth OK ({time.monotonic() - t0:.1f}s) proxy_node={lease.proxy_id}"
        )

        # Step 2: resolve target group
        try:
            if is_private:
                invite_info = await client(CheckChatInviteRequest(token))
                if type(invite_info).__name__ == "ChatInviteAlready":
                    target_entity = invite_info.chat
                else:
                    updates = await client(ImportChatInviteRequest(token))
                    target_entity = updates.chats[0] if getattr(updates, "chats", None) else None
            else:
                try:
                    await client(JoinChannelRequest(token))
                except UserAlreadyParticipantError:
                    pass
                target_entity = await client.get_entity(token)
            if target_entity is None or not hasattr(target_entity, "access_hash"):
                return "target_failed"
            audit_logger.info(f"[FloodCheck] +{phone} step2 target resolved OK")
        except Exception as exc:
            audit_logger.info(f"[FloodCheck] +{phone} step2 target FAILED: {type(exc).__name__}")
            return f"target:{type(exc).__name__}"

        # Step 3: pick one unprocessed member
        page = await db.fetch_unprocessed_scraped_pool_paginated(0, 1)
        if not page:
            return "no_members"
        member = page[0]
        uname = str(member.get("username", "") or "").strip()
        uid = str(member.get("user_id", "") or "").strip()
        access_hash = str(member.get("access_hash", "0") or "0").strip()
        try:
            if uname and uname.lower() != "none":
                target_user = await client.get_input_entity(uname)
            elif uid and access_hash != "0":
                target_user = InputPeerUser(int(uid), int(access_hash))
            else:
                return "no_valid_member"
        except Exception as exc:
            return f"member:{type(exc).__name__}"
        audit_logger.info(f"[FloodCheck] +{phone} step3 member resolved OK ({uname or uid})")

        # Step 4: THE TEST — one invite attempt
        peer = InputPeerChannel(target_entity.id, target_entity.access_hash)
        try:
            await client(InviteToChannelRequest(peer, [target_user]))
            await db.log_addition_state(uid, uname, "success_added")
            audit_logger.info(f"[FloodCheck] +{phone} step4 INVITE SUCCESS")
            return "OK"
        except UserAlreadyParticipantError:
            return "AlreadyMember"
        except UserPrivacyRestrictedError:
            # Telegram processed the invite to the privacy stage — the account
            # CAN perform invites; this member is just restricted.
            return "PrivacyOK"
        except PeerFloodError:
            audit_logger.info(f"[FloodCheck] +{phone} step4 PEER_FLOOD")
            return "PeerFlood"
        except FloodWaitError as fw:
            return f"FloodWait{fw.seconds}s"
        except Exception as exc:
            return f"invite:{type(exc).__name__}"


@bot.on(events.NewMessage(pattern=r'^/floodcheck\s+(.+)'))
async def flood_check_cmd(event) -> None:
    if not is_admin(event.sender_id):
        return
    raw = event.pattern_match.group(1).strip().replace("<", "").replace(">", "").replace('"', '').replace("'", "")
    link = raw.split()[0]
    status = await event.reply("🔬 **FloodCheck** — testing accounts one by one...")
    try:
        accounts = await db.get_active_target_sessions()
        if not accounts:
            await status.edit("❌ No active accounts in DB.")
            return
        results = []
        for acc in accounts[:3]:
            phone = normalize_phone(str(acc.get("phone", "")))
            try:
                verdict = await _floodcheck_single(acc, link)
            except Exception as exc:
                verdict = f"error:{type(exc).__name__}"
            results.append((phone, verdict))
            if verdict not in ("PeerFlood", "no_lease", "unauthorized"):
                break  # found a working signal — no need to burn more

        lines = [f"{'🚫' if v == 'PeerFlood' else '✅' if v in ('OK', 'AlreadyMember', 'PrivacyOK') else '❌'} `+{p}` → {v}" for p, v in results]
        all_flood = all(v == "PeerFlood" for _, v in results)
        if all_flood:
            summary = "🚫 **All tested accounts are invite-limited by Telegram (PeerFlood)**\n⏳ Wait 12–24h, then try again"
        else:
            summary = "✅ At least one account CAN invite — run `/addmembers` normally"
        await status.edit(summary + "\n" + "\n".join(lines))
    except Exception as e:
        logger.error(f"FloodCheck error: {e}")
        try:
            await status.edit(f"❌ FloodCheck failed: `{str(e)[:150]}`")
        except Exception:
            pass


# ──────────────────────────────────────────────
# 23. GLOBAL DM SENDER
# ──────────────────────────────────────────────

@bot.on(events.NewMessage(pattern='/send_dmsender_all'))
async def run_global_dmsender_matrix(event) -> None:
    if not is_admin(event.sender_id):
        return
    if dm_engine.is_running:
        await event.reply("⚠️ **Engine Occupied:** Campaign pehle se background me active hai.")
        return

    all_scraped_data = await asyncio.to_thread(list, db.scraped_members.find({}))
    if not all_scraped_data:
        await event.reply("❌ **Database Empty:** Scraped database me koi users nahi hain. Pehle `/scrape` commands run karein.")
        return

    extracted_targets = []
    for doc in all_scraped_data:
        extracted_targets.append({
            "user_id": doc.get("user_id"),
            "access_hash": doc.get("access_hash"),
            "username": doc.get("username"),
            "phone": doc.get("phone"),
        })

    dm_engine.wizard_state[event.sender_id] = {
        "step": "AWAITING_LIMIT",
        "targets": extracted_targets,
        "text": "",
        "media": None,
        "limit": 0,
    }

    await event.reply(
        f"🌍 **GLOBAL MASS DM INITIATED!**\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"✅ **Total `{len(extracted_targets)}` users successfully extracted from ALL groups combined!**\n\n"
        f"Kitne logo ko message bhejna chahte hain? (Number daalein ya `all` likhein):"
    )


# ──────────────────────────────────────────────
# 24. VOICE CHAT
# ──────────────────────────────────────────────

@bot.on(events.NewMessage(pattern=r'/run_voicechat(?:\s+(.+))?'))
async def start_voice_engine_cmd(event) -> None:
    if not is_admin(event.sender_id):
        return
    raw_input = event.pattern_match.group(1)
    if not raw_input:
        await event.reply("❌ **Syntax Error:** Proper input parameters required.\n👉 **Format:** `/run_voicechat <group_link> [count]`")
        return

    input_segments = raw_input.strip().split()
    target = input_segments[0].replace("<", "").replace(">", "").replace('"', '').replace("'", "")

    active_pool = await db.get_active_target_sessions()
    total_available = len(active_pool)
    if total_available == 0:
        await event.reply("❌ **Operation Aborted:** Mapped source range limits are empty. No active sessions online.")
        return

    desired_count = total_available
    if len(input_segments) >= 2:
        try:
            parsed = int(input_segments[1].strip())
            if parsed > 0:
                desired_count = parsed
        except ValueError:
            desired_count = total_available

    desired_count = min(desired_count, total_available)

    await event.reply(
        f"⚡ **Spawning PyTgCalls WebRTC Cluster Matrix...**\n"
        f"🎯 Target Allocation: `{desired_count}` accounts (Total Available: `{total_available}`).\n"
        f"🛰️ Destination: `{target}`"
    )

    response = await voice_engine.launch_voice_cluster(target, audio_file="silent.mp3", desired_count=desired_count)
    await event.reply(response)


# ──────────────────────────────────────────────
# 25. STATUS COMMAND
# ──────────────────────────────────────────────

@bot.on(events.NewMessage(pattern='/status'))
async def system_diagnostics_snapshot(event) -> None:
    active_pool = len(await db.get_active_target_sessions())
    scraped_rows = await db.count_scraped_data()

    adder_state = "`🟢 RUNNING`" if adder_engine.is_running else "`🔴 RESTING`"
    dm_state = "`🟢 RUNNING`" if dm_engine.is_running else "`🔴 RESTING`"
    voice_state = "`🟢 ACTIVE`" if voice_engine.is_running else "`🔴 INACTIVE`"

    if adder_engine.is_running:
        adder_state += f" (Workers: {len(getattr(adder_engine, '_workers', []))})"
    if dm_engine.is_running:
        dm_state += f" (Workers: {len(getattr(dm_engine, '_campaign_manager', type('', (), {'_workers': []})())._workers)})"

    text = (
        "📊 **ENTERPRISE SYSTEM SNAPSHOT METRICS**\n"
        "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"✨ Verified Target Sessions Node: `{active_pool}` active\n"
        f"📂 Scraped Raw Records Pool: `{scraped_rows}` profiles\n\n"
        "**Core Engines Status:**\n"
        f"🚀 Member Adder Engine: {adder_state}\n"
        f"📨 Direct Message Engine: {dm_state}\n"
        f"🎙️ VoiceChat Stream Loop: {voice_state}\n\n"
        f"🛡️ Validated Proxies Pool: `{get_proxy_count()}` functional"
    )
    await event.reply(text)


# ──────────────────────────────────────────────
# 25b. DEVICE PROFILE & PROXY ROUTING COMMANDS
# ──────────────────────────────────────────────

@bot.on(events.NewMessage(pattern=r"^/shuffle_device_profiles(?:@\S+)?\s*$"))
async def shuffle_device_profiles_cmd(event) -> None:
    if not is_admin(event.sender_id):
        return
    msg = await event.reply("🔄 Shuffling device profiles for all accounts...")
    try:
        updated = await db.shuffle_account_device_profiles_async()
        await event.reply(f"✅ **{updated}** accounts ke device profiles shuffle ho gaye.")
    except Exception as e:
        logger.error(f"shuffle_device_profiles_cmd error: {e}")
        await event.reply(f"❌ Device profile shuffle failed: `{str(e)[:200]}`")


@bot.on(events.NewMessage(pattern=r"^/use_proxy(?:@\S+)?\s+(free|custom)\s*$"))
async def use_proxy_cmd(event) -> None:
    if not is_admin(event.sender_id):
        return
    provider = event.pattern_match.group(1).lower()
    proxy_lease_manager.default_provider = provider
    try:
        await db.set_setting_async("proxy_default_provider", provider)
        await proxy_lease_manager._persist_module_overrides()
    except Exception:
        pass
    await event.reply(
        f"✅ Global default proxy provider set to **`{provider}`**.\n"
        f"Console now shows the **`{provider}`** proxy pool."
    )


@bot.on(events.NewMessage(pattern=r"^/proxy_module(?:@\S+)?\s+(\S+)\s+(free|custom|reset)\s*$"))
async def proxy_module_cmd(event) -> None:
    if not is_admin(event.sender_id):
        return
    module = event.pattern_match.group(1).lower()
    action = event.pattern_match.group(2).lower()
    if action == "reset":
        ok = proxy_lease_manager.clear_module_override(module)
        if ok:
            await event.reply(f"✅ Module `{module}` ki proxy override reset kar di. Default routing ab apply hogi.")
        else:
            await event.reply(f"⚠️ Module `{module}` ke liye koi override set nahi thi.")
        return
    ok = proxy_lease_manager.set_module_provider(module, action)
    if ok:
        await event.reply(f"✅ Module `{module}` ab **`{action}`** proxy provider use karega.")
    else:
        await event.reply(f"❌ Invalid module/provider combination: `{module}` / `{action}`")


@bot.on(events.NewMessage(pattern=r"^/proxy_modules(?:@\S+)?\s*$"))
async def proxy_modules_cmd(event) -> None:
    if not is_admin(event.sender_id):
        return
    routing = proxy_lease_manager.get_routing_summary()
    default_p = routing["default_provider"]
    free_modules = ", ".join(f"`{m}`" for m in routing["free_modules"]) or "none"
    overrides = routing["module_overrides"]
    override_lines = "\n".join(f"  • `{m}` → **`{p}`**" for m, p in overrides.items()) if overrides else "  _(none)_"
    free_count = len(proxy_manager_free.working_proxies)
    custom_count = len(proxy_manager_custom.working_proxies)
    text = (
        "🌐 **Proxy Routing Configuration**\n"
        "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"**Default provider:** `{default_p}`\n"
        f"**Free-proxy modules (default):** {free_modules}\n\n"
        "**Per-module overrides:**\n"
        f"{override_lines}\n\n"
        f"Custom (dashboard) working pool: `{custom_count}`\n"
        f"Free working pool: `{free_count}`"
    )
    await event.reply(text)




# ──────────────────────────────────────────────
# 26. CONTINUOUS SESSION AUDITOR
# ──────────────────────────────────────────────

audit_logger = logging.getLogger("SessionAuditor")


def should_start_auditor() -> bool:
    """Startup gate for the background auditor. Honors AUDITOR_ENABLED."""
    return bool(CONFIG.get("AUDITOR_ENABLED", True))


def should_start_recovery() -> bool:
    """Startup gate for the auto-recovery loop. Honors ENABLE_AUTO_RECOVERY."""
    return bool(CONFIG.get("ENABLE_AUTO_RECOVERY", True))


# ── 🔥 AUDITOR & RECOVERY CONTROLLER: full stop/resume around operations ──
_auditor_task: Optional[asyncio.Task] = None
_recovery_task: Optional[asyncio.Task] = None


def stop_auditor() -> None:
    """Completely stop the background auditor AND auto-recovery (cancel tasks).
    Called when dmsender / adder / videochat operations start, or when the
    admin explicitly pauses health checks, so the operation owns the proxy
    pool with zero background churn."""
    global _auditor_task, _recovery_task
    if _auditor_task is not None and not _auditor_task.done():
        _auditor_task.cancel()
        logger.info("🛑 Auditor STOPPED — background health checks cancelled.")
    _auditor_task = None
    if _recovery_task is not None and not _recovery_task.done():
        _recovery_task.cancel()
        logger.info("🛑 Recovery STOPPED — background recovery cancelled.")
    _recovery_task = None
    GLOBAL.update_auditor_state(phase="paused")


def start_auditor() -> None:
    """Resume the background auditor and auto-recovery if enabled, not running,
    and no operation currently owns the proxy pool."""
    global _auditor_task, _recovery_task
    # Never resume while an active operation still owns the proxy pool. The
    # operation's own finally block will call start_auditor again when it ends.
    if adder_engine.is_running or dm_engine.is_running or voice_engine.is_running:
        logger.info("⏸ Auditor resume deferred — an operation still owns the proxy pool.")
        return
    if should_start_auditor():
        if _auditor_task is None or _auditor_task.done():
            _auditor_task = asyncio.create_task(
                _run_with_bounded_restarts("auditor", continuous_session_auditor)
            )
            GLOBAL.register_task(_auditor_task)
            logger.info("✅ Auditor RESUMED — background health checks restarted.")
    if should_start_recovery():
        if _recovery_task is None or _recovery_task.done():
            _recovery_task = asyncio.create_task(
                _run_with_bounded_restarts("recovery", auto_health_recovery_loop)
            )
            GLOBAL.register_task(_recovery_task)
            logger.info("✅ Recovery RESUMED — background recovery restarted.")


def _normalize_check_time(account_doc: dict) -> float:
    """Epoch used for LRU ordering. Missing/invalid values sort to the front."""
    val = account_doc.get("last_checked_time") or account_doc.get("last_updated")
    if val is None:
        return 0.0
    if isinstance(val, datetime):
        # Mongo returns naive UTC datetimes; treat naive values as UTC.
        if val.tzinfo is None:
            val = val.replace(tzinfo=timezone.utc)
        return val.timestamp()
    if isinstance(val, (int, float)):
        return float(val)
    if isinstance(val, str):
        try:
            return float(val)
        except ValueError:
            pass
    return 0.0


def _auditor_network_capacity() -> int:
    try:
        # Reserve-aware: the auditor must not consume the login buffer either.
        return int(proxy_lease_manager.usable_available_count())
    except Exception:
        try:
            return int(proxy_lease_manager.get_available_count())
        except Exception:
            return 0


def _auditor_pool_size() -> list:
    """Total tracked proxy nodes (for diagnostics in skip logs)."""
    try:
        return list(proxy_lease_manager.proxy_nodes.keys())
    except Exception:
        return []


def _auditor_effective_capacity(
    eligible_accounts: int,
    available_network_capacity: int,
    configured_audit_concurrency: int,
) -> int:
    if eligible_accounts <= 0:
        return 0
    cap = min(
        eligible_accounts,
        max(0, available_network_capacity),
        max(1, configured_audit_concurrency),
    )
    return max(0, cap)


async def _auditor_run_pass(accounts: list, capacity: int) -> dict:
    outcomes = {"ok": 0, "dead": 0, "failed": 0, "busy": 0, "skipped": 0, "no_proxy": 0}
    if not accounts:
        return outcomes
    if capacity <= 0:
        # No network capacity: no audit clients are created; every account is
        # reported as skipped.
        outcomes["skipped"] = len(accounts)
        return outcomes

    sem = asyncio.Semaphore(max(1, capacity))

    async def _worker(acc):
        async with sem:
            phone = normalize_phone(str(acc.get("phone", "")))
            GLOBAL.mark_audit_account_started(phone)
            started = time.monotonic()
            try:
                # Human pacing between JIT checks (20-55s default). Tests
                # monkeypatch random.uniform to 0 so this is a no-op there.
                delay_bounds = CONFIG.get("AUDITOR_JIT_ACCOUNT_DELAY", (20, 55))
                await _human_jit_pause(delay_bounds, default=(20.0, 55.0))
                try:
                    ok = await _audit_single_account(acc)
                    dur = time.monotonic() - started
                    if ok is True:
                        line = f"✅ +{phone} connected & authorized • {dur:.1f}s"
                    elif ok is False:
                        line = f"🪦 +{phone} DEAD • {dur:.1f}s"
                    else:
                        line = f"⏭ +{phone} skipped • {dur:.1f}s"
                except _AuditSkip as e:
                    ok = None
                    line = f"⏭ +{phone} skipped ({str(e)[:80]}) • {time.monotonic() - started:.1f}s"
                except _AuditNoProxy as e:
                    ok = "skip"
                    line = f"⏭ +{phone} skipped (proxy: {str(e)[:80]}) • {time.monotonic() - started:.1f}s"
                except SessionAlreadyOwnedError:
                    ok = "busy"
                    line = f"🔒 +{phone} busy (owned by another worker)"
                except Exception as e:
                    ok = "error"
                    line = f"⚠️ +{phone} error: {str(e)[:80]} • {time.monotonic() - started:.1f}s"
                audit_logger.info(line)
                GLOBAL.push_live_event(line)
                if ok is True:
                    return ("ok",)
                if ok is False:
                    return ("dead",)
                if ok == "busy":
                    return ("busy",)
                if ok == "error":
                    return ("failed",)
                if ok is None:
                    return ("skipped",)
                return ("no_proxy",)
            finally:
                GLOBAL.mark_audit_account_finished(phone)

    for (outcome,) in await asyncio.gather(*(_worker(a) for a in accounts)):
        outcomes[outcome] = outcomes.get(outcome, 0) + 1
    return outcomes


async def continuous_session_auditor() -> None:
    # Sit behind SessionManager startup grace so cleanup_idle_sessions
    # never races boot, then add a human-sized extra pause.
    grace = float(CONFIG.get("SESSION_CLEANUP_STARTUP_GRACE", 180.0))
    await asyncio.sleep(grace + random.uniform(15.0, 60.0))

    # ── 🔥 BATCH CONFIGURATION (tunable) ──
    BATCH_SIZE = CONFIG.get("AUDITOR_BATCH_SIZE", 10)       # Accounts processed per batch
    BATCH_STAGGER = CONFIG.get("AUDITOR_BATCH_STAGGER", 60) # Seconds between batches
    PASS_GAP_MIN = CONFIG.get("AUDITOR_COOLDOWN_MIN", 300)  # Rest between full passes
    PASS_GAP_MAX = CONFIG.get("AUDITOR_COOLDOWN_MAX", 600)
    RECHECK_SECONDS = max(60, int(CONFIG.get("AUDITOR_RECHECK_MINUTES", 720)) * 60)
    CONCURRENCY = max(1, int(CONFIG.get("AUDITOR_CONCURRENCY", 1)))
    pass_no = 0

    audit_logger.info(
        "🚀 Session Auditor online (JIT hit-and-run) — connect+proxy only "
        "for the check, then deep disconnect. authorized → ACTIVE, "
        "unauthorized → REVOKED; skips busy/owned (never DEAD), "
        f"recheck interval={RECHECK_SECONDS // 3600}h, "
        "one live TCP per slot, human dwell between accounts."
    )

    while True:
        try:
            # 🔥 AUTO-PAUSE: Automatically skip auditor cycles if heavy campaigns are running
            if not await GLOBAL.is_health_check_active() or adder_engine.is_running or dm_engine.is_running or voice_engine.is_running:
                GLOBAL.update_auditor_state(phase="paused")
                await asyncio.sleep(30)
                continue

            all_accounts = await db.get_all_accounts_raw()
            # TAO split: auditor = live `active` sessions only. Failed/limited
            # wait for SpamBot after spam_until (health scan / recovery).
            audit_pool = [
                acc for acc in all_accounts
                if is_auditor_pool_account(acc)
                and not is_permanent_dead_account(acc)
                and safe_session_str(acc)
            ]
            if not audit_pool:
                await asyncio.sleep(random.randint(300, 600))
                continue
            audit_pool.sort(key=_normalize_check_time)

            capacity = _auditor_effective_capacity(
                len(audit_pool),
                _auditor_network_capacity(),
                CONCURRENCY,
            )
            if capacity <= 0:
                audit_logger.warning(
                    f"Auditor pass skipped: 0 of {len(_auditor_pool_size())} proxies free "
                    "(resting in 3-5 min cooldown after last use)."
                )
                GLOBAL.update_auditor_state(phase="waiting_proxy")
                await asyncio.sleep(random.randint(60, 120))
                continue

            now = time.time()
            due = [acc for acc in audit_pool
                   if (now - _normalize_check_time(acc)) >= RECHECK_SECONDS]
            if not due:
                audit_logger.info(
                    f"Auditor: all {len(audit_pool)} accounts checked within the last "
                    f"{RECHECK_SECONDS // 3600}h; nothing due. Sleeping."
                )
                GLOBAL.update_auditor_state(
                    phase="resting", due=0, batch=0, batches=0,
                    next_batch_at=None, next_pass_at=time.time() + 300)
                await asyncio.sleep(random.randint(300, 600))
                continue

            pass_no += 1
            total_batches = (len(due) + BATCH_SIZE - 1) // BATCH_SIZE
            audit_logger.info(
                f"🔍 Audit pass starting: {len(due)} due of {len(audit_pool)} "
                f"(authorized→active pool), concurrency={capacity}, recheck={RECHECK_SECONDS // 3600}h."
            )
            GLOBAL.update_auditor_state(
                phase="scanning", pass_no=pass_no, pool=len(audit_pool), due=len(due),
                batch=0, batches=total_batches, current={},
                ok=0, dead=0, busy=0, no_proxy=0, errors=0, skipped=0,
                next_batch_at=None,
            )

            counts = {"ok": 0, "dead": 0, "failed": 0, "busy": 0, "skipped": 0, "no_proxy": 0}

            # ── 🔥 BOUNDED CONCURRENCY WITHIN BATCHES ──
            for i in range(0, len(due), BATCH_SIZE):
                if not await GLOBAL.is_health_check_active():
                    break
                batch = due[i:i + BATCH_SIZE]
                batch_counts = await _auditor_run_pass(batch, capacity)
                for k, v in batch_counts.items():
                    counts[k] = counts.get(k, 0) + v
                GLOBAL.update_auditor_state(
                    batch=i // BATCH_SIZE + 1,
                    ok=counts["ok"], dead=counts["dead"], busy=counts["busy"],
                    no_proxy=counts["no_proxy"], errors=counts["failed"],
                    skipped=counts["skipped"],
                    next_batch_at=time.time() + BATCH_STAGGER,
                )
                # Stagger between batches
                await asyncio.sleep(BATCH_STAGGER)
                # Trigger GC more often to free objects
                if random.random() < 0.5:
                    gc.collect()

            stale_auth = await GLOBAL.cleanup_stale_auth_states()
            if stale_auth:
                audit_logger.info(f"🧹 Cleaned {stale_auth} stale auth states.")

            audit_logger.info(
                f"🏁 Audit pass done: {counts.get('ok', 0)} ok, {counts.get('dead', 0)} dead, "
                f"{counts.get('busy', 0)} busy, {counts.get('no_proxy', 0)} no-proxy, "
                f"{counts.get('failed', 0)} errors, {counts.get('skipped', 0)} skipped. "
                f"Next pass in {PASS_GAP_MIN // 60}-{PASS_GAP_MAX // 60} min."
            )
            gap = random.uniform(PASS_GAP_MIN, PASS_GAP_MAX)
            GLOBAL.update_auditor_state(
                phase="resting", next_pass_at=time.time() + gap,
                next_batch_at=None, current={})
            await asyncio.sleep(gap)

        except Exception as e:
            audit_logger.error(f"Auditor loop error: {e}", exc_info=True)
            await asyncio.sleep(60)


# ──────────────────────────────────────────────
# 26. AUDIT TASK & EXCEPTION HANDLING
# ──────────────────────────────────────────────

# ── 🔥 SESSION AUTHORIZATION CACHE (lightweight optimization) ──
_last_auth_check: TTLCache = TTLCache(maxsize=512, ttl=3600)
AUTH_CHECK_CACHE_SECONDS = 3600  # Skip duplicate checks within 1 hour


async def check_session_authorization(client, phone_display: str = "") -> tuple:
    """
    Lightweight session health check using is_user_authorized().
    
    Returns:
        (True, "authorized")     - Account is healthy/authorized
        (False, "unauthorized")  - Session not authorized
        (False, "revoked")       - Auth key unregistered/revoked
        (False, "timeout")       - Authorization check timed out
        (False, "connection_error") - Network/connection failure
        (False, "unknown")       - Other unexpected error
    """
    try:
        if not client.is_connected():
            return False, "disconnected"

        authorized = await asyncio.wait_for(
            client.is_user_authorized(),
            timeout=10.0
        )

        if authorized:
            if phone_display:
                audit_logger.info(f"[SessionCheck] +{phone_display} authorized")
            return True, "authorized"

        if phone_display:
            audit_logger.info(f"[SessionCheck] +{phone_display} unauthorized")
        return False, "unauthorized"

    except (AuthKeyUnregisteredError, SessionRevokedError):
        if phone_display:
            audit_logger.info(f"[SessionCheck] +{phone_display} revoked")
        return False, "revoked"

    except asyncio.TimeoutError:
        if phone_display:
            audit_logger.info(f"[SessionCheck] +{phone_display} timeout")
        return False, "timeout"

    except (ConnectionError, OSError, ssl.SSLError):
        if phone_display:
            audit_logger.info(f"[SessionCheck] +{phone_display} connection_error")
        return False, "connection_error"

    except Exception as e:
        audit_logger.warning(
            f"[SessionCheck] +{phone_display} Authorization check failed: {e}"
        )
        return False, "unknown"


# Raised when no proxy could be leased for an audit attempt. Treated as a
# skip (never as an account failure): the proxy pool is just cooling down.
class _AuditNoProxy(Exception):
    pass


# Raised when an audit attempt is skipped for a known reason (busy/owned,
# get_me empty/failed, floodwait, invalid session, transient network, ...).
# The message is the human-readable reason shown in the live feed, so a skip
# is never mislabelled as "busy/owned". Like _AuditNoProxy it is never an
# account failure.
class _AuditSkip(Exception):
    pass


async def _promote_authorized_failed(account_doc: dict, client, clean_phone: str) -> None:
    """Authorized session → ACTIVE, including failed/banned/revoked misclassifications.

    `update_session_status` cannot lift a terminal row, so this uses the
    explicit promote path. Permanent-dead keys are never lifted.
    """
    if is_permanent_dead_account(account_doc):
        return
    try:
        session_str = None
        try:
            session_str = client.session.save()
        except Exception:
            session_str = None
        lifted = await db.promote_authorized_account_async(clean_phone, session_str)
        if lifted and account_status_key(account_doc) != AccountStatus.ACTIVE:
            prev = account_status_key(account_doc).upper() or "UNKNOWN"
            audit_logger.info(f"🟢 +{clean_phone} authorized → promoted {prev} → ACTIVE")
            GLOBAL.push_live_event(f"🟢 +{clean_phone} {prev} → ACTIVE (verified)")
    except Exception as e:
        audit_logger.error(f"Promotion failed for +{clean_phone}: {e}")


async def _audit_single_account(account_doc: dict) -> Optional[bool]:
    phone = account_doc.get("phone")
    clean_phone = normalize_phone(str(phone)) if phone else ""

    if not clean_phone or not safe_session_str(account_doc):
        raise _AuditSkip("no session string")

    # Skip accounts that are currently leased/busy (voice/adder/dm).
    # Ownership is tracked by AccountLeaseManager/SessionManager, not DB locks.
    if await account_lease_manager.is_busy(clean_phone):
        audit_logger.debug(f"🔒 Account +{clean_phone} busy (leased). Skipping audit.")
        raise _AuditSkip("busy (leased)")

    # Skip accounts in a login/OTP/2FA reservation or actively leased via
    # SessionManager — the auditor must never overlap an owned session.
    if await session_manager.is_owned(clean_phone):
        audit_logger.debug(f"🔒 Account +{clean_phone} owned (SessionManager). Skipping audit.")
        raise _AuditSkip("owned (SessionManager)")

    # ── 🔥 LIGHT CACHING: Skip if recently checked successfully ──
    now = time.time()
    last_check = _last_auth_check.get(clean_phone, 0.0)
    if (now - last_check) < AUTH_CHECK_CACHE_SECONDS:
        audit_logger.debug(f"[SessionCheck] +{clean_phone} skipped (cached)")
        return True

    reason_failed = None
    is_duplicate = False

    try:
        async with managed_client(
            account_doc, module="auditor", skip_idle_cleanup=True,
        ) as client:
            if not client.is_connected():
                try:
                    await asyncio.wait_for(client.connect(), timeout=15.0)
                except AuthKeyDuplicatedError:
                    raise
                except Exception as conn_err:
                    if is_auth_key_collision(conn_err):
                        reason_failed = "AuthKeyDuplicatedError: Session key already in use"
                        is_duplicate = True
                    elif is_invalid_session_string_error(conn_err):
                        audit_logger.info(
                            f"[SessionCheck] +{clean_phone} invalid session string — skip"
                        )
                        raise _AuditSkip("invalid session string")
                    else:
                        audit_logger.debug(
                            f"[SessionCheck] +{clean_phone} connect failed: {conn_err}"
                        )
                        raise _AuditNoProxy(f"connect failed: {conn_err}")

            if not is_duplicate:
                await _human_jit_pause(
                    CONFIG.get("AUDITOR_JIT_SETTLE", (2, 8)), default=(2.0, 8.0),
                )
                # TAO health_check: get_me() is the source of truth.
                # is_user_authorized() False is NOT dead — live sessions
                # stay ACTIVE. Only explicit auth-dead errors revoke.
                try:
                    me = await asyncio.wait_for(client.get_me(), timeout=10.0)
                except (AuthKeyUnregisteredError, SessionRevokedError,
                        UserDeactivatedError, UserDeactivatedBanError) as e:
                    reason_failed = f"{type(e).__name__}"
                except AuthKeyDuplicatedError:
                    raise
                except Exception as e:
                    if is_auth_key_collision(e):
                        reason_failed = "AuthKeyDuplicatedError: Session key already in use"
                        is_duplicate = True
                    elif is_invalid_session_string_error(e):
                        audit_logger.info(
                            f"[SessionCheck] +{clean_phone} invalid session string — skip"
                        )
                        raise _AuditSkip("invalid session string")
                    else:
                        audit_logger.info(
                            f"[SessionCheck] +{clean_phone} get_me skip: {type(e).__name__}: {e}"
                        )
                        await db.mark_account_checked_async(clean_phone)
                        raise _AuditSkip(f"get_me failed: {type(e).__name__}: {e}")
                else:
                    if me:
                        _last_auth_check[clean_phone] = time.time()
                        await _promote_authorized_failed(
                            account_doc, client, clean_phone)
                        await db.mark_account_checked_async(clean_phone)
                        await _human_jit_pause(
                            CONFIG.get("AUDITOR_JIT_SETTLE", (2, 8)),
                            default=(2.0, 8.0),
                        )
                        audit_logger.info(
                            f"[SessionCheck] +{clean_phone} get_me ok → ACTIVE (JIT disconnect)"
                        )
                        return True
                    audit_logger.info(
                        f"[SessionCheck] +{clean_phone} get_me empty — skip (not dead)"
                    )
                    raise _AuditSkip("get_me empty (not dead)")


    except AuthKeyDuplicatedError as e:
        audit_logger.critical(
            f"🔥 AuthKeyDuplicatedError for +{clean_phone}. "
            f"Session key collision — quarantining account."
        )
        reason_failed = "AuthKeyDuplicatedError: Session key already in use"
        is_duplicate = True
        # Quarantine via SessionManager and DB
        await session_manager.mark_quarantined(
            clean_phone,
            reason="AuthKeyDuplicatedError",
            category=ErrorCategory.AUTH_KEY_DUPLICATED,
        )
        db.set_account_state(clean_phone, AccountStatus.AUTH_KEY_DUPLICATED)

    except _AuditSkip:
        raise
    except SessionAlreadyOwnedError:
        # The account became owned (worker or login reservation) between the
        # pre-checks and the acquire. SessionAlreadyOwnedError is a BUSY/skip
        # condition — it must NEVER escalate into an account failure.
        audit_logger.debug(f"🔒 Account +{clean_phone} owned at acquire time. Skipping audit (busy).")
        raise _AuditSkip("busy (owned at acquire)")

    except (UserDeactivatedError, UserDeactivatedBanError) as e:
        reason_failed = f"Account Terminated: {e}"
    except _AuditNoProxy:
        raise  # No proxy available: skip, never mark the account.
    except ConnectionError as e:
        # managed_client raises "No eligible session" when no proxy could be
        # leased (pool resting) — skip without advancing the check timestamp.
        if "No eligible session" in str(e):
            raise _AuditNoProxy(str(e))
        audit_logger.debug(f"🌐 Transient network error for +{clean_phone}")
        await db.mark_account_checked_async(clean_phone)
        raise _AuditSkip(f"network error: {e}")
    except FloodWaitError as e:
        audit_logger.debug(
            f"⏳ FloodWait {getattr(e, 'seconds', '?')}s for +{clean_phone}; skipping"
        )
        raise _AuditSkip(f"floodwait {getattr(e, 'seconds', '?')}s")
    except ValueError as e:
        if is_invalid_session_string_error(e):
            audit_logger.info(
                f"[SessionCheck] +{clean_phone} invalid session string — skip"
            )
            raise _AuditSkip("invalid session string")
        audit_logger.info(f"[SessionCheck] +{clean_phone} ValueError skip: {e}")
        raise _AuditSkip(f"value error: {e}")
    except (asyncio.TimeoutError, OSError, ssl.SSLError):
        audit_logger.debug(f"🌐 Transient network error for +{clean_phone}")
        await db.mark_account_checked_async(clean_phone)
        raise _AuditSkip("timeout/network error")
    except Exception as e:
        if is_auth_key_collision(e):
            reason_failed = "AuthKeyDuplicatedError: Session key already in use"
            is_duplicate = True
        elif is_invalid_session_string_error(e):
            audit_logger.info(
                f"[SessionCheck] +{clean_phone} invalid session string — skip"
            )
            raise _AuditSkip("invalid session string")
        else:
            result = classify_exception(e)
            if result.is_quarantinable:
                reason_failed = result.reason
            else:
                audit_logger.debug(
                    f"Transient operational error for +{clean_phone}: "
                    f"{result.category.value}: {e}"
                )
                await db.mark_account_checked_async(clean_phone)
                raise _AuditSkip(f"transient: {result.category.value}")

    if reason_failed:
        audit_logger.critical(f"❌ Session +{clean_phone} is dead: {reason_failed}")
        if is_duplicate:
            try:
                await session_manager.mark_quarantined(
                    clean_phone,
                    reason="AuthKeyDuplicatedError",
                    category=ErrorCategory.AUTH_KEY_DUPLICATED,
                )
            except Exception:
                pass
            db.set_account_state(clean_phone, AccountStatus.AUTH_KEY_DUPLICATED)
        else:
            db.mark_account_revoked(clean_phone, reason_failed)
        await db.mark_account_checked_async(clean_phone)

        ist_time = datetime.now(timezone.utc) + timedelta(hours=5, minutes=30)
        now_str = ist_time.strftime("%d-%m-%Y | %H:%M:%S")
        icon = "⚠️" if is_duplicate else "❌"
        alert = (
            f"{icon} **Session Status login removed!\n\n"
            f"• **Phone:** `+{clean_phone}`\n"
            f"• **Detected at:** `{now_str}`\n"
            f"• **Trigger Reason:** `{reason_failed}`\n\n"
            f"⚙️ *System Action: Account isolated from active worker rotation pools.*"
        )
        try:
            async with httpx.AsyncClient(timeout=10, follow_redirects=True) as client:
                response = await client.get(
                    "https://www.bluecoys.com/api/telegram-disconnected",
                    params={"phone_number": clean_phone})
                response.raise_for_status()
        except Exception as e:
            audit_logger.error(f"Failed to notify Bluecoys API: {e}")

        admin_id = CONFIG.get("ADMIN_ID")
        if admin_id:
            try:
                await bot.send_message(int(str(admin_id).strip()), alert)
            except Exception as send_err:
                audit_logger.error(f"Admin notification failed: {send_err}")
        return False

_shutdown_done = False


async def _cancel_tracked_background_tasks() -> None:
    """Cancel GLOBAL.background_tasks (status updaters, web updaters) and await."""
    tasks = [t for t in list(GLOBAL.background_tasks) if not t.done()]
    for t in tasks:
        t.cancel()
    if tasks:
        try:
            await asyncio.gather(*tasks)
        except asyncio.CancelledError:
            pass


async def _run_with_bounded_restarts(
    name: str,
    coro_factory,
    *,
    max_restarts: int = 3,
    base_delay: float = 5.0,
) -> None:
    attempts = 0
    while True:
        try:
            await coro_factory()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            attempts += 1
            audit_logger.error(
                f"{name} background task exited with error: {exc}",
                exc_info=True,
            )
            if attempts > max_restarts:
                audit_logger.critical(
                    f"{name} background task hit the restart limit "
                    f"({max_restarts}); stopping."
                )
                return
            delay = min(base_delay * (2 ** (attempts - 1)), 300.0)
            audit_logger.warning(
                f"{name} background task restarting in {delay}s "
                f"(attempt {attempts}/{max_restarts})."
            )
            await asyncio.sleep(delay)


async def lifespan(app: FastAPI):
    global _shutdown_done
    _shutdown_done = False

    # 0. One-shot, idempotent schema backfill + official API pair seeding.
    #    Legacy accounts keep fp_version=0 and no lang_pack; nothing is re-rolled.
    try:
        await asyncio.to_thread(db.seed_api_pairs)
        await asyncio.to_thread(db.migrate_device_profiles)
    except Exception as e:
        logger.error(f"Device profile migration / API pair seeding failed: {e}")

    # 1. Initialize and start Telethon Bot on Uvicorn's active event loop.
    #    Bot pair comes from the rotating seed pool (no env API_ID/API_HASH).
    #    Only ONE instance may poll the bot token: two polling instances
    #    (local + Render) each receive the same /start update and reply
    #    twice. Render (RENDER=true) therefore defaults to bot-polling
    #    OFF — dashboard/APIs/engines still run, Telegram bot commands are
    #    answered by the local primary instance. Force with
    #    RUN_TELEGRAM_BOT=true/false either way.
    _run_bot_env = os.environ.get("RUN_TELEGRAM_BOT")
    if _run_bot_env is None:
        _run_bot = not os.environ.get("RENDER")
    else:
        _run_bot = _run_bot_env.strip().lower() in ("true", "1", "yes", "on")
    real_bot = None
    if _run_bot:
        logger.info("Starting Telethon Bot on active Uvicorn event loop...")
        _bot_pair = await asyncio.to_thread(db.peek_api_pair)
        if not _bot_pair or not _bot_pair.get("api_id") or not _bot_pair.get("api_hash"):
            raise RuntimeError("No seed API pair available for the suite bot client")
        real_bot = bot.initialize(
            StringSession(), int(_bot_pair["api_id"]), str(_bot_pair["api_hash"]))
        await real_bot.start(bot_token=CONFIG["BOT_TOKEN"])
    else:
        logger.info("Telegram bot polling DISABLED on this instance "
                    "(RUN_TELEGRAM_BOT=false / Render secondary) — dashboard and APIs only, no duplicate /start replies.")

    # 2. Start Proxy Lease Manager and Account Lease Manager
    logger.info("Starting ProxyLeaseManager (Auto-Reaper active)...")
    await proxy_lease_manager.start()
    # Pre-warm the login proxy reserve so the first login never starts cold.
    asyncio.create_task(proxy_lease_manager.ensure_login_reserve())

    logger.info("Starting AccountLeaseManager (Lease Expiration Reaper active)...")
    await account_lease_manager.start()

    # 3. Register background auditor task via the controller (gated by
    #    AUDITOR_ENABLED). Engines fully stop/resume the auditor around
    #    operations through the registered hooks.
    register_auditor_hooks(stop_auditor, start_auditor)
    auditor_task = None
    # start_auditor() already starts auditor AND recovery when those gates
    # are on. Do not create a second recovery task here — that left an
    # orphaned loop that kept running after stop_auditor() and double-swept
    # failed accounts (two "Auto-Recovery Background Engine Started" logs).
    start_auditor()
    auditor_task = _auditor_task
    if should_start_auditor():
        logger.info("AUDITOR: enabled - background audit task started.")
    else:
        logger.info("AUDITOR: disabled (AUDITOR_ENABLED=false) - no audit task, no auditor workers/session acquisition.")
    if should_start_recovery():
        logger.info("AUTO_RECOVERY: enabled - background recovery loop started.")
    else:
        logger.info("AUTO_RECOVERY: disabled (ENABLE_AUTO_RECOVERY=false) - no recovery loop started.")

    logger.info("Service, Telegram Bot, Auditor, Recovery Loops, and ProxyLeaseManager are online!")
    yield

    # Cleanup on server stop - ordered and idempotent (shutdown twice is safe)
    if _shutdown_done:
        logger.info("Shutdown already completed - skipping duplicate shutdown.")
        return
    _shutdown_done = True
    logger.info("Gracefully shutting down Telethon Bot, Background Tasks, and ProxyLeaseManager...")

    # 1) STOP NEW WORK - gracefully halt DM/adder/videochat workers
    try:
        if adder_engine.is_running:
            adder_engine.halt_engine()
    except Exception as exc:
        logger.error(f"Failed to stop adder engine during shutdown: {exc}")
    try:
        if dm_engine.is_running:
            dm_engine.halt_campaign()
    except Exception as exc:
        logger.error(f"Failed to stop DM engine during shutdown: {exc}")
    try:
        if voice_engine.is_running:
            await voice_engine.terminate_voice_cluster()
    except Exception as exc:
        logger.error(f"Failed to stop voice engine during shutdown: {exc}")

    # 2) STOP AUDITOR + RECOVERY, THEN WAIT FOR THE TASKS
    #    (_auditor_task may differ from the startup reference if engines
    #    stopped/resumed it during the session.)
    pending = []
    for task in (auditor_task, _auditor_task, _recovery_task):
        if task is not None:
            task.cancel()
            pending.append(task)
    if pending:
        try:
            await asyncio.gather(*pending)
        except asyncio.CancelledError:
            pass

    # 3) CANCEL tracked background tasks (status updaters, web console tasks)
    await _cancel_tracked_background_tasks()
    shutdown_background_tasks()

    # 4) DISCONNECT ALL SESSION-MANAGED CLIENTS (releases clients + proxy leases)
    await session_manager.disconnect_all()

    # 5) STOP PROXY TESTING + LEASE MANAGERS (after clients released leases)
    try:
        proxy_manager_free.provider.stop_background()
    except Exception as exc:
        logger.error(f"Failed to stop free proxy background testing: {exc}")
    await proxy_lease_manager.stop()
    await account_lease_manager.stop()

    # 6) CLOSE DATABASE
    db.close()

    # 7) DISCONNECT BOT
    if real_bot is not None:
        await real_bot.disconnect()
    logger.info("Shutdown complete.")


app = FastAPI(title="Enterprise Telegram Suite API", lifespan=lifespan)
app.add_middleware(SecurityHeadersMiddleware)
app.add_middleware(SkipSseGZipMiddleware, minimum_size=860)
app.include_router(console_router, prefix="/console")
# The dashboard frontend calls /api/console/...; keep /console/api/console/... for existing tests.
app.include_router(console_router, include_in_schema=False)

# Initialize web_console with db and session_manager references
init_console_db(db)
init_console_session_manager(session_manager)

@app.get("/")
async def root_health_check():
    return {
        "status": "online",
        "service": "Telegram Bot Suite",
        "console": "/console",
        "dashboard": "/dashboard/",
    }

@app.get("/health")
async def health_check():
    return {"status": "healthy"}


@app.post("/api/health-scan")
async def api_health_scan(
    request: Request,
    authorization: Optional[str] = Header(default=None),
    x_api_token: Optional[str] = Header(default=None),
    limit: int = Query(0, ge=0, le=500),
):
    """Trigger Health Scan & Recover Muted (same path as the Telegram button)."""
    _ensure_web_api_token()
    token = str(CONFIG.get("WEB_API_TOKEN") or "").strip()
    provided = ""
    if authorization and authorization.lower().startswith("bearer "):
        provided = authorization[7:].strip()
    elif x_api_token:
        provided = x_api_token.strip()
    if not verify_api_token(provided, token):
        raise HTTPException(status_code=401, detail="Invalid or missing API token")
    return await execute_health_scan(limit=limit or None)

# ──────────────────────────────────────────────
# 28. AUTO-RECOVERY LOOP
# ──────────────────────────────────────────────

async def _recover_failed_accounts(failed_accounts: list) -> int:
    recovered = 0
    semaphore = asyncio.Semaphore(max(1, int(CONFIG.get("HEALTH_SCAN_CONCURRENCY", 10))))
    acc_delay = CONFIG.get("RECOVERY_ACCOUNT_DELAY", (180, 360))

    async def _recover_one(acc) -> bool:
        phone = normalize_phone(str(acc.get("phone", "")))
        session_str = safe_session_str(acc)
        if not session_str:
            return False
        if is_known_invalid_session(acc):
            audit_logger.debug(
                f"RECOVERY_SKIP | +{phone} | known invalid session string"
            )
            return False

        # 1) Never attempt permanently-dead keys (auth_key_duplicated /
        #    deactivated / invalid). Failed/banned/restricted are recoverable.
        db_status = account_status_key(acc)
        if db_status in PERMANENT_DEAD_STATUSES:
            audit_logger.debug(
                f"RECOVERY_SKIP | +{phone} | permanent-dead status={db_status}"
            )
            return False
        if spam_cooldown_active(acc):
            audit_logger.debug(
                f"RECOVERY_SKIP | +{phone} | SpamBot cooldown until {acc.get('spam_until')}"
            )
            return False
        # 2) Never operate on an account currently owned by another worker
        #    (DM/adder/scraper/videochat).
        if await account_lease_manager.is_busy(phone):
            audit_logger.debug(
                f"RECOVERY_SKIP | +{phone} | account is busy/owned by a worker"
            )
            return False
        # 3) Never operate on an account in a login/OTP/2FA reservation or
        #    otherwise actively leased through SessionManager.
        if await session_manager.is_owned(phone):
            audit_logger.debug(
                f"RECOVERY_SKIP | +{phone} | login/active reservation in progress"
            )
            return False
        try:
            async with semaphore:
                # Human pacing between account recovery attempts.
                await asyncio.sleep(random.uniform(float(acc_delay[0]), float(acc_delay[1])))
                async with managed_client(
                    acc, module="recovery", skip_idle_cleanup=True,
                ) as client:
                    if not client.is_connected():
                        await asyncio.wait_for(client.connect(), timeout=15.0)
                    await _human_jit_pause(
                        CONFIG.get("AUDITOR_JIT_SETTLE", (2, 8)), default=(2.0, 8.0),
                    )
                    outcome = await apply_tao_health_and_spam(client, phone)
                    if outcome == "dead":
                        audit_logger.debug(
                            f"RECOVERY_SKIP | +{phone} | auth-dead during recovery"
                        )
                        return False
                    if outcome == "empty":
                        audit_logger.debug(
                            f"RECOVERY_SKIP | +{phone} | get_me empty"
                        )
                        return False
                    if outcome == "muted":
                        audit_logger.debug(
                            f"RECOVERY_SKIP | +{phone} | SpamBot limited "
                            f"parked {int(SPAM_RECHECK_HOURS)}h (session still ACTIVE)"
                        )
                        return False
                    if outcome == "unknown":
                        audit_logger.info(
                            f"🟢 +{phone} live · SpamBot unknown (not guessed)"
                        )
                        return True
                    audit_logger.info(f"🟢 Recovered +{phone} (free as a bird).")
                    return True
        except SessionAlreadyOwnedError:
            # Acquire race: account became owned by a worker or login.
            # Skip - never escalate into an account failure.
            audit_logger.debug(
                f"RECOVERY_SKIP | +{phone} | owned at acquire time (busy)"
            )
        except Exception as e:
            audit_logger.error(f"Auto-recovery failed for {phone}: {e}")
        return False

    results = await asyncio.gather(*(_recover_one(acc) for acc in failed_accounts))
    recovered = sum(1 for ok in results if ok)
    return recovered


async def auto_health_recovery_loop() -> None:
    """Auto-recovery engine: re-checks and recovers muted accounts with
    human-paced delays (3-6 min per account + micro-jitter)."""
    await asyncio.sleep(max(60, int(CONFIG.get("RECOVERY_INITIAL_DELAY", 600))))
    audit_logger.info("🏥 Auto-Recovery Background Engine Started.")

    sweep_interval = max(3600, int(CONFIG.get("RECOVERY_INTERVAL", 21600)))
    GLOBAL.update_recovery_state(phase="idle", next_sweep_in=sweep_interval)

    while True:
        if not await GLOBAL.is_health_check_active() or adder_engine.is_running or dm_engine.is_running or voice_engine.is_running:
            await asyncio.sleep(60)
            continue

        try:
            restore_stats = await db.unquarantine_recoverable_sessions_async()
            all_accounts = await db.get_all_accounts_raw()
            failed_accounts = [
                acc for acc in all_accounts if is_recoverable_health_account(acc)
            ]
            spam_due = [
                acc for acc in all_accounts
                if account_status_key(acc) == AccountStatus.ACTIVE
                and needs_spam_recheck(acc)
            ]
            seen = set()
            sweep_targets = []
            for acc in failed_accounts + spam_due:
                key = normalize_phone(str(acc.get("phone", "")))
                if not key or key in seen:
                    continue
                seen.add(key)
                sweep_targets.append(acc)
            failed_accounts = sweep_targets

            if failed_accounts:
                audit_logger.info(
                    f"🏥 Recovery sweep starting: {len(failed_accounts)} failed/muted accounts "
                    f"(restored {restore_stats.get('restored', 0)} wrongly-killed), "
                    f"human-paced {CONFIG.get('RECOVERY_ACCOUNT_DELAY', (180, 360))[0]}-"
                    f"{CONFIG.get('RECOVERY_ACCOUNT_DELAY', (180, 360))[1]}s per account."
                )
                GLOBAL.update_recovery_state(phase="sweeping", total=len(failed_accounts))
                recovered = await _recover_failed_accounts(failed_accounts)
                GLOBAL.update_recovery_state(
                    phase="idle", last_recovered=recovered, next_sweep_in=sweep_interval)
                if recovered:
                    audit_logger.info(f"Auto-recovery pass recovered {recovered} accounts.")

        except Exception as e:
            GLOBAL.update_recovery_state(phase="idle", next_sweep_in=sweep_interval)
            audit_logger.error(f"Recovery loop error: {e}")

        await asyncio.sleep(sweep_interval)



class _AuthBotAdapter:
    def __init__(self):
        self._lock = asyncio.Lock()
        self.sessions: Dict[str, TelegramClient] = {}
        self.pending_codes: Dict[str, dict] = {}

    def create_user_client(self, phone: str):
        clean_phone = normalize_phone(phone)
        existing = db.get_session_by_phone(clean_phone) or {}
        if not existing:
            raise ValueError(f"No existing account record for {phone}. Use /login to create one.")
        device = resolve_account_device(existing)
        return session_manager.create_client(
            session_str=StringSession().save(),
            profile=device,
            proxy=None,
        )

    def save_account_metadata(self, phone: str):
        clean_phone = normalize_phone(phone)
        client = self.sessions.get(clean_phone)
        if not client:
            return
        existing = db.get_session_by_phone(clean_phone) or {}
        db.save_authorized_session(
            clean_phone,
            client.session.save(),
            AccountStatus.ACTIVE,
            resolve_account_device(existing),
            two_fa_password=None,
        )

    def save_twofa_password(self, phone: str, password: str):
        clean_phone = normalize_phone(phone)
        existing = db.get_session_by_phone(clean_phone) or {}
        db.save_authorized_session(
            clean_phone,
            existing.get("session_string") or existing.get("session") or StringSession().save(),
            AccountStatus.ACTIVE,
            resolve_account_device(existing),
            two_fa_password=password,
        )


auth_bot = _AuthBotAdapter()


class LoginReq(BaseModel):
    phone: str

class VerifyReq(BaseModel):
    phone: str
    code: str

class Verify2FAReq(BaseModel):
    phone: str
    password: str

class BulkLoginReq(BaseModel):
    phones: list[str]


def _api_error(status_code: int, error: str, detail: Optional[str] = None):
    """Spec-shaped error body: {"error": ..., "detail": ...} (cb-football web app contract)."""
    return JSONResponse(status_code=status_code, content={"error": error, "detail": detail or error})


@app.post("/login")
async def api_login(req: LoginReq):
    phone = req.phone
    phone_key = normalize_phone(phone)
    login_owner = f"login:{phone_key}"
    client = None

    # Already logged in via this service (spec: status="already_logged_in").
    async with auth_bot._lock:
        existing_client = auth_bot.sessions.get(phone_key)
    if existing_client is not None:
        try:
            if await existing_client.is_user_authorized():
                return {"status": "already_logged_in", "phone": phone}
        except Exception:
            pass

    try:
        login_result = await shared_login_process(phone, login_owner)
        client = login_result["client"]
        code_hash = login_result["code_hash"]

        async with auth_bot._lock:
            auth_bot.pending_codes[phone_key] = {
                "client": client,
                "phone_code_hash": code_hash,
                "timeout": 120,
            }

        return {
            "status": "code_sent",
            "phone": phone,
            "message": "OTP successfully sent to device. Use /verify to confirm code."
        }

    except FloodWaitError as e:
        if client:
            try:
                await client.disconnect()
            except:
                pass
        return _api_error(429, "Rate limited", f"Wait {e.seconds}s")
    except asyncio.TimeoutError:
        if client:
            try:
                await client.disconnect()
            except:
                pass
        return _api_error(408, "Request timeout", "Could not connect to Telegram or send code")
    except HTTPException as e:
        if client:
            try:
                await client.disconnect()
            except:
                pass
        return _api_error(e.status_code, str(e.detail))
    except Exception as e:
        if client:
            try:
                await client.disconnect()
            except:
                pass
        return _api_error(400, str(e) or "Login failed", str(e) or "Login failed")


@app.post("/verify")
async def api_verify(req: VerifyReq):
    phone, code = req.phone, req.code
    phone_key = normalize_phone(phone)

    async with auth_bot._lock:
        if phone_key not in auth_bot.pending_codes:
            return _api_error(400, "No pending login for this number", "Call /login first.")
        pending = auth_bot.pending_codes[phone_key]
        client = pending["client"]

    try:
        await client.sign_in(phone=phone, code=code, phone_code_hash=pending["phone_code_hash"])
        async with auth_bot._lock:
            auth_bot.sessions[phone_key] = client
            del auth_bot.pending_codes[phone_key]
        auth_bot.save_account_metadata(phone_key)

        me = await client.get_me()
        return {"status": "ok", "phone": phone, "name": f"{me.first_name} {me.last_name or ''}".strip(), "username": me.username, "id": me.id}

    except SessionPasswordNeededError:
        return {"status": "2fa_required", "phone": phone}
    except (PhoneCodeInvalidError, PhoneCodeExpiredError) as e:
        return _api_error(400, "Invalid OTP code", "The code you entered is incorrect")
    except Exception as e:
        return _api_error(500, "Verification failed", str(e))


@app.post("/verify_2fa")
async def api_verify_2fa(req: Verify2FAReq):
    phone = req.phone
    phone_key = normalize_phone(phone)

    async with auth_bot._lock:
        if phone_key not in auth_bot.pending_codes:
            return _api_error(400, "No pending login for this number", "Call /login first.")
        client = auth_bot.pending_codes[phone_key]["client"]
    try:
        await client.sign_in(password=req.password)
        async with auth_bot._lock:
            auth_bot.sessions[phone_key] = client
            del auth_bot.pending_codes[phone_key]
        auth_bot.save_account_metadata(phone_key)
        auth_bot.save_twofa_password(phone_key, req.password)

        me = await client.get_me()
        return {"status": "ok", "phone": phone, "name": f"{me.first_name} {me.last_name or ''}".strip(), "username": me.username, "id": me.id}

    except PasswordHashInvalidError as e:
        return _api_error(400, "Incorrect password", "The 2FA password you entered is wrong")
    except Exception as e:
        return _api_error(500, "Verification failed", str(e))


@app.get("/sessions")
async def api_sessions():
    async with auth_bot._lock:
        return {
            "active": list(auth_bot.sessions.keys()),
            "pending": list(auth_bot.pending_codes.keys()),
        }


@app.get(
    "/otp/{phone}",
    summary="Fetch OTP messages",
    description=(
        "Returns recent messages from Telegram's OTP sender (777000) for the given phone number. "
        "Use `since_seconds` to restrict to messages received in the last N seconds (default 300 = last 5 min). "
        "Use `limit` to control how many messages to return (default 5)."
    ),
)
async def get_otp(
    phone: str,
    limit: int = 5,
    since_seconds: int = 300,
):
    phone_key = normalize_phone(phone)
    async with auth_bot._lock:
        if phone_key not in auth_bot.sessions:
            raise HTTPException(404, "No active session for this number. Login first via /login.")
        client = auth_bot.sessions[phone_key]
    try:
        cutoff = datetime.now(timezone.utc) - timedelta(seconds=since_seconds)
        messages = await client.get_messages(777000, limit=limit)
        results = []
        for msg in messages:
            if msg.date < cutoff:
                continue
            ist = msg.date + timedelta(hours=5, minutes=30)
            results.append({
                "id": msg.id,
                "text": msg.message,
                "received_at_ist": ist.strftime("%d-%m-%Y %H:%M:%S"),
                "received_at_utc": msg.date.strftime("%d-%m-%Y %H:%M:%S"),
            })
        return {"phone": phone, "count": len(results), "messages": results}
    except Exception as e:
        raise HTTPException(500, str(e))


@app.get("/session/{phone}")
async def api_check(phone: str):
    phone_key = normalize_phone(phone)
    async with auth_bot._lock:
        if phone_key in auth_bot.sessions:
            try:
                me = await auth_bot.sessions[phone_key].get_me()
                return {"status": "active", "name": f"{me.first_name} {me.last_name or ''}".strip(), "username": me.username}
            except Exception:
                return {"status": "expired"}
        if phone_key in auth_bot.pending_codes:
            return {"status": "pending_otp"}
    # Spec contract: unknown numbers are a 200 {"status": "not_found"}, not a 404.
    return {"status": "not_found", "phone": phone}


@app.delete("/session/{phone}")
async def api_logout(phone: str):
    phone_key = normalize_phone(phone)
    async with auth_bot._lock:
        if phone_key in auth_bot.sessions:
            try:
                await auth_bot.sessions[phone_key].log_out()
            except Exception:
                pass
            try:
                await auth_bot.sessions[phone_key].disconnect()
            except Exception:
                pass
            del auth_bot.sessions[phone_key]
            return {"status": "logged_out"}
        if phone_key in auth_bot.pending_codes:
            try:
                await auth_bot.pending_codes[phone_key]["client"].disconnect()
            except Exception:
                pass
            del auth_bot.pending_codes[phone_key]
            return {"status": "cancelled"}
    return _api_error(404, "No session found")


@app.post("/bulk_login")
async def api_bulk_login(req: BulkLoginReq):
    results = {"sent": [], "already": [], "failed": {}}
    for phone in req.phones:
        try:
            phone_key = normalize_phone(phone)
            async with auth_bot._lock:
                if phone_key in auth_bot.sessions:
                    results["already"].append(phone)
                    continue

            client = auth_bot.create_user_client(phone_key)
            await client.connect()
            if await client.is_user_authorized():
                async with auth_bot._lock:
                    auth_bot.sessions[phone_key] = client
                results["already"].append(phone)
                continue
            sent = await client.send_code_request(phone)
            async with auth_bot._lock:
                auth_bot.pending_codes[phone_key] = {"client": client, "phone_code_hash": sent.phone_code_hash, "timeout": sent.timeout}
            results["sent"].append(phone)
            await asyncio.sleep(3)
        except Exception as e:
            results["failed"][phone] = str(e)
    return results


# === File Browser ===
BASE_DIR = Path(__file__).resolve().parent
WEB_VIEW_DIR = BASE_DIR / "frontend" / "dist"


def _dir_listing(directory: Path, url_path: str) -> HTMLResponse:
    entries = sorted(directory.iterdir(), key=lambda p: (p.is_file(), p.name.lower()))
    rows = ""
    if url_path.strip("/"):
        parent = "/" + "/".join(url_path.strip("/").split("/")[:-1])
        rows += f'<tr><td><a href="/files{parent}">.. (up)</a></td><td></td></tr>'
    for entry in entries:
        entry_url = f"/files/{url_path.strip('/')}/{entry.name}".replace("//", "/")
        size = f"{entry.stat().st_size:,} B" if entry.is_file() else "—"
        icon = "📄" if entry.is_file() else "📁"
        rows += f'<tr><td><a href="{entry_url}">{icon} {entry.name}</a></td><td>{size}</td></tr>'
    html = f"""<!DOCTYPE html>
<html><head><title>/{url_path}</title>
<style>body{{font-family:monospace;padding:20px}}table{{border-collapse:collapse;width:100%}}
td{{padding:6px 12px;border-bottom:1px solid #eee}}a{{text-decoration:none;color:#0066cc}}a:hover{{text-decoration:underline}}</style>
</head><body>
<h2>/{url_path}</h2><hr>
<table><tr><th align=left>Name</th><th align=left>Size</th></tr>{rows}</table>
</body></html>"""
    return HTMLResponse(html)


@app.get("/files", response_class=HTMLResponse)
@app.get("/files/{file_path:path}")
async def browse(file_path: str = ""):
    target = (BASE_DIR / file_path).resolve()
    base_resolved = BASE_DIR.resolve()

    # Strict path validation to prevent directory traversal and symlink attacks
    try:
        target.relative_to(base_resolved)
    except ValueError:
        raise HTTPException(403, "Access denied")

    if not target.exists():
        raise HTTPException(404, "Not found")
    if target.is_dir():
        return _dir_listing(target, file_path)
    return FileResponse(target, filename=target.name)


@app.get("/web-config.js", include_in_schema=False)
@app.get("/dashboard/config.js", include_in_schema=False)
async def dashboard_config_js():
    """Give the same-origin dashboard the process token so account APIs succeed."""
    token = _ensure_web_api_token()
    return Response(
        f"window.__WEB_API_TOKEN__={json.dumps(token)};",
        media_type="application/javascript",
        headers={"Cache-Control": "no-store"},
    )

class _NoCacheStaticFiles(StaticFiles):
    def file_response(self, *args, **kwargs):
        response = super().file_response(*args, **kwargs)
        response.headers["Cache-Control"] = "no-store, max-age=0"
        response.headers["Pragma"] = "no-cache"
        return response


# Serve the Vite dashboard from frontend/dist at /dashboard/.
# Mount last so it cannot shadow API routes.
if WEB_VIEW_DIR.is_dir():
    app.mount("/dashboard", _NoCacheStaticFiles(directory=str(WEB_VIEW_DIR), html=True), name="dashboard")
else:
    logger.warning("frontend/dist is missing — run npm run build in frontend/, or /dashboard will 404")

# ──────────────────────────────────────────────
# 29. SERVER LAUNCHER (MUST BE AT THE VERY END)
# ──────────────────────────────────────────────
def _pids_listening_on(port: int) -> list:
    """Return PIDs whose *local* socket is LISTENING on ``port``."""
    pids = []
    suffix = f":{port}"
    try:
        out = subprocess.check_output(["netstat", "-ano"], text=True, errors="replace")
    except Exception:
        return pids
    for line in out.splitlines():
        parts = line.split()
        if len(parts) < 5 or parts[-2].upper() != "LISTENING":
            continue
        local_addr = parts[1]
        if not (local_addr.endswith(suffix) or local_addr.endswith("]" + suffix)):
            continue
        if parts[-1].isdigit():
            pids.append(int(parts[-1]))
    return list(dict.fromkeys(pids))


def _process_image_name(pid: int) -> str:
    try:
        out = subprocess.check_output(
            ["tasklist", "/FI", f"PID eq {pid}", "/FO", "CSV", "/NH"],
            text=True,
            errors="replace",
        )
        return out.split(",")[0].strip().strip('"').lower()
    except Exception:
        return ""


def _claim_port(port: int) -> None:
    """Stop a leftover python listener on PORT so this `python main_bot.py` can bind."""
    me = os.getpid()
    for pid in _pids_listening_on(port):
        if pid == me:
            continue
        name = _process_image_name(pid)
        if name and "python" not in name and "uvicorn" not in name:
            logger.error("Port %s is held by %s (pid %s); not reclaiming.", port, name, pid)
            continue
        logger.info("Port %s is in use by pid %s — stopping it so this process can serve the dashboard.", port, pid)
        subprocess.run(["taskkill", "/PID", str(pid), "/F"], capture_output=True, text=True)
        time.sleep(1.5)


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 10000))
    _ensure_web_api_token()
    probe = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        probe.bind(("0.0.0.0", port))
    except OSError:
        probe.close()
        probe = None
        _claim_port(port)
        probe = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            probe.bind(("0.0.0.0", port))
        except OSError:
            logger.error(f"Port {port} is still in use after reclaim. Choose another PORT.")
            sys.exit(1)
    finally:
        if probe is not None:
            probe.close()
    logger.info(f"🌐 Binding Web Service to host 0.0.0.0 on port {port}...")
    uvicorn.run(
        app,
        host="0.0.0.0",
        port=port,
        log_level="warning",
        access_log=False,
        workers=1
    )
