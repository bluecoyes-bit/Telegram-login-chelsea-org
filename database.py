#!/usr/bin/env python3
"""
Filename: database.py
"""

import time
import re
import os
import pickle
import random
import pathlib
import json
import logging
import asyncio
import hashlib
import threading
import functools
import importlib
from functools import partial
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Set, Generator, Union, Collection, Tuple
from collections import OrderedDict

from pymongo import MongoClient, UpdateOne, ASCENDING, DESCENDING, DeleteMany
from pymongo.errors import (
    BulkWriteError, AutoReconnect, ServerSelectionTimeoutError,
    ConnectionFailure, NetworkTimeout, OperationFailure, DuplicateKeyError,
    InvalidOperation,
)

from pymongo.read_preferences import ReadPreference
from pymongo.write_concern import WriteConcern

from config import CONFIG, MONGODB_SETTINGS, MONGO_CFG, FARM_SALT, profile_for, CATALOG_VERSION

logger = logging.getLogger("SuiteDatabase")

# ────────────────────────────────────────────────────────────────
# CONSTANTS
# ────────────────────────────────────────────────────────────────
BULK_BATCH_SIZE = 500          # Documents per bulk_write
CURSOR_BATCH_SIZE = 200        # Documents fetched per cursor batch
LOCK_TTL_SECONDS = 7200         # Auto-expire locks after 5 min
CACHE_TTL_SECONDS = 30         # Status bar / stats cache
SUITE_SNAPSHOT_TTL_SECONDS = 15
MAX_PROJECTION_FIELDS = {      # Always fetch only what's needed
    "phone": 1, "status": 1, "session": 1, "session_string": 1,
    "device_model": 1, "system_version": 1, "app_version": 1,
    "api_id": 1, "api_hash": 1, "platform": 1, "lang_pack": 1,
    "lang_code": 1, "system_lang_code": 1, "tz_offset": 1, "fp_version": 1,
    "device_metadata": 1,
    "last_updated": 1, "last_checked_time": 1, "timestamp": 1,
    "authenticated_at": 1, "first_name": 1, "username": 1,
    "account_sequence_index": 1, "dc_id": 1, "is_restricted": 1,
    "2fa_password": 1, "revocation_reason": 1, "last_error": 1,
    "proxy": 1, "proxy_updated_at": 1,
    "spam_until": 1,
    "adder_rest_until": 1,
    "dmsender_rest_until": 1,
    "adder_rest_note": 1,
    "dmsender_rest_note": 1,
    "job_lock": 1, "ops": 1,
    "cohort": 1, "api_pair_id": 1, "platform": 1, "lang_pack": 1,
}
# Dashboard counts/list views do not need the (large) session strings.
# Fetching them on every poll multiplied Mongo/network traffic by the
# number of accounts even though the UI only displays a truncated preview.
SUITE_SNAPSHOT_PROJECTION_FIELDS = {
    k: v for k, v in MAX_PROJECTION_FIELDS.items()
    if k not in {"session", "session_string", "2fa_password"}
}

MODULE_REST_FIELDS = {
    "adder": "adder_rest_until",
    "dmsender": "dmsender_rest_until",
}
MODULE_REST_NOTES = {
    "adder": "adder_rest_note",
    "dmsender": "dmsender_rest_note",
}

# Official seed API pairs: (platform, api_id, api_hash, daily_cap).
# Single source of truth — seeded into `api_pairs` by seed_api_pairs() and
# used as the no-env fallback everywhere (CONFIG API_ID/API_HASH are gone;
# logins rotate through these via allocate_api_pair()).
SEED_API_PAIRS = (
    ("android", 6,      "eb06d4abfb49dc3eeb1aeb98ae0f581e", 400),
    ("android", 21724,  "3e0cb5efcd52300aec5994fdfc5bdc16", 150),
    ("desktop", 2040,   "b18441a1ff607e10a989891a5462e627", 400),
    ("desktop", 21724,  "3e0cb5efcd52300aec5994fdfc5bdc16", 150),
    ("ios",     6,      "eb06d4abfb49dc3eeb1aeb98ae0f581e", 400),
    ("macos",   2040,   "b18441a1ff607e10a989891a5462e627", 400),
)

# api_ids empirically invalid (bot-token import test, 2026-12-10): 17349 has
# no valid hash pairing and was dropped from the seed pool. Accounts/docs
# still pinned to it must be treated as pair-less (allocate + repin).
BAD_SEED_API_IDS = frozenset({17349})


def seed_pair_for(platform: Optional[str] = None) -> Tuple[int, str]:
    """(api_id, api_hash) of the first seed pair for `platform` (or overall)."""
    for plat, api_id, api_hash, _cap in SEED_API_PAIRS:
        if platform is None or plat == platform:
            return (api_id, api_hash)
    first = SEED_API_PAIRS[0]
    return (first[1], first[2])

# Canonical terminal statuses (PATCH #9): a terminal account is never
# reactivated by an ordinary worker transition (campaigns / adder / DM).
TERMINAL_DB_STATUSES = frozenset({
    "revoked", "banned", "deactivated", "invalid",
    "auth_key_duplicated", "permanently_failed", "quarantined",
})

# SpamBot / health-scan pool. `banned` is also terminal for campaigns, but
# the console lumps it into "Failed / Spam Muted (Recoverable)" — health
# scan and restore must see those accounts, not report an empty failed set.
RECOVERABLE_HEALTH_STATUSES = frozenset({
    "failed", "restricted", "banned",
})

# Wrongly-killed / misclassified terminals that can be restored if a
# session string (live or backup) still exists.
RESTORABLE_TERMINAL_STATUSES = frozenset({
    "banned", "revoked", "quarantined", "permanently_failed",
})

# Session key itself is unusable — never auto-restore or promote.
PERMANENT_DEAD_STATUSES = frozenset({
    "auth_key_duplicated", "deactivated", "invalid",
})

# Auditor is session-liveness only (TAO health_check). Failed/spam-muted
# accounts are rechecked by SpamBot after spam_until, not mass-revoked here.
AUDITOR_POOL_STATUSES = frozenset({
    "active",
})

# Prose that must never be stored in session / session_string.
# Telethon StringSession is base64-ish with no spaces; a 100-char
# "Account terminated: you're banned from sending..." wipe was caused
# by passing classify_exception().reason as the session_str positional arg.
_SESSION_REASON_MARKERS = (
    "account terminated",
    "banned from sending",
    "banned at runtime",
    "not a valid string",
    "session unauthorized",
    "authorization key",
    "caused by invoke",
    "the channel specified is private",
)


def is_usable_session_key(value: Any) -> bool:
    """True when `value` looks like a session token, not an error/reason string."""
    text = str(value or "").strip()
    if not text or text.lower() in ("none", "null", "nil"):
        return False
    if " " in text:
        return False
    low = text.lower()
    return not any(m in low for m in _SESSION_REASON_MARKERS)


def scraper_username_safe(raw: Any) -> str:
    """Usable @username or "" — safe without importing adder (circular)."""
    u = str(raw or "").strip().lstrip("@").strip()
    return u if u and u.lower() not in ("none", "null") and any(c.isalpha() for c in u) else ""


def _norm_phone(raw: Any) -> str:
    """Digits-only phone key for dedupe ('' when no digits)."""
    return "".join(c for c in str(raw or "") if c.isdigit())


def _until_is_future(until: Any, now: Optional[datetime] = None) -> bool:
    if not until:
        return False
    now = now or datetime.now(timezone.utc)
    if isinstance(until, datetime):
        if until.tzinfo is None:
            until = until.replace(tzinfo=timezone.utc)
        if now.tzinfo is None:
            now = now.replace(tzinfo=timezone.utc)
        return until > now
    return False


def is_spam_park_active(doc: Any, now: Optional[datetime] = None) -> bool:
    """True while TAO/SpamBot spam_until is still in the future."""
    until = doc.get("spam_until") if isinstance(doc, dict) else None
    return _until_is_future(until, now)


def is_module_rest_active(doc: Any, module: str, now: Optional[datetime] = None) -> bool:
    """True while this module's 24h operation rest is still in the future.

    Adder rest and DM rest are independent. SpamBot spam_until is separate.
    """
    field = MODULE_REST_FIELDS.get(str(module or "").strip().lower())
    if not field or not isinstance(doc, dict):
        return False
    return _until_is_future(doc.get(field), now)

# Members already in the target stay in scraped_members for history, but
# must not re-enter a new add campaign. invalid_identity is a skip for one
# run (no @username / bad id) — it must not bury the scrape pool forever.
ADDITION_DONE_OUTCOMES = frozenset({
    "success_added",
    "already_member",
})


# Finite socket timeout for Mongo I/O (PATCH #9). PyMongo defaults to an
# infinite socket timeout; a stalled server must never hang the process.
DATABASE_SOCKET_TIMEOUT_MS = int(
    os.environ.get("MONGO_SOCKET_TIMEOUT_MS", "20000")
)

# Redaction sentinel for stored OTP message bodies (PATCH #9).
OTP_MESSAGE_MASK = "*** [message masked per OTP security policy] ***"


# ────────────────────────────────────────────────────────────────
# PERFORMANCE: LRU CACHE DECORATOR for frequently accessed data
# ────────────────────────────────────────────────────────────────
class TTLCache:

    def __init__(self, maxsize: int = 128, ttl: float = 30.0):
        self._maxsize = maxsize
        self._ttl = ttl
        self._cache: OrderedDict = OrderedDict()
        self._timestamps: Dict[str, float] = {}
        self._lock = threading.RLock()

    def get(self, key: str) -> Optional[Any]:
        now = time.monotonic()
        with self._lock:
            if key not in self._cache:
                return None
            timestamp = self._timestamps.get(key, 0.0)
            if now - timestamp > self._ttl:
                self._cache.pop(key, None)
                self._timestamps.pop(key, None)
                return None
            self._cache.move_to_end(key)
            return self._cache[key]

    def set(self, key: str, value: Any) -> None:
        now = time.monotonic()
        with self._lock:
            if key in self._cache:
                self._cache.move_to_end(key)
            self._cache[key] = value
            self._timestamps[key] = now
            while len(self._cache) > self._maxsize:
                oldest, _ = self._cache.popitem(last=False)
                self._timestamps.pop(oldest, None)

    def invalidate(self, key: Optional[str] = None) -> None:
        with self._lock:
            if key is None:
                self._cache.clear()
                self._timestamps.clear()
                return
            self._cache.pop(key, None)
            self._timestamps.pop(key, None)

    def invalidate_pattern(self, pattern: str) -> None:
        """Invalidate all keys matching a prefix pattern."""
        with self._lock:
            keys_to_remove = [k for k in self._cache if k.startswith(pattern)]
            for k in keys_to_remove:
                self._cache.pop(k, None)
                self._timestamps.pop(k, None)

    def size(self) -> int:
        """Number of live entries (including soft-expired-but-uncleaned)."""
        with self._lock:
            return len(self._cache)

    def cleanup(self) -> None:
        """Purge all soft-expired entries."""
        now = time.monotonic()
        with self._lock:
            expired = [
                k for k in self._cache
                if now - self._timestamps.get(k, 0.0) > self._ttl
            ]
            for k in expired:
                self._cache.pop(k, None)
                self._timestamps.pop(k, None)


def cached(ttl: int = 30, maxsize: int = 128):
    """Decorator: caches method results with TTL. Only for sync methods."""
    def decorator(func):
        cache = TTLCache(maxsize=maxsize, ttl=ttl)
        @functools.wraps(func)
        def wrapper(self, *args, **kwargs):
            key = f"{func.__name__}:{hashlib.md5(str(args).encode()).hexdigest()}:{hashlib.md5(str(kwargs).encode()).hexdigest()}"
            result = cache.get(key)
            if result is not None:
                return result
            result = func(self, *args, **kwargs)
            cache.set(key, result)
            return result
        wrapper._cache = cache
        return wrapper
    return decorator


# ────────────────────────────────────────────────────────────────
# CORE DATABASE CLASS
# ────────────────────────────────────────────────────────────────

class SuiteDatabase:
    
    def __init__(self):
        # ── In-memory lock registry (TTL-expiring, async-safe) ──
        self._active_task_locks: Dict[str, float] = {}  # phone -> expiry timestamp
        self._async_lock = asyncio.Lock()
        self._lock_cleanup_interval: float = 60.0
        self._last_lock_cleanup: float = time.time()

        # ── Lifecycle guard (PATCH #9): closed DB fails predictably ──
        self._closed: bool = False

        # ── In-memory caches (bounded, TTL) ──
        self._stats_cache = TTLCache(maxsize=32, ttl=CONFIG.get("STATUS_BAR_CACHE_TTL", 30))
        self._session_cache = TTLCache(maxsize=512, ttl=60)  # Active sessions cache
        self._suite_snapshot_cache = TTLCache(maxsize=4, ttl=SUITE_SNAPSHOT_TTL_SECONDS)

        # ── Connection failure backoff ──
        self._connection_retry_count: int = 0
        self._max_retries: int = 3
        # Serializes (re)initialization: concurrent reconnect attempts from
        # executor threads must not close each other's fresh clients.
        self._mongo_init_lock = threading.RLock()

        # ── Initialize MongoDB connection ──
        self._init_mongo()

        logger.info(
            f"✅ SuiteDatabase initialized. "
            f"Pool: {MONGO_CFG.max_pool_size} connections, "
            f"Cache: 512 sessions / 32 stats entries"
        )
        
    
    # ────────────────────────────────────────────────────────────
    # 1. MONGODB CONNECTION MANAGEMENT
    # ────────────────────────────────────────────────────────────
    
    @staticmethod
    def _close_client_later(client, delay: float = 30.0) -> None:
        """Close a replaced MongoClient after a grace window so in-flight
        operations holding the old collections finish instead of dying
        with 'Cannot use MongoClient after close'."""
        def _do_close():
            try:
                client.close()
            except Exception:
                pass
        try:
            timer = threading.Timer(delay, _do_close)
            timer.daemon = True
            timer.start()
        except Exception:
            pass

    def _init_mongo(self) -> None:
        """Serialized (re)initialization entry point (RLock: retry recursion ok)."""
        with self._mongo_init_lock:
            self._init_mongo_locked()

    def _init_mongo_locked(self) -> None:
        """Initialize (or reinitialize) MongoDB connection with production pooling."""
        mongo_kwargs = dict(MONGODB_SETTINGS["MONGO_KWARGS"])
        
        # Override with explicit pool settings from MONGO_CFG
        mongo_kwargs.update({
            "maxPoolSize": MONGO_CFG.max_pool_size,
            "minPoolSize": MONGO_CFG.min_pool_size,
            "maxIdleTimeMS": MONGO_CFG.max_idle_time_ms,
            "waitQueueTimeoutMS": MONGO_CFG.wait_queue_timeout_ms,
            "connectTimeoutMS": MONGO_CFG.connect_timeout_ms,
            "serverSelectionTimeoutMS": MONGO_CFG.server_selection_timeout_ms,
            "retryWrites": MONGO_CFG.retry_writes,
            "retryReads": MONGO_CFG.retry_reads,
            "compressors": MONGO_CFG.compressors,
            "zlibCompressionLevel": MONGO_CFG.zlib_compression_level,
        })

        # Finite socket timeout: never wait forever on a stalled server.
        mongo_kwargs.setdefault("socketTimeoutMS", DATABASE_SOCKET_TIMEOUT_MS)

        
        try:
            if hasattr(self, 'client') and self.client:
                # Deferred close: other threads may still hold collections
                # bound to this client; closing now breaks them mid-flight.
                self._close_client_later(self.client)

            self.client = MongoClient(
                MONGODB_SETTINGS["MONGO_URI"],
                **mongo_kwargs
            )
            
            # DB 1: Strict Single Source Database
            self.src_db = self.client[MONGODB_SETTINGS["SOURCE_DB_NAME"]]
            
            # 100% Unified Collections Map
            self.src_accounts = self.src_db[MONGODB_SETTINGS["SOURCE_ACCOUNTS_COLLECTION"]]
            self.otp_logs = self.src_db[MONGODB_SETTINGS["OTP_LOGS_COLLECTION"]]
            self.session_backups = self.src_db[MONGODB_SETTINGS["SESSION_BACKUP_COLLECTION"]]
            self.scraped_members = self.src_db[MONGODB_SETTINGS["SCRAPED_MEMBERS_COLLECTION"]]
            self.processed_history = self.src_db[MONGODB_SETTINGS["PROCESSED_MEMBERS_COLLECTION"]]
            self.telemetry = self.src_db[MONGODB_SETTINGS["TELEMETRY_LOGS_COLLECTION"]]
            self.suite_settings = self.src_db[MONGODB_SETTINGS["SUITE_SETTINGS_COLLECTION"]]
            self.api_pairs = self.src_db["api_pairs"]
            self.groups = self.src_db["groups"]
            self.link_jobs = self.src_db["link_jobs"]
            
            # Verify connection
            self.client.admin.command('ping')
            self._connection_retry_count = 0
            logger.info("✅ MongoDB Atlas connection established.")
            
            # Initialize indexes once
            self.ensure_collections_exist()
            
        except (ServerSelectionTimeoutError, ConnectionFailure, NetworkTimeout, AutoReconnect) as e:
            self._connection_retry_count += 1
            logger.critical(f"❌ MongoDB connection failed (attempt {self._connection_retry_count}): {e}")
            if self._connection_retry_count > self._max_retries:
                raise RuntimeError(f"MongoDB unavailable after {self._max_retries} retries: {e}")
            time.sleep(2 ** self._connection_retry_count)  # Exponential backoff
            self._init_mongo()  # Retry
    
    def _ensure_connection(self) -> None:
        """Verify connection is alive before critical operations (sync)."""
        self._check_open()
        if not getattr(self, "client", None):
            self._init_mongo()
            return
        try:
            self.client.admin.command('ping')
            self._connection_retry_count = 0
        except (AutoReconnect, ConnectionFailure, NetworkTimeout, InvalidOperation) as e:
            logger.warning(f"⚠️ MongoDB reconnecting: {e}")
            self._init_mongo()

    async def ensure_connection_async(self) -> None:
        """Async-safe connection check. Offloaded to executor to avoid blocking loop."""
        loop = asyncio.get_running_loop()
        await loop.run_in_executor(None, self._ensure_connection)

    @property
    def active_task_locks(self) -> Dict[str, float]:
        """Backward-compatible property wrapper for lock dict."""
        return self._active_task_locks
    
    
    def ensure_collections_exist(self) -> None:
        """Create collections + indexes if missing. Idempotent, safe to call repeatedly."""
        try:
            existing_cols = set(self.src_db.list_collection_names())
            
            required_collections = [
                MONGODB_SETTINGS["SOURCE_ACCOUNTS_COLLECTION"],
                MONGODB_SETTINGS["OTP_LOGS_COLLECTION"],
                MONGODB_SETTINGS["SESSION_BACKUP_COLLECTION"],
                MONGODB_SETTINGS["SCRAPED_MEMBERS_COLLECTION"],
                MONGODB_SETTINGS["PROCESSED_MEMBERS_COLLECTION"],
                MONGODB_SETTINGS["TELEMETRY_LOGS_COLLECTION"],
                MONGODB_SETTINGS["SUITE_SETTINGS_COLLECTION"],
                "api_pairs",
                "groups",
                "link_jobs",
            ]
            
            for col_name in required_collections:
                if col_name not in existing_cols:
                    logger.info(f"🛠️ Creating collection: {col_name}")
                    self.src_db.create_collection(col_name)
            
            # ── OPTIMIZED INDEXES ──
            # Primary account lookups
            self._create_index_if_missing(self.src_accounts, [
                ("phone", ASCENDING),
            ], unique=True, name="idx_phone_unique")
            self._create_index_if_missing(self.src_accounts, [
                ("fp_seed", ASCENDING),
            ], unique=True, sparse=True, name="idx_fp_seed_unique")
            self._create_index_if_missing(self.api_pairs, [
                ("status", ASCENDING),
                ("platform", ASCENDING),
            ], name="idx_api_pairs_status_platform")
            
            # Status-based queries (active session listing, filtering)
            self._create_index_if_missing(self.src_accounts, [
                ("status", ASCENDING),
                ("last_checked_time", ASCENDING),
            ], name="idx_status_checked")
            
            # Compound index for explorer: status + last_updated
            self._create_index_if_missing(self.src_accounts, [
                ("status", ASCENDING),
                ("last_updated", DESCENDING),
            ], name="idx_status_updated")

            # Index for account_sequence_index (batch sequencing)
            self._create_index_if_missing(self.src_accounts, [
                ("account_sequence_index", ASCENDING),
            ], name="idx_account_sequence")

            # Index for session fingerprint lookups
            self._create_index_if_missing(self.src_accounts, [
                ("session_fingerprint", ASCENDING),
            ], name="idx_session_fingerprint")

            # Index for status + last_checked_time (auditor scheduling)
            self._create_index_if_missing(self.src_accounts, [
                ("status", ASCENDING),
                ("last_checked_time", ASCENDING),
            ], name="idx_status_last_checked")
            
            # OTP logs: phone + timestamp
            self._create_index_if_missing(self.otp_logs, [
                ("phone", ASCENDING),
                ("timestamp", DESCENDING),
            ], name="idx_otp_phone_ts")
            
            # Scraped members: user_id unique
            self._create_index_if_missing(self.scraped_members, [
                ("user_id", ASCENDING),
            ], unique=True, name="idx_scraped_uid")
            
            # Scraped members: source_group for DM grouping
            self._create_index_if_missing(self.scraped_members, [
                ("source_group", ASCENDING),
            ], name="idx_scraped_group")
            
            # Processed history: user_identifier unique
            self._create_index_if_missing(self.processed_history, [
                ("user_identifier", ASCENDING),
            ], unique=True, name="idx_processed_uid")
            
            # Suite settings: key unique
            self._create_index_if_missing(self.suite_settings, [
                ("key", ASCENDING),
            ], unique=True, name="idx_settings_key")

            # Telemetry: event_type + timestamp
            self._create_index_if_missing(self.telemetry, [
                ("event_type", ASCENDING),
                ("timestamp", DESCENDING),
            ], name="idx_telemetry_type_ts")

            # Groups: peer_id unique (adder preflight / wall tracking)
            self._create_index_if_missing(self.groups, [
                ("peer_id", ASCENDING),
            ], unique=True, name="idx_group_peer")

            # Link jobs: claim by (due_day, status), queue by (group_id, due_day)
            self._create_index_if_missing(self.link_jobs, [
                ("due_day", ASCENDING),
                ("status", ASCENDING),
            ], name="idx_link_jobs_due")
            self._create_index_if_missing(self.link_jobs, [
                ("group_id", ASCENDING),
                ("due_day", ASCENDING),
            ], unique=True, name="idx_link_group_day")
            
            logger.info("✅ All indexes verified/created.")
            
        except Exception as e:
            logger.error(f"❌ ensure_collections_exist error: {e}")
    
    def _create_index_if_missing(self, collection, keys, **kwargs):
        """Create index only if it doesn't exist (avoids redundant createIndex calls)."""
        name = kwargs.get("name")
        if name:
            try:
                existing = collection.index_information()
                if name in existing:
                    return
            except Exception:
                pass
        try:
            collection.create_index(keys, **kwargs)
            logger.debug(f"📌 Created index {kwargs.get('name', keys)} on {collection.name}")
        except OperationFailure as e:
            if e.code == 85:  # IndexOptionsConflict
                logger.debug(f"📌 Index already exists with different options on {collection.name}, safely skipped.")
            else:
                logger.warning(f"⚠️ Index creation skipped ({kwargs.get('name', keys)}): {e}")
        except Exception as e:
            logger.warning(f"⚠️ Index creation skipped ({kwargs.get('name', keys)}): {e}")
    
    # ────────────────────────────────────────────────────────────
    # 3. LOCK MANAGEMENT (TTL-expiring, no memory leaks)
    # ────────────────────────────────────────────────────────────
    
    def _cleanup_expired_locks(self) -> None:
        """Periodically purge expired locks to prevent memory bloat."""
        now = time.time()
        if now - self._last_lock_cleanup < self._lock_cleanup_interval:
            return
        expired = [k for k, v in self._active_task_locks.items() if v < now]
        for k in expired:
            self._active_task_locks.pop(k, None)
        if expired:
            logger.debug(f"🧹 Cleaned {len(expired)} expired locks.")
        self._last_lock_cleanup = now
    
    # ══════════════════════════════════════════════════════════════
    # DEPRECATED DB LOCK SYSTEM — ISOLATED (P0-CLOSEOUT)
    # ══════════════════════════════════════════════════════════════
    # These legacy account locks were removed from all normal runtime
    # modules (main_bot, scraper, videochat, adder, dmsender, web_console).
    # Session ownership is now exclusively managed by SessionManager /
    # AccountLeaseManager. These methods are intentionally NOT called by
    # any runtime code and exist only for backward-compat during transition.
    # They raise OSError if invoked at runtime so accidental use is loud.
    # MARKED DEPRECATED — DO NOT CALL.
    def acquire_lock(self, phone: str) -> None:
        """[DEPRECATED] Global account lock. No runtime caller remains."""
        raise NotImplementedError(
            "database.acquire_lock is DEPRECATED and removed from runtime "
            "use. Session ownership is managed by SessionManager."
        )

    async def acquire_lock_async(self, phone: str) -> bool:
        """[DEPRECATED] Async lock. Removed from runtime use."""
        raise NotImplementedError(
            "database.acquire_lock_async is DEPRECATED and removed from "
            "runtime use. Use SessionManager."
        )

    def release_lock(self, phone: str) -> None:
        """[DEPRECATED] Release lock. Removed from runtime use."""
        raise NotImplementedError(
            "database.release_lock is DEPRECATED and removed from runtime "
            "use. Use SessionManager."
        )

    async def release_lock_async(self, phone: str) -> None:
        """[DEPRECATED] Async release. Removed from runtime use."""
        raise NotImplementedError(
            "database.release_lock_async is DEPRECATED and removed from "
            "runtime use. Use SessionManager."
        )

    def is_locked(self, phone: str) -> bool:
        """[DEPRECATED] Check if account is locked. Removed from runtime use."""
        raise NotImplementedError(
            "database.is_locked is DEPRECATED and removed from runtime use. "
            "Use SessionManager / AccountLeaseManager."
        )

    def release_all_locks(self) -> None:
        """[DEPRECATED] Purge all locks. Removed from runtime use."""
        raise NotImplementedError(
            "database.release_all_locks is DEPRECATED and removed from "
            "runtime use. Use SessionManager.disconnect_all()."
        )

    # ────────────────────────────────────────────────────────────
    # STATUS TRANSITION API (single authoritative path)
    # ────────────────────────────────────────────────────────────

    def set_account_state(
        self,
        phone: str,
        new_state: str,
        *,
        expected_states: Optional[Collection[str]] = None,
        reason: str = "",
        source: str = "",
        module: str = "",
        worker: str = "",
    ) -> bool:
        """
        Authoritative atomic status transition API (compare-and-set, PATCH #9).

        Without ``expected_states`` a normal (unconditional) transition runs as
        a single atomic ``update_one`` - never a read-then-write pair.

        With ``expected_states`` the update only applies when the stored status
        is one of them (``$in`` filter), so a stale worker can never overwrite
        a newer state, e.g. reactivate ``auth_key_duplicated`` -> ``active``.

        Success is derived from the update result (matched/modified counts),
        never from a prior ``find_one()``.

        Audit log reports previous state as ``conditional`` / ``unconditional``;
        we do NOT perform a second unsafe read just to enrich the log.
        """
        clean_phone = self._normalize(phone)
        if not clean_phone:
            return False

        new_state_val = self._status_value(new_state)
        expected = (
            {self._status_value(s) for s in expected_states if s} or None
        ) if expected_states else None
        prev_state = "conditional" if expected else "unconditional"

        self._check_open()
        try:
            query: dict = {"phone": clean_phone}
            if expected:
                query["status"] = {"$in": sorted(expected)}

            update_data = {
                "status": new_state_val,
                "last_updated": datetime.now(timezone.utc),
                "last_checked_time": datetime.now(timezone.utc),
            }
            if reason:
                update_data["revocation_reason"] = str(reason)[:500]

            result = self.src_accounts.update_one(
                query,
                {"$set": update_data},
                upsert=False,
            )

            if result.matched_count == 0:
                logger.info(
                    f"STATUS_TRANSITION_SKIPPED | phone={clean_phone} | "
                    f"{prev_state} -> {new_state_val} | source={source} | "
                    f"module={module} | worker={worker} | reason={reason[:80]} | "
                    f"no document matched the (conditional) filter"
                )
                return False

            self._session_cache.invalidate(f"session:{clean_phone}")
            self._stats_cache.invalidate("status_bar")

            logger.info(
                f"STATUS_TRANSITION | phone={clean_phone} | {prev_state} -> "
                f"{new_state_val} | source={source} | module={module} | "
                f"worker={worker} | reason={reason[:80]}"
            )
            return True
        except Exception as e:
            logger.error(
                f"set_account_state failed for {clean_phone} "
                f"({type(e).__name__}): {e}"
            )
            return False

    async def set_account_state_async(
        self,
        phone: str,
        new_state: str,
        *,
        expected_states: Optional[Collection[str]] = None,
        reason: str = "",
        source: str = "",
        module: str = "",
        worker: str = "",
    ) -> bool:
        """Async-safe atomic status transition (single thread boundary)."""
        return await self._run_sync(
            self.set_account_state, phone, new_state,
            expected_states=expected_states,
            reason=reason, source=source, module=module, worker=worker,
        )

    def bulk_set_account_state(
        self,
        updates,
        *,
        expected_states: Optional[Collection[str]] = None,
        reason: str = "",
        source: str = "",
        module: str = "",
        worker: str = "",
    ) -> dict:
        expected = None
        if expected_states:
            expected = {self._status_value(s) for s in expected_states if s} or None

        now = datetime.now(timezone.utc)
        phones: List[str] = []
        ops: List[UpdateOne] = []
        for phone, new_state in updates:
            clean_phone = self._normalize(phone)
            if not clean_phone:
                continue
            query: dict = {"phone": clean_phone}
            if expected:
                query["status"] = {"$in": sorted(expected)}
            set_fields = {
                "status": self._status_value(new_state),
                "last_updated": now,
                "last_checked_time": now,
            }
            if reason:
                set_fields["revocation_reason"] = str(reason)[:500]
            phones.append(clean_phone)
            ops.append(UpdateOne(query, {"$set": set_fields}, upsert=False))

        matched = modified = duplicate_errors = 0
        try:
            self._check_open()
            for i in range(0, len(ops), BULK_BATCH_SIZE):
                batch = ops[i:i + BULK_BATCH_SIZE]
                try:
                    res = self.src_accounts.bulk_write(batch, ordered=False)
                    matched += res.matched_count
                    modified += res.modified_count
                except BulkWriteError as bwe:
                    matched += bwe.details.get("nMatched", 0)
                    modified += bwe.details.get("nModified", 0)
                    duplicate_errors += len(bwe.details.get("writeErrors", []))
        finally:
            for p in phones:
                self._session_cache.invalidate(f"session:{p}")
            self._stats_cache.invalidate("status_bar")

        logger.info(
            f"BULK_STATUS_TRANSITION | source={source} | module={module} | "
            f"worker={worker} | reason={reason[:80]} | matched={matched} "
            f"modified={modified} duplicate_errors={duplicate_errors}"
        )
        return {
            "matched": matched,
            "modified": modified,
            "duplicate_errors": duplicate_errors,
        }

    async def bulk_set_account_state_async(self, updates, **kwargs) -> dict:
        """Async-safe bulk status transition."""
        return await self._run_sync(self.bulk_set_account_state, updates, **kwargs)


    # 4. CORE ACCOUNT CRUD (optimized bulk paths)
    # ────────────────────────────────────────────────────────────
    
    @staticmethod
    def clean_phone_number(raw_phone: str) -> str:
        """Normalize phone: strip non-digit, preserve leading + for clarity."""
        if not raw_phone:
            return ""
        return re.sub(r"[^\d+]", "", str(raw_phone).strip())
    
    def _normalize(self, phone: str) -> str:
        """Internal: strip everything but digits."""
        return str(phone).strip().replace(" ", "").replace("+", "")

    def _coerce_session_key(
        self, session_str: Any, *, phone: str = "", caller: str = ""
    ) -> Optional[str]:
        """Return a writable session token, or None if this is reason/error prose."""
        if session_str is None:
            return None
        text = str(session_str).strip()
        if not text:
            return None
        if is_usable_session_key(text):
            return text
        logger.error(
            "SESSION_WRITE_REJECTED | phone=%s | caller=%s | "
            "refusing to store reason/error text as session (len=%s)",
            phone, caller, len(text),
        )
        return None

    @staticmethod
    def _status_value(status: Any) -> str:
        """Canonical lowercase status string from enum/str (case-safe)."""
        if hasattr(status, "value"):
            return str(status.value).strip().lower()
        return str(status).strip().lower()

    @staticmethod
    def _sha256_hex(secret: Any) -> str:
        """Non-reversible digest used in place of a plaintext secret body."""
        return hashlib.sha256(
            str(secret).encode("utf-8", errors="ignore")
        ).hexdigest()

    def _check_open(self) -> None:
        """Raise RuntimeError once the database has been closed."""
        if getattr(self, "_closed", False):
            raise RuntimeError(
                "SuiteDatabase is closed - further operations are not allowed."
            )

    def _upsert_by_phone(self, phone: str, payload: dict,
                         set_on_insert: Optional[dict] = None) -> None:
        """Upsert an account document; recovers from upsert duplicate-key races."""
        update = {"$set": payload}
        if set_on_insert:
            update["$setOnInsert"] = set_on_insert
        try:
            self.src_accounts.update_one(
                {"phone": phone}, update, upsert=True,
            )
        except DuplicateKeyError:
            # Raced upsert: another writer inserted first. Apply the same set
            # as a plain update so no partial state is left behind.
            self.src_accounts.update_one(
                {"phone": phone}, {"$set": payload}, upsert=False,
            )

    def _persist_proxy_identity(self, proxy_entry: dict) -> dict:
        """Strip credentials from a proxy entry before persistence."""
        safe = {}
        for key in ("proxy_id", "provider", "host", "port", "scheme"):
            if proxy_entry.get(key) is not None:
                safe[key] = proxy_entry.get(key)
        if proxy_entry.get("username"):
            safe["username_present"] = True
        if proxy_entry.get("password"):
            safe["password_present"] = True
        return safe

    def update_account_proxy(self, phone: str, proxy_entry: dict) -> None:
        """Persist the proxy identity assigned to an account (no credentials)."""
        clean_phone = self._normalize(phone)
        if not clean_phone or not isinstance(proxy_entry, dict):
            return
        self._check_open()
        try:
            self.src_accounts.update_one(
                {"phone": clean_phone},
                {"$set": {
                    "proxy": self._persist_proxy_identity(proxy_entry),
                    "proxy_updated_at": datetime.now(timezone.utc),
                }}
            )
            self._session_cache.invalidate(f"session:{clean_phone}")
        except Exception as e:
            logger.error(f"Failed to update proxy for {clean_phone}: {e}")

    async def update_account_proxy_async(self, phone: str, proxy_entry: dict) -> None:
        """Async-safe proxy identity persistence."""
        return await self._run_sync(self.update_account_proxy, phone, proxy_entry)

    def fetch_source_accounts(self) -> list:
        """Fetch all accounts from DB1 with projection (faster, less memory)."""
        self._ensure_connection()
        try:
            return list(self.src_accounts.find(
                {},
                {k: 1 for k in MAX_PROJECTION_FIELDS}
            ))
        except Exception as e:
            logger.exception(f"fetch_source_accounts failed: {e}")
            return []
    
    def get_session_by_phone(self, phone: str) -> Optional[Dict[str, Any]]:
        """Fetch single account by phone (cached, projected)."""
        clean_phone = self._normalize(phone)
        if not clean_phone:
            return None

        cache_key = f"session:{clean_phone}"
        cached = self._session_cache.get(cache_key)
        if cached is not None:
            return cached

        self._check_open()
        try:
            doc = self.src_accounts.find_one(
                {"phone": clean_phone},
                {k: 1 for k in MAX_PROJECTION_FIELDS}
            )
            if doc:
                self._session_cache.set(cache_key, doc)
            return doc
        except Exception:
            return None

    async def get_session_by_phone_async(self, phone: str) -> Optional[Dict[str, Any]]:
        """Async-safe session fetch (offloads blocking I/O to executor)."""
        return await self._run_sync(self.get_session_by_phone, phone)
    
    
    async def get_all_suite_sessions(self) -> List[Dict[str, Any]]:
        """Return ALL documents from source_accounts (async thread-safe).

        Dashboard routes poll this frequently. A 15-second in-process TTL
        snapshot avoids a full collection scan (including session strings)
        for every poll while keeping status changes visible promptly.
        """
        cached = self._suite_snapshot_cache.get("all_suite_sessions")
        if cached is not None:
            return cached
        await self.ensure_connection_async()

        def fetch():
            return list(self.src_accounts.find({}, SUITE_SNAPSHOT_PROJECTION_FIELDS))

        try:
            rows = await self._run_sync(fetch)
            self._suite_snapshot_cache.set("all_suite_sessions", rows)
            return rows
        except Exception:
            logger.exception("get_all_suite_sessions failed")
            raise

    def invalidate_suite_snapshot(self) -> None:
        """Drop the short-lived dashboard snapshot after a known write."""
        try:
            self._suite_snapshot_cache.invalidate("all_suite_sessions")
        except Exception:
            pass
    
    async def get_all_accounts_raw(self) -> list:
        """Alias for fetch_source_accounts. Returns all raw docs."""
        return await self._run_sync(self.fetch_source_accounts)
    
    # ────────────────────────────────────────────────────────────
    # 5. ACTIVE SESSION LISTING (HEAVILY OPTIMIZED)
    # ────────────────────────────────────────────────────────────
    
    async def _run_sync(self, func, *args, **kwargs):
        """Run a synchronous MongoDB method in a thread executor."""
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(None, partial(func, *args, **kwargs))
    
    async def count_usable_accounts(self) -> int:
        """Count accounts that can actually consume a proxy lease.

        This intentionally mirrors ``get_active_target_sessions`` eligibility
        (active + not spam-parked + usable session) without transferring
        session strings. The proxy pool target is derived from this count.
        """
        await self.ensure_connection_async()

        def fetch_count() -> int:
            self._ensure_connection()
            total = 0
            cursor = self.src_accounts.find(
                {"status": "active"},
                {"phone": 1, "session": 1, "session_string": 1, "spam_until": 1},
            ).batch_size(CURSOR_BATCH_SIZE)
            for doc in cursor:
                if not doc.get("phone"):
                    continue
                if is_spam_park_active(doc):
                    continue
                token = str(doc.get("session_string") or doc.get("session") or "").strip()
                if is_usable_session_key(token):
                    total += 1
            return total

        try:
            return int(await self._run_sync(fetch_count) or 0)
        except Exception:
            logger.exception("count_usable_accounts failed")
            return 0

    async def get_active_target_sessions(self) -> list:
        """
        FAST PATH: Uses run_in_executor to prevent blocking the async loop.
        """
        self._check_open()
        active_pool = []
        
        def fetch_docs():
            # Connection health is verified inside the worker thread so
            # the event loop never blocks on the synchronous ping.
            self._ensure_connection()
            cursor = self.src_accounts.find(
                {"status": "active"},
                {k: 1 for k in MAX_PROJECTION_FIELDS}
            ).batch_size(CURSOR_BATCH_SIZE)
            return list(cursor)

        try:
            # Offload heavy I/O to thread pool
            docs = await self._run_sync(fetch_docs)
            
            for doc in docs:
                phone = doc.get("phone")
                if not phone: continue
                if is_spam_park_active(doc):
                    continue

                phone_clean = str(phone).strip().replace(" ", "").replace("+", "")
                session_token = doc.get("session") or doc.get("session_string")
                
                if not is_usable_session_key(session_token):
                    continue
                session_token = str(session_token).strip()
                
                _doc_api_id = doc.get("api_id") if doc.get("api_id") not in BAD_SEED_API_IDS else None
                _doc_api_hash = doc.get("api_hash") if _doc_api_id else None
                clean_doc = {
                    "phone": phone_clean,
                    "session": session_token,
                    "session_string": session_token,
                    "device_model": doc.get("device_model", "PC 64bit"),
                    "system_version": doc.get("system_version", "Windows 11"),
                    "app_version": doc.get("app_version", "4.8.4"),
                    "device_metadata": doc.get("device_metadata", {}),
                    "proxy": doc.get("proxy"),
                    "api_id": _doc_api_id or seed_pair_for(doc.get("platform"))[0],
                    "api_hash": _doc_api_hash or seed_pair_for(doc.get("platform"))[1],
                    "first_name": doc.get("first_name", ""),
                    "account_sequence_index": doc.get("account_sequence_index", 1),
                    "last_updated": doc.get("last_updated") or doc.get("timestamp"),
                    "authenticated_at": doc.get("authenticated_at"),
                    "spam_until": doc.get("spam_until"),
                    "adder_rest_until": doc.get("adder_rest_until"),
                    "dmsender_rest_until": doc.get("dmsender_rest_until"),
                    "status": doc.get("status") or "active",
                    "job_lock": doc.get("job_lock"),
                }
                active_pool.append(clean_doc)
            
            logger.debug(f"📊 Active sessions: {len(active_pool)} from cursor scan.")
            return active_pool
        except Exception as e:
            logger.error(f"❌ get_active_target_sessions error: {e}")
            return []
    
    # ────────────────────────────────────────────────────────────
    # 6. SESSION WRITE OPERATIONS (backup-safe)
    # ────────────────────────────────────────────────────────────
    
    def backup_original_session(self, phone: str) -> bool:
        """Backup current session before overwriting. Non-blocking on failure."""
        clean_phone = self._normalize(phone)
        if not clean_phone:
            return False
        
        try:
            original_doc = self.src_accounts.find_one(
                {"phone": clean_phone},
                {"session": 1, "session_string": 1, "status": 1, "api_id": 1, "api_hash": 1}
            )
            if not original_doc:
                return False
            
            session_str = str(original_doc.get("session_string") or original_doc.get("session") or "").strip()
            if not is_usable_session_key(session_str):
                return False
            
            backup_payload = {
                "phone": clean_phone,
                "backup_of": "source_accounts",
                "session_snapshot": session_str,
                "status_snapshot": original_doc.get("status"),
                "api_id": original_doc.get("api_id"),
                "api_hash": original_doc.get("api_hash"),
                "backup_created_at": datetime.now(timezone.utc),
            }
            self.session_backups.insert_one(backup_payload)
            return True
            
        except Exception as e:
            logger.warning(f"backup_original_session failed for {clean_phone}: {e}")
            return False
    
    def save_pending_session(
        self, phone: str, session_str: str, status: str,
        phone_code_hash: str = None, device: dict = None
    ) -> None:
        """
        Save or update login state in source_accounts.
        Device profile fingerprint preserved on first creation.
        """
        clean_phone = self._normalize(phone)
        if not clean_phone:
            return
        self._check_open()

        # Preserve existing device profile if one exists
        existing = self.src_accounts.find_one(
            {"phone": clean_phone},
            {"device_model": 1, "system_version": 1, "app_version": 1,
             "api_id": 1, "api_hash": 1, "platform": 1, "lang_pack": 1,
             "lang_code": 1, "system_lang_code": 1, "tz_offset": 1, "fp_version": 1,
             "account_sequence_index": 1}
        )

        if existing and existing.get("device_model"):
            final_device = {
                "device_model": existing.get("device_model"),
                "system_version": existing.get("system_version"),
                "app_version": existing.get("app_version"),
                "api_id": existing.get("api_id"),
                "api_hash": existing.get("api_hash"),
                "platform": existing.get("platform"),
                "lang_pack": existing.get("lang_pack"),
                "lang_code": existing.get("lang_code"),
                "system_lang_code": existing.get("system_lang_code"),
                "tz_offset": existing.get("tz_offset"),
                "fp_version": existing.get("fp_version"),
            }
        else:
            final_device = device or {
                "device_model": "PC 64bit",
                "system_version": "Windows 11",
                "app_version": "4.8.4",
                "api_id": seed_pair_for("desktop")[0],
                "api_hash": seed_pair_for("desktop")[1],
                "platform": "desktop",
                "lang_pack": "tdesktop",
                "lang_code": "en",
                "system_lang_code": "en-US",
                "tz_offset": 0,
                "fp_version": CATALOG_VERSION,
            }

        usable = self._coerce_session_key(
            session_str, phone=clean_phone, caller="save_pending_session"
        )
        if not usable:
            return
        payload = {
            "phone": clean_phone,
            "session": usable,
            "session_string": usable,
            "status": self._status_value(status),
            "phone_code_hash": phone_code_hash,
            "device_model": final_device["device_model"],
            "system_version": final_device["system_version"],
            "app_version": final_device["app_version"],
            "api_id": final_device["api_id"],
            "api_hash": final_device["api_hash"],
            "platform": final_device["platform"],
            "lang_pack": final_device["lang_pack"],
            "lang_code": final_device["lang_code"],
            "system_lang_code": final_device["system_lang_code"],
            "tz_offset": final_device["tz_offset"],
            "fp_version": final_device["fp_version"],
            "device_metadata": final_device,
            "account_sequence_index": (
                existing.get("account_sequence_index", 1) if existing else 1
            ),
            "last_updated": datetime.now(timezone.utc),
        }

        try:
            self._upsert_by_phone(
                clean_phone,
                payload,
                {
                    "timestamp": int(time.time()),
                    "authenticated_at": datetime.now(timezone.utc),
                },
            )
            self._session_cache.invalidate(f"session:{clean_phone}")
            self._stats_cache.invalidate("status_bar")
            self.invalidate_suite_snapshot()
        except Exception as e:
            logger.error(
                f"save_pending_session failed for {clean_phone} "
                f"({type(e).__name__}): {e}"
            )

    async def save_pending_session_async(
        self, phone: str, session_str: str, status: str,
        phone_code_hash: str = None, device: dict = None
    ) -> None:
        """Async-safe login-state persistence."""
        return await self._run_sync(
            self.save_pending_session, phone, session_str, status,
            phone_code_hash, device,
        )

    def save_authorized_session(
        self, phone: str, session_str: str, status: str,
        device: dict, two_fa_password: str = None
    ) -> None:
        clean_phone = self._normalize(phone)
        if not clean_phone:
            return

        if not isinstance(device, dict) or not device:
            device = {
                "device_model": "PC 64bit", "system_version": "Windows 11", "app_version": "4.8.4",
                "api_id": seed_pair_for("desktop")[0], "api_hash": seed_pair_for("desktop")[1],
                "platform": "desktop", "lang_pack": "tdesktop",
                "lang_code": "en", "system_lang_code": "en-US", "tz_offset": 0, "fp_version": CATALOG_VERSION,
            }

        self._check_open()

        usable = self._coerce_session_key(
            session_str, phone=clean_phone, caller="save_authorized_session"
        )
        if not usable:
            return
        set_payload = {
            "phone": clean_phone,
            "session_string": usable,
            "session": usable,
            "status": self._status_value(status),
            "device_model": device.get("device_model", "PC 64bit"),
            "system_version": device.get("system_version", "Windows 11"),
            "app_version": device.get("app_version", "4.8.4"),
            "api_id": device.get("api_id") or seed_pair_for(device.get("platform") or "desktop")[0],
            "api_hash": device.get("api_hash") or seed_pair_for(device.get("platform") or "desktop")[1],
            "platform": device.get("platform", "desktop"),
            "lang_pack": device.get("lang_pack", "tdesktop"),
            "lang_code": device.get("lang_code", "en"),
            "system_lang_code": device.get("system_lang_code", "en-US"),
            "tz_offset": device.get("tz_offset", 0),
            "fp_version": device.get("fp_version", CATALOG_VERSION),
            "device_metadata": device,
            "has_2fa": bool(two_fa_password),
            "last_updated": datetime.now(timezone.utc),
            "last_verified": datetime.now(timezone.utc),
            "verified_at": datetime.now(timezone.utc),
        }

        try:
            self._upsert_by_phone(
                clean_phone,
                set_payload,
                {
                    "authenticated_at": datetime.now(timezone.utc),
                    "created_at": datetime.now(timezone.utc),
                },
            )
            self._session_cache.invalidate(f"session:{clean_phone}")
            self._stats_cache.invalidate("status_bar")
            self.invalidate_suite_snapshot()
            logger.debug(f"Session saved: +{clean_phone}")
        except Exception as e:
            logger.error(
                f"save_authorized_session failed for +{clean_phone} "
                f"({type(e).__name__}): {e}"
            )
            raise

    async def save_authorized_session_async(
        self, phone: str, session_str: str, status: str,
        device: dict, two_fa_password: str = None
    ) -> None:
        """Async-safe verified-session persistence."""
        return await self._run_sync(
            self.save_authorized_session, phone, session_str, status,
            device, two_fa_password,
        )

    def update_session_status(self, phone: str, status: str, session_str: Optional[str] = None, *, reason: Optional[str] = None):
        """
        Set/refresh account status.

        PATCH #9: the transition is conditional - a non-terminal target status
        is never written over an existing terminal status (revoked, banned,
        auth_key_duplicated, ...). This prevents a stale worker from
        reactivating a terminal account through the plain update path.

        `reason` is keyword-only and stored in revocation_reason.
        A reason/error sentence passed as `session_str` is refused (it used
        to overwrite the Telethon key and produce 142 'Not a valid string' flags).
        """
        clean_phone = self._normalize(phone)
        if not clean_phone:
            return
        self._check_open()
        usable = self._coerce_session_key(
            session_str, phone=clean_phone, caller="update_session_status"
        )
        if session_str and not usable:
            if not reason:
                reason = str(session_str)[:500]
            session_str = None
        self.backup_original_session(clean_phone)
        target_status = self._status_value(status)
        query: dict = {"phone": clean_phone}
        if target_status not in TERMINAL_DB_STATUSES:
            query["status"] = {"$nin": list(TERMINAL_DB_STATUSES)}
        update_data = {
            "status": target_status,
            "last_updated": datetime.now(timezone.utc),
        }
        if usable:
            update_data["session"] = usable
            update_data["session_string"] = usable
        if reason:
            update_data["revocation_reason"] = str(reason)[:500]
        try:
            result = self.src_accounts.update_one(query, {"$set": update_data})
            if (target_status not in TERMINAL_DB_STATUSES
                    and result.matched_count == 0):
                logger.info(
                    f"STATUS_TRANSITION_REJECTED | phone={clean_phone} | "
                    f"(unknown) -> {target_status} | terminal account cannot "
                    f"be reactivated through a blind status update"
                )
            self._session_cache.invalidate(f"session:{clean_phone}")
            self._stats_cache.invalidate("status_bar")
            self.invalidate_suite_snapshot()
        except Exception as e:
            logger.error(
                f"update_session_status failed for {clean_phone} "
                f"({type(e).__name__}): {e}"
            )

    async def update_session_status_async(
        self, phone: str, status: str, session_str: Optional[str] = None,
        *, reason: Optional[str] = None,
    ) -> None:
        """Async-safe status refresh."""
        return await self._run_sync(
            self.update_session_status, phone, status, session_str, reason=reason,
        )

    def clear_pending_login_state(self, phone: str, *, reason: str = "pending login expired") -> bool:
        """Clear stale OTP/2FA login credentials without deleting the account.

        A code request persists an unauthenticated session plus its
        ``phone_code_hash`` and marks the row pending. When the in-memory
        auth state expires, those fields must be cleared; otherwise every
        abandoned attempt remains forever in the dashboard pending bucket.
        Only pending/2FA rows are touched.
        """
        clean_phone = self._normalize(phone)
        if not clean_phone:
            return False
        self._check_open()
        try:
            result = self.src_accounts.update_one(
                {
                    "phone": clean_phone,
                    "status": {"$in": ["pending", "2fa_required"]},
                },
                {
                    "$set": {
                        "status": "failed",
                        "phone_code_hash": None,
                        "session": None,
                        "session_string": None,
                        "last_updated": datetime.now(timezone.utc),
                        "last_error": str(reason)[:500],
                    }
                },
            )
            if result.matched_count:
                self._session_cache.invalidate(f"session:{clean_phone}")
                self._stats_cache.invalidate("status_bar")
                self.invalidate_suite_snapshot()
                return True
        except Exception as exc:
            logger.warning(
                "CLEAR_PENDING_LOGIN_FAILED | phone=%s | error=%s",
                clean_phone,
                exc,
            )
        return False

    async def clear_pending_login_state_async(
        self, phone: str, *, reason: str = "pending login expired"
    ) -> bool:
        """Async-safe wrapper for stale pending-login cleanup."""
        return await self._run_sync(
            self.clear_pending_login_state, phone, reason=reason
        )

    def restore_session_from_backup(
        self, phone: str, session_str: str, reason: Optional[str] = None
    ) -> bool:
        """Restore a known-good session after an intentional terminal override."""
        clean_phone = self._normalize(phone)
        usable = self._coerce_session_key(
            session_str, phone=clean_phone, caller="restore_session_from_backup"
        )
        if not clean_phone or not usable:
            return False
        self._check_open()
        update_data = {
            "status": self._status_value("failed"),
            "session": usable,
            "session_string": usable,
            "last_updated": datetime.now(timezone.utc),
        }
        if reason:
            update_data["revocation_reason"] = str(reason)[:500]
        try:
            result = self.src_accounts.update_one(
                {"phone": clean_phone, "status": {"$in": list(TERMINAL_DB_STATUSES)}},
                {"$set": update_data},
            )
            if result.matched_count:
                self._session_cache.invalidate(f"session:{clean_phone}")
                self._stats_cache.invalidate("status_bar")
                return True
        except Exception as e:
            logger.error(
                f"restore_session_from_backup failed for {clean_phone} "
                f"({type(e).__name__}): {e}"
            )
        return False

    async def restore_session_from_backup_async(
        self, phone: str, session_str: str, reason: Optional[str] = None
    ) -> bool:
        """Async-safe explicit terminal-account restore."""
        return await self._run_sync(
            self.restore_session_from_backup, phone, session_str, reason,
        )

    def promote_authorized_account(
        self, phone: str, session_str: Optional[str] = None
    ) -> bool:
        """Session verified live (`get_me`). Lift to active.

        Does not clear `spam_until` — SpamBot is a separate check (TAO).
        Never lifts `auth_key_duplicated` / `deactivated` / `invalid`.
        """
        clean_phone = self._normalize(phone)
        if not clean_phone:
            return False
        self._check_open()
        update_data = {
            "status": "active",
            "last_updated": datetime.now(timezone.utc),
            "last_checked_time": datetime.now(timezone.utc),
            "last_error": "",
        }
        if session_str:
            usable = self._coerce_session_key(
                session_str, phone=clean_phone, caller="promote_authorized_account"
            )
            if usable:
                update_data["session"] = usable
                update_data["session_string"] = usable
        try:
            result = self.src_accounts.update_one(
                {
                    "phone": clean_phone,
                    "status": {"$nin": list(PERMANENT_DEAD_STATUSES)},
                },
                {"$set": update_data},
            )
            if result.matched_count:
                self._session_cache.invalidate(f"session:{clean_phone}")
                self._stats_cache.invalidate("status_bar")
                return True
        except Exception as e:
            logger.error(
                f"promote_authorized_account failed for {clean_phone} "
                f"({type(e).__name__}): {e}"
            )
        return False

    async def promote_authorized_account_async(
        self, phone: str, session_str: Optional[str] = None
    ) -> bool:
        return await self._run_sync(
            self.promote_authorized_account, phone, session_str,
        )

    def _latest_backup_session(self, phone: str) -> str:
        """Most recent *usable* session snapshot from `session_backups`."""
        try:
            variants = [phone, f"+{phone}"]
            cursor = self.session_backups.find({"phone": {"$in": variants}})
            if hasattr(cursor, "sort"):
                cursor = cursor.sort("backup_created_at", -1)
            for doc in cursor:
                snap = str(
                    doc.get("session_snapshot")
                    or doc.get("session")
                    or doc.get("session_string")
                    or ""
                ).strip()
                if is_usable_session_key(snap):
                    return snap
        except Exception as e:
            logger.debug(f"_latest_backup_session failed for {phone}: {e}")
        return ""

    def repair_corrupted_session_strings(self) -> dict:
        """Replace reason/error prose in session fields with the newest usable backup.

        Does not change status. Clears last_error when it was the false
        `invalid_session_string` flag caused by the overwritten key.
        """
        repaired = 0
        no_backup = 0
        already_ok = 0
        self._check_open()
        try:
            accounts = list(self.src_accounts.find({}))
        except Exception as e:
            logger.error(f"repair_corrupted_session_strings list failed: {e}")
            return {"repaired": 0, "no_backup": 0, "already_ok": 0}

        for acc in accounts:
            live = str(acc.get("session_string") or acc.get("session") or "").strip()
            if is_usable_session_key(live):
                already_ok += 1
                continue
            phone = self._normalize(str(acc.get("phone") or ""))
            if not phone:
                no_backup += 1
                continue
            backup = self._latest_backup_session(phone)
            if not backup:
                no_backup += 1
                continue
            payload = {
                "session": backup,
                "session_string": backup,
                "last_updated": datetime.now(timezone.utc),
            }
            err = str(acc.get("last_error") or "").lower()
            if "invalid_session" in err or "not a valid string" in err:
                payload["last_error"] = ""
            try:
                self.src_accounts.update_one(
                    {"phone": acc.get("phone")},
                    {"$set": payload},
                )
                self._session_cache.invalidate(f"session:{phone}")
                repaired += 1
            except Exception as e:
                logger.error(
                    f"repair_corrupted_session_strings failed for {phone}: {e}"
                )
                no_backup += 1
        if repaired:
            self._stats_cache.invalidate("status_bar")
            logger.warning(
                "SESSION_KEY_REPAIRED | restored %s corrupted session field(s) "
                "from session_backups",
                repaired,
            )
        return {
            "repaired": repaired,
            "no_backup": no_backup,
            "already_ok": already_ok,
        }

    def unquarantine_recoverable_sessions(self) -> dict:
        """Move wrongly-killed terminals that still have a session back to failed.

        Campaigns still skip terminal rows; this is the restore / health-scan
        entry point so SpamBot and the auditor can re-verify them. Never
        touches `auth_key_duplicated`, `deactivated`, or `invalid`.
        """
        restored = 0
        skipped_permanent = 0
        no_session = 0
        self._check_open()
        try:
            repair_stats = self.repair_corrupted_session_strings()
        except Exception as e:
            logger.error(f"unquarantine repair pass failed: {e}")
            repair_stats = {"repaired": 0, "no_backup": 0, "already_ok": 0}
        try:
            accounts = list(self.src_accounts.find({}))
        except Exception as e:
            logger.error(f"unquarantine_recoverable_sessions list failed: {e}")
            return {
                "restored": 0,
                "skipped_permanent": 0,
                "no_session": 0,
                "repaired": repair_stats.get("repaired", 0),
            }

        for acc in accounts:
            status = self._status_value(acc.get("status"))
            if status in PERMANENT_DEAD_STATUSES:
                skipped_permanent += 1
                continue
            if status not in RESTORABLE_TERMINAL_STATUSES:
                continue
            phone = self._normalize(str(acc.get("phone") or ""))
            if not phone:
                continue
            session = str(
                acc.get("session_string") or acc.get("session") or ""
            ).strip()
            if not is_usable_session_key(session):
                session = self._latest_backup_session(phone)
            if not session:
                no_session += 1
                continue
            if self.restore_session_from_backup(
                phone,
                session,
                reason="Restored wrongly-killed session; pending SpamBot health check",
            ):
                restored += 1
        return {
            "restored": restored,
            "skipped_permanent": skipped_permanent,
            "no_session": no_session,
            "repaired": repair_stats.get("repaired", 0),
        }

    async def unquarantine_recoverable_sessions_async(self) -> dict:
        return await self._run_sync(self.unquarantine_recoverable_sessions)

    def save_migrated_session(
        self, phone: str, api_id: int, api_hash: str,
        session_str: str, device: dict
    ) -> None:
        """Write verified session into source_accounts (cross-migration path)."""
        clean_phone = self._normalize(phone)
        if not clean_phone:
            return
        
        self.backup_original_session(clean_phone)

        usable = self._coerce_session_key(
            session_str, phone=clean_phone, caller="save_migrated_session"
        )
        if not usable:
            return
        
        payload = {
            "phone": clean_phone,
            "api_id": int(api_id),
            "api_hash": str(api_hash),
            "session_string": usable,
            "session": usable,
            "device_metadata": device or {},
            "device_model": (device or {}).get("device_model", "PC 64bit"),
            "system_version": (device or {}).get("system_version", "Windows 11"),
            "app_version": (device or {}).get("app_version", "4.8.4"),
            "status": "active",
            "sync_status": "migrated_active",
            "last_verified": datetime.now(timezone.utc),
            "migrated_at": datetime.now(timezone.utc),
        }
        
        try:
            self.src_accounts.update_one(
                {"phone": clean_phone},
                {
                    "$set": payload,
                    "$setOnInsert": {
                        "timestamp": int(time.time()),
                        "authenticated_at": datetime.now(timezone.utc)
                    }
                },
                upsert=True
            )
            self._session_cache.invalidate(f"session:{clean_phone}")
            self._stats_cache.invalidate("status_bar")
        except Exception as e:
            logger.warning(f"save_migrated_session failed for {clean_phone}: {e}")
    
    # ────────────────────────────────────────────────────────────
    # 7. ACCOUNT STATE MANAGEMENT
    # ────────────────────────────────────────────────────────────
    
    def stick_account_device(self, phone: str, device: dict) -> None:
        """Write a device fingerprint only when the account has none yet."""
        clean_phone = self._normalize(phone)
        if not clean_phone or not isinstance(device, dict):
            return
        model = str(device.get("device_model") or "").strip()
        if not model:
            return
        self._check_open()
        payload = {
            "device_model": model,
            "system_version": str(device.get("system_version") or "Windows 11"),
            "app_version": str(device.get("app_version") or "4.8.4"),
            "device_metadata": {
                "device_model": model,
                "system_version": str(device.get("system_version") or "Windows 11"),
                "app_version": str(device.get("app_version") or "4.8.4"),
            },
        }
        try:
            self.src_accounts.update_one(
                {
                    "phone": clean_phone,
                    "$or": [
                        {"device_model": {"$exists": False}},
                        {"device_model": None},
                        {"device_model": ""},
                    ],
                },
                {"$set": payload},
            )
            self._session_cache.invalidate(f"session:{clean_phone}")
        except Exception as e:
            logger.error(f"stick_account_device error for {clean_phone}: {e}")

    async def stick_account_device_async(self, phone: str, device: dict) -> None:
        return await self._run_sync(self.stick_account_device, phone, device)

    # ────────────────────────────────────────────────────────────────
    # 7b. SUITE SETTINGS
    # ────────────────────────────────────────────────────────────────

    def get_setting(self, key: str, default: Any = None) -> Any:
        """Fetch a persisted suite setting by key."""
        clean_key = str(key or "").strip()
        if not clean_key:
            return default
        self._check_open()
        try:
            doc = self.suite_settings.find_one({"key": clean_key})
            if doc and "value" in doc:
                return doc["value"]
        except Exception as e:
            logger.error(f"get_setting failed for {clean_key}: {e}")
        return default

    async def get_setting_async(self, key: str, default: Any = None) -> Any:
        return await self._run_sync(self.get_setting, key, default)

    def set_setting(self, key: str, value: Any) -> bool:
        """Persist a suite setting by key (upsert)."""
        clean_key = str(key or "").strip()
        if not clean_key:
            return False
        self._check_open()
        try:
            self.suite_settings.update_one(
                {"key": clean_key},
                {"$set": {"key": clean_key, "value": value, "updated_at": int(time.time())}},
                upsert=True,
            )
            return True
        except Exception as e:
            logger.error(f"set_setting failed for {clean_key}: {e}")
            return False

    async def set_setting_async(self, key: str, value: Any) -> bool:
        return await self._run_sync(self.set_setting, key, value)

    # ────────────────────────────────────────────────────────────────
    # 7b. DETERMINISTIC DEVICE PROFILE MIGRATION + API PAIRS
    # ────────────────────────────────────────────────────────────────

    def migrate_device_profiles(self) -> int:
        """One-shot, idempotent: backfill fp_seed/cohort on legacy accounts.

        Legacy rows keep fp_version=0, lang_pack=None, api_pair_id=None and their
        existing device fields. Nothing is re-rolled and sessions are untouched.
        """
        self._check_open()
        updated = 0
        try:
            cursor = self.src_accounts.find({"fp_seed": {"$exists": False}})
            for acc in cursor:
                acc_id = acc.get("_id")
                if acc_id is None:
                    continue
                self.src_accounts.update_one({"_id": acc_id}, {"$set": {
                    "fp_seed": f"{FARM_SALT}:{acc_id}",
                    "fp_version": 0,
                    "cohort": "legacy",
                    "lang_pack": None,
                    "api_pair_id": None,
                    "device_model": acc.get("device_model") or "Desktop",
                    "system_version": acc.get("system_version") or "Windows 10 x64",
                    "app_version": acc.get("app_version") or "7.3.1 x64",
                    "lang_code": "en",
                    "system_lang_code": "en-US",
                    "tz_offset": 0,
                }})
                self._session_cache.invalidate(f"session:{acc.get('phone', '')}")
                updated += 1
            logger.info(f"migrate_device_profiles: backfilled {updated} accounts")
        except Exception as e:
            logger.error(f"migrate_device_profiles failed: {e}")
        return updated

    def seed_api_pairs(self) -> int:
        """Seed official API pairs. Idempotent (keyed by api_id).

        Each platform has its own API pairs. The platform determines which
        device catalog is used (android, desktop, ios, macos).
        """
        self._check_open()
        pairs = SEED_API_PAIRS
        created = 0
        try:
            for platform, api_id, api_hash, daily_cap in pairs:
                if self.api_pairs.find_one({"api_id": api_id, "platform": platform}):
                    continue
                lang_pack_map = {"android": "android", "desktop": "tdesktop",
                                  "ios": "ios", "macos": "macos"}
                self.api_pairs.insert_one({
                    "api_id": api_id,
                    "api_hash": api_hash,
                    "platform": platform,
                    "lang_pack": lang_pack_map[platform],
                    "status": "active",
                    "signups_today": 0,
                    "daily_cap": daily_cap,
                    "account_count": 0,
                    "cooldown_until": None,
                    "last_used_at": None,
                })
                created += 1
            logger.info(f"seed_api_pairs: created {created} new rows")
        except Exception as e:
            logger.error(f"seed_api_pairs failed: {e}")
        return created

    def allocate_api_pair(self, platform: Optional[str] = None) -> Optional[dict]:
        """Round-robin allocate an official pair with per-pair caps.

        One pair per 300 accounts, signups_today capped at 400 (150 for
        Telegram X / api_id 21724). Pairs in cooldown are skipped. Returns None
        when no pair is available — caller must fail/re-queue, never fall back
        to CONFIG["API_ID"].
        """
        self._check_open()
        account_cap = int(CONFIG.get("API_PAIR_ACCOUNT_CAP", 300))
        default_daily_cap = int(CONFIG.get("API_PAIR_DAILY_CAP", 400))
        allowed = tuple(CONFIG.get("API_PAIR_PLATFORMS", ("android", "desktop")))
        query = {"status": "active"}
        if platform:
            query["platform"] = platform
        else:
            query["platform"] = {"$in": allowed}
        try:
            candidates = list(self.api_pairs.find(query).sort("last_used_at", 1))
            from datetime import datetime, timezone
            now = datetime.now(timezone.utc)
            for pair in candidates:
                if pair.get("cooldown_until") and pair["cooldown_until"] > now:
                    continue
                if int(pair.get("account_count") or 0) >= account_cap:
                    continue
                cap = int(pair.get("daily_cap") or default_daily_cap)
                if int(pair.get("signups_today") or 0) >= cap:
                    continue
                self.api_pairs.update_one({"_id": pair["_id"]}, {"$set": {
                    "signups_today": int(pair.get("signups_today") or 0) + 1,
                    "account_count": int(pair.get("account_count") or 0) + 1,
                    "last_used_at": now,
                }})
                return pair
        except Exception as e:
            logger.error(f"allocate_api_pair failed: {e}")
        return None

    def mark_api_pair_flood(self, pair_id) -> None:
        """Put a pair into 24h cooldown after ApiIdPublishedFloodError."""
        self._check_open()
        try:
            from datetime import datetime, timedelta, timezone
            self.api_pairs.update_one({"_id": pair_id}, {"$set": {
                "status": "cooldown",
                "cooldown_until": datetime.now(timezone.utc) + timedelta(hours=24),
            }})
        except Exception as e:
            logger.error(f"mark_api_pair_flood failed: {e}")

    def release_api_pair_slot(self, pair_id) -> None:
        """Undo a slot reservation when signup fails before persisting."""
        self._check_open()
        try:
            self.api_pairs.update_one({"_id": pair_id}, {"$inc": {
                "signups_today": -1, "account_count": -1,
            }})
        except Exception as e:
            logger.error(f"release_api_pair_slot failed: {e}")

    def peek_api_pair(self, platform: Optional[str] = None) -> dict:
        """Least-recently-used active seed pair WITHOUT consuming a signup slot.

        For long-lived single clients (the suite bot itself). Stamps
        last_used_at so repeated peeks rotate. Falls back to the first
        SEED_API_PAIRS entry when the collection has no usable pair.
        """
        self._check_open()
        allowed = tuple(CONFIG.get("API_PAIR_PLATFORMS", ("android", "desktop")))
        now = datetime.now(timezone.utc)
        query = {
            "status": "active",
            "platform": platform if platform else {"$in": allowed},
            "$or": [{"cooldown_until": None}, {"cooldown_until": {"$lte": now}}],
        }
        try:
            pair = self.api_pairs.find_one(query, sort=[("last_used_at", ASCENDING)])
            if pair:
                self.api_pairs.update_one(
                    {"_id": pair["_id"]}, {"$set": {"last_used_at": now}})
                return pair
        except Exception as e:
            logger.error(f"peek_api_pair failed: {e}")
        fb_id, fb_hash = seed_pair_for(platform)
        return {"api_id": fb_id, "api_hash": fb_hash, "platform": platform or SEED_API_PAIRS[0][0]}

    def is_api_pair_cooled(self, pair_id) -> bool:
        """True when a pinned pair is in cooldown/flood-retired right now."""
        if pair_id is None:
            return False
        self._check_open()
        try:
            row = self.api_pairs.find_one({"_id": pair_id},
                                          {"status": 1, "cooldown_until": 1})
            if not row:
                return False
            if row.get("status") != "active":
                return True
            until = row.get("cooldown_until")
            return bool(until and until > datetime.now(timezone.utc))
        except Exception as e:
            logger.error(f"is_api_pair_cooled failed: {e}")
            return False

    def pin_account_profile(self, phone: str, profile: dict, pair_id=None, cohort="official", account_id=None) -> bool:
        """Persist the full pinned profile BEFORE any SendCodeRequest.

        fp_seed is always derived from the account _id, never the phone.
        """
        clean_phone = self._normalize(phone)
        if not clean_phone:
            return False
        self._check_open()
        seed = profile.get("fp_seed")
        if not seed:
            aid = account_id
            if aid is None:
                row = self.src_accounts.find_one({"phone": clean_phone}, {"_id": 1})
                aid = row["_id"] if row else None
            if aid is None:
                from bson import ObjectId
                aid = ObjectId()
            seed = f"{FARM_SALT}:{aid}"
        payload = {
            "fp_seed": seed,
            "fp_version": int(profile.get("fp_version") or 0),
            "platform": profile.get("platform"),
            "api_pair_id": pair_id,
            "lang_pack": profile.get("lang_pack"),
            "api_id": profile.get("api_id"),
            "api_hash": profile.get("api_hash"),
            "device_model": profile.get("device_model"),
            "system_version": profile.get("system_version"),
            "app_version": profile.get("app_version"),
            "lang_code": profile.get("lang_code", "en"),
            "system_lang_code": profile.get("system_lang_code", "en-US"),
            "tz_offset": int(profile.get("tz_offset") or 0),
            "cohort": cohort,
        }
        if account_id is not None:
            payload["_id"] = account_id
        try:
            self.src_accounts.update_one({"phone": clean_phone}, {"$set": payload}, upsert=True)
            self._session_cache.invalidate(f"session:{clean_phone}")
            return True
        except Exception as e:
            logger.error(f"pin_account_profile failed for {clean_phone}: {e}")
            return False

    def shuffle_account_device_profiles(self) -> int:
        """Deprecated: device profiles are immutable; this is a no-op."""
        logger.warning("shuffle_account_device_profiles is disabled: device profiles are immutable")
        return 0

    async def shuffle_account_device_profiles_async(self) -> int:
        """Async wrapper kept for backward compatibility; still a no-op."""
        return await asyncio.to_thread(self.shuffle_account_device_profiles)


    def mark_account_failed(
        self, phone: str, error_msg: str, spam_until: Optional[datetime] = None
    ) -> None:
        """Mark account as failed (temporary, recoverable).

        Never overwrites a terminal status (revoked/banned/auth_key_duplicated/...).
        Optional `spam_until` is only stored when explicitly passed; SpamBot
        parks use `park_spam_limited` so a live session is not demoted.
        """
        clean_phone = self._normalize(phone)
        if not clean_phone:
            return
        self._check_open()
        payload = {
            "status": "failed",
            "last_error": str(error_msg)[:500],
            "updated_at": datetime.now(timezone.utc),
            "last_checked_time": datetime.now(timezone.utc),
        }
        if spam_until is not None:
            payload["spam_until"] = spam_until
        try:
            self.src_accounts.update_one(
                {
                    "phone": clean_phone,
                    "status": {"$nin": list(TERMINAL_DB_STATUSES)},
                },
                {"$set": payload},
            )
            self._session_cache.invalidate(f"session:{clean_phone}")
            self._stats_cache.invalidate("status_bar")
        except Exception as e:
            logger.error(f"mark_account_failed error: {e}")

    def park_spam_limited(
        self, phone: str, note: str, hours: float = 24.0
    ) -> None:
        """TAO spam_block: keep the live session, set spam_until for campaign skip."""
        until = datetime.now(timezone.utc) + timedelta(hours=float(hours))
        clean_phone = self._normalize(phone)
        if not clean_phone:
            return
        self._check_open()
        try:
            self.src_accounts.update_one(
                {"phone": clean_phone},
                {"$set": {
                    "spam_until": until,
                    "last_error": str(note)[:500],
                    "last_checked_time": datetime.now(timezone.utc),
                    "last_updated": datetime.now(timezone.utc),
                }},
            )
            self._session_cache.invalidate(f"session:{clean_phone}")
            self._stats_cache.invalidate("status_bar")
        except Exception as e:
            logger.error(f"park_spam_limited error for {clean_phone}: {e}")

    def clear_spam_until(self, phone: str) -> None:
        """SpamBot free as a bird — campaign-eligible again."""
        clean_phone = self._normalize(phone)
        if not clean_phone:
            return
        self._check_open()
        try:
            self.src_accounts.update_one(
                {"phone": clean_phone},
                {"$set": {
                    "spam_until": None,
                    "last_error": "",
                    "last_checked_time": datetime.now(timezone.utc),
                    "last_updated": datetime.now(timezone.utc),
                }},
            )
            self._session_cache.invalidate(f"session:{clean_phone}")
            self._stats_cache.invalidate("status_bar")
        except Exception as e:
            logger.error(f"clear_spam_until error for {clean_phone}: {e}")

    async def park_spam_limited_async(
        self, phone: str, note: str, hours: float = 24.0
    ) -> None:
        return await self._run_sync(self.park_spam_limited, phone, note, hours)

    def park_module_rest(
        self, phone: str, module: str, note: str, hours: float = 24.0
    ) -> None:
        """24h rest for one module only. Does not set SpamBot spam_until.

        Adder rest never blocks dmsender, and the reverse is also true.
        Status stays active (green).
        """
        key = str(module or "").strip().lower()
        field = MODULE_REST_FIELDS.get(key)
        if not field:
            logger.warning("park_module_rest unknown module=%s", module)
            return
        until = datetime.now(timezone.utc) + timedelta(hours=float(hours))
        clean_phone = self._normalize(phone)
        if not clean_phone:
            return
        self._check_open()
        payload = {
            field: until,
            "last_checked_time": datetime.now(timezone.utc),
            "last_updated": datetime.now(timezone.utc),
        }
        note_field = MODULE_REST_NOTES.get(key)
        if note_field:
            payload[note_field] = str(note)[:500]
        try:
            self.src_accounts.update_one(
                {"phone": clean_phone},
                {"$set": payload},
            )
            self._session_cache.invalidate(f"session:{clean_phone}")
            self._stats_cache.invalidate("status_bar")
        except Exception as e:
            logger.error("park_module_rest error for %s module=%s: %s", clean_phone, key, e)

    async def park_module_rest_async(
        self, phone: str, module: str, note: str, hours: float = 24.0
    ) -> None:
        return await self._run_sync(self.park_module_rest, phone, module, note, hours)

    def migrate_legacy_adder_spam_to_module_rest(self) -> Dict[str, int]:
        """Move adder 24h parks off shared spam_until onto adder_rest_until.

        Those accounts stay adder-spam. spam_until is cleared so DM sender
        sees them as free. Real SpamBot parks (last_error SpamBot:...) stay.
        """
        self._check_open()
        now = datetime.now(timezone.utc)
        moved = 0
        skipped_spambot = 0
        try:
            docs = list(self.src_accounts.find({}))
            for doc in docs:
                if not isinstance(doc, dict):
                    continue
                if not is_spam_park_active(doc, now):
                    continue
                note = str(doc.get("last_error") or doc.get("adder_rest_note") or "")
                if not note.startswith("ADDER_REST"):
                    skipped_spambot += 1
                    continue
                phone = self._normalize(doc.get("phone"))
                if not phone:
                    continue
                until = doc.get("spam_until")
                existing = doc.get("adder_rest_until")
                adder_until = until
                if _until_is_future(existing, now) and isinstance(existing, datetime) and isinstance(until, datetime):
                    if existing.tzinfo is None:
                        existing = existing.replace(tzinfo=timezone.utc)
                    if until.tzinfo is None:
                        until = until.replace(tzinfo=timezone.utc)
                    if existing > until:
                        adder_until = existing
                payload = {
                    "adder_rest_until": adder_until,
                    "adder_rest_note": (doc.get("adder_rest_note") or note)[:500],
                    "spam_until": None,
                    "dmsender_rest_until": None,
                    "dmsender_rest_note": "",
                    "last_error": "",
                    "last_checked_time": now,
                    "last_updated": now,
                }
                self.src_accounts.update_one({"phone": phone}, {"$set": payload})
                self._session_cache.invalidate(f"session:{phone}")
                moved += 1
            self._stats_cache.invalidate("status_bar")
            logger.info(
                "migrate_legacy_adder_spam_to_module_rest moved=%s skipped_spambot=%s",
                moved, skipped_spambot,
            )
            return {"moved": moved, "skipped_spambot": skipped_spambot}
        except Exception as e:
            logger.error("migrate_legacy_adder_spam_to_module_rest error: %s", e)
            return {
                "moved": moved,
                "skipped_spambot": skipped_spambot,
                "error": str(e),
            }

    def clear_module_rest(self, phone: str, module: str) -> None:
        key = str(module or "").strip().lower()
        field = MODULE_REST_FIELDS.get(key)
        if not field:
            return
        clean_phone = self._normalize(phone)
        if not clean_phone:
            return
        self._check_open()
        payload = {field: None}
        note_field = MODULE_REST_NOTES.get(key)
        if note_field:
            payload[note_field] = ""
        try:
            self.src_accounts.update_one({"phone": clean_phone}, {"$set": payload})
            self._session_cache.invalidate(f"session:{clean_phone}")
            self._stats_cache.invalidate("status_bar")
        except Exception as e:
            logger.error("clear_module_rest error for %s: %s", clean_phone, e)

    async def clear_spam_until_async(self, phone: str) -> None:
        return await self._run_sync(self.clear_spam_until, phone)
    
    def mark_account_checked(self, phone: str) -> None:
        """Persist last_checked_time=now so the auditor's LRU rotation survives restarts."""
        clean_phone = self._normalize(phone)
        if not clean_phone:
            return
        self._check_open()
        try:
            self.src_accounts.update_one(
                {"phone": clean_phone},
                {"$set": {"last_checked_time": datetime.now(timezone.utc)}}
            )
        except Exception as e:
            logger.error(f"mark_account_checked error for {clean_phone}: {e}")

    async def mark_account_checked_async(self, phone: str) -> None:
        return await self._run_sync(self.mark_account_checked, phone)

    def mark_account_revoked(self, phone: str, system_reason: str) -> None:
        """Mark account as permanently revoked/dead."""
        clean_phone = self._normalize(phone)
        if not clean_phone:
            return
        self._check_open()
        try:
            self.src_accounts.update_one(
                {"phone": clean_phone},
                {"$set": {
                    "status": "revoked",
                    "revocation_reason": str(system_reason)[:500],
                    "last_checked_time": datetime.now(timezone.utc),
                    "revoked_at": datetime.now(timezone.utc),
                }}
            )
            self._session_cache.invalidate(f"session:{clean_phone}")
            self._stats_cache.invalidate("status_bar")
        except Exception as e:
            logger.error(f"mark_account_revoked error: {e}")

    async def mark_account_failed_async(
        self, phone: str, error_msg: str, spam_until: Optional[datetime] = None
    ) -> None:
        """Async-safe account failure marking."""
        return await self._run_sync(
            self.mark_account_failed, phone, error_msg, spam_until,
        )

    async def mark_account_revoked_async(self, phone: str, system_reason: str) -> None:
        """Async-safe account revocation marking."""
        return await self._run_sync(self.mark_account_revoked, phone, system_reason)
    
    def remove_account_permanently(self, phone: str) -> bool:
        """Permanently delete account record."""
        clean_phone = self._normalize(phone)
        if not clean_phone:
            return False
        try:
            res = self.src_accounts.delete_one({"phone": clean_phone})
            self._session_cache.invalidate(f"session:{clean_phone}")
            self._stats_cache.invalidate("status_bar")
            return res.deleted_count > 0
        except Exception:
            return False
    
    # ────────────────────────────────────────────────────────────────
    # 7c. DEVICE PROFILE SHUFFLE
    # ────────────────────────────────────────────────────────────────

    def shuffle_account_device_profiles(self) -> int:
        """Deprecated: device profiles are immutable and seeded at signup.

        Kept as a no-op so older callers do not crash; it never re-rolls a device.
        """
        logger.warning("shuffle_account_device_profiles is disabled: device profiles are immutable")
        return 0

    # ────────────────────────────────────────────────────────────
    # 8. OTP LOGGING & RETRIEVAL
    # ────────────────────────────────────────────────────────────
    
    def log_received_otp(self, phone: str, sender: str, message_text: str) -> None:
        clean_phone = self._normalize(phone)
        if not clean_phone:
            return
        self._check_open()
        try:
            raw = str(message_text or "").strip()
            self.otp_logs.insert_one({
                "phone": clean_phone,
                "sender": str(sender),
                "message_present": bool(raw),
                "message_sha256": self._sha256_hex(raw) if raw else None,
                "timestamp": int(time.time()),
                "date_received": datetime.now(timezone.utc),
            })
        except Exception as e:
            logger.error(
                f"log_received_otp failed for {clean_phone} ({type(e).__name__}): {e}"
            )

    def get_latest_otp(self, phone: str) -> Optional[Dict[str, Any]]:
        clean_phone = self._normalize(phone)
        if not clean_phone:
            return None
        self._check_open()
        try:
            cursor = self.otp_logs.find(
                {"phone": clean_phone}
            ).sort("timestamp", -1).limit(1)
            for doc in cursor:
                doc = dict(doc)
                doc.pop("message", None)
                doc["message"] = OTP_MESSAGE_MASK
                doc.pop("message_raw", None)
                return doc
            return None
        except Exception:
            logger.error(f"get_latest_otp failed for {clean_phone}")
            return None

    async def get_latest_otp_async(self, phone: str) -> Optional[Dict[str, Any]]:
        """Async-safe OTP retrieval (masked)."""
        return await self._run_sync(self.get_latest_otp, phone)

    async def log_received_otp_async(self, phone: str, sender: str, message_text: str) -> None:
        """Async-safe OTP metadata logging."""
        return await self._run_sync(self.log_received_otp, phone, sender, message_text)


    # 9. SCRAPED MEMBERS MANAGEMENT (bulk operations)
    # ────────────────────────────────────────────────────────────
    
    async def save_scraped_members(self, member_list: list, source_group: str) -> int:
        """Bulk upsert scraped members (async thread-safe)."""
        if not member_list:
            return 0
        
        enriched = []
        for m in member_list:
            m["source_group"] = str(source_group)
            m["scraped_at"] = datetime.now(timezone.utc)
            enriched.append(m)
        
        def run_bulk():
            total_affected = 0
            for i in range(0, len(enriched), BULK_BATCH_SIZE):
                batch = enriched[i:i + BULK_BATCH_SIZE]
                operations = [
                    UpdateOne(
                        {"user_id": str(m.get("user_id", m.get("id", "")))},
                        {"$set": m},
                        upsert=True
                    ) for m in batch
                ]
                try:
                    result = self.scraped_members.bulk_write(operations, ordered=False)
                    total_affected += result.upserted_count + result.modified_count
                except BulkWriteError as bwe:
                    total_affected += bwe.details.get("nUpserted", 0) + bwe.details.get("nModified", 0)
            return total_affected

        try:
            return await self._run_sync(run_bulk)
        except Exception as e:
            logger.error(f"❌ bulk_write error: {e}")
            return 0
    
    async def count_scraped_data(self) -> int:
        def run_count(): return self.scraped_members.estimated_document_count()
        return await self._run_sync(run_count)
        
    
    async def clear_scraped_data(self) -> int:
        def run_del(): return self.scraped_members.delete_many({}).deleted_count
        return await self._run_sync(run_del)
    
    async def get_group_stats(self) -> list:
        def run_agg():
            return list(self.scraped_members.aggregate([{"$group": {"_id": "$source_group", "count": {"$sum": 1}}}], allowDiskUse=True))
        return await self._run_sync(run_agg)
    
    async def get_targets_by_group(self, group_name: str) -> list:
        def run_find():
            return list(self.scraped_members.find({"source_group": group_name}))
        return await self._run_sync(run_find)
    
    def _addition_done_identities(self) -> Set[str]:
        """user_id / username keys already successfully added or already in the group."""
        coll = getattr(self, "processed_history", None)
        if coll is None:
            return set()
        try:
            docs = list(
                coll.find({"outcome": {"$in": list(ADDITION_DONE_OUTCOMES)}})
            )
        except Exception as done_exc:
            logger.error("addition_done_identities failed: %s", done_exc)
            return set()
        keys: Set[str] = set()
        for doc in docs:
            if not isinstance(doc, dict):
                continue
            for raw in (
                doc.get("user_identifier"),
                doc.get("user_id"),
                doc.get("username"),
            ):
                token = str(raw or "").strip().lstrip("@").strip()
                if token and token.lower() not in ("none", "null"):
                    keys.add(token)
        return keys

    @staticmethod
    def _member_is_addition_done(member: Any, done_ids: Set[str]) -> bool:
        if not done_ids or not isinstance(member, dict):
            return False
        for raw in (member.get("user_id"), member.get("username")):
            token = str(raw or "").strip().lstrip("@").strip()
            if token and token in done_ids:
                return True
        return False

    def _iter_unprocessed_scraped_members(self):
        done_ids = self._addition_done_identities()
        cursor = self.scraped_members.find({})
        batch = getattr(cursor, "batch_size", None)
        if callable(batch):
            cursor = batch(CURSOR_BATCH_SIZE)
        for member in cursor:
            if not self._member_is_addition_done(member, done_ids):
                yield member

    async def _run_sync_retry(self, func, *args, attempts: int = 3, **kwargs):
        last_exc: Optional[BaseException] = None
        for attempt in range(1, max(1, int(attempts)) + 1):
            try:
                return await self._run_sync(func, *args, **kwargs)
            except Exception as exc:
                last_exc = exc
                logger.error(
                    "%s failed attempt=%s/%s | %s",
                    getattr(func, "__name__", "mongo_op"), attempt, attempts, exc,
                )
                if attempt < attempts:
                    await asyncio.sleep(0.5 * attempt)
        raise last_exc

    async def fetch_unprocessed_scraped_pool(self) -> list:
        """Return scraped members not yet successfully added / already in group.

        Scrape rows stay in scraped_members. success_added and already_member
        are hidden from new campaigns so they are not invited or shown again.
        Connection blips must not look like an empty scrape.
        """
        def run_find():
            return list(self._iter_unprocessed_scraped_members())
        return await self._run_sync_retry(run_find)

    def purge_scraped_repository(self) -> int:
        """Alias for clear_scraped_data."""
        return self.clear_scraped_data()

    def log_addition_state(self, user_id: str, username: str, outcome: str) -> None:
        """Log member addition outcome keyed by user_id (username is metadata)."""
        uid = str(user_id or "").strip()
        uname = str(username or "").strip()
        identity = uid if uid and uid not in ("None", "0") else uname
        if not identity:
            return
        try:
            self.processed_history.update_one(
                {"user_identifier": str(identity)},
                {"$set": {
                    "user_identifier": str(identity),
                    "user_id": str(uid),
                    "username": str(uname),
                    "outcome": str(outcome),
                    "timestamp": int(time.time()),
                    "date_recorded": datetime.now(timezone.utc),
                }},
                upsert=True
            )
        except Exception as e:
            logger.error(f"log_addition_state failed: {e}")

    def log_addition_states_bulk(self, rows: List[Tuple[str, str, str]]) -> int:
        """Bulk upsert processed_history. rows = (user_id, username, outcome)."""
        if not rows:
            return 0
        ops: List[UpdateOne] = []
        now = datetime.now(timezone.utc)
        ts = int(time.time())
        for user_id, username, outcome in rows:
            uid = str(user_id or "").strip()
            uname = str(username or "").strip()
            identity = uid if uid and uid not in ("None", "0") else uname
            if not identity:
                continue
            ops.append(UpdateOne(
                {"user_identifier": str(identity)},
                {"$set": {
                    "user_identifier": str(identity),
                    "user_id": str(uid),
                    "username": str(uname),
                    "outcome": str(outcome),
                    "timestamp": ts,
                    "date_recorded": now,
                }},
                upsert=True,
            ))
        if not ops:
            return 0
        written = 0
        try:
            for i in range(0, len(ops), BULK_BATCH_SIZE):
                batch = ops[i:i + BULK_BATCH_SIZE]
                self.processed_history.bulk_write(batch, ordered=False)
                written += len(batch)
        except Exception as e:
            logger.error("log_addition_states_bulk failed: %s", e)
        return written

    def count_addition_outcomes(self, *outcomes: str) -> int:
        """Count processed_history rows with any of the given outcomes."""
        coll = getattr(self, "processed_history", None)
        if coll is None or not outcomes:
            return 0
        wanted = [str(o) for o in outcomes if str(o).strip()]
        if not wanted:
            return 0
        query = {"outcome": {"$in": wanted}}
        try:
            counter = getattr(coll, "count_documents", None)
            if callable(counter):
                return int(counter(query) or 0)
            return sum(1 for _ in coll.find(query))
        except Exception as count_exc:
            logger.error("count_addition_outcomes failed: %s", count_exc)
            return 0
    
    # ────────────────────────────────────────────────────────────
    # 10. TELEMETRY
    # ────────────────────────────────────────────────────────────
    
    def log_system_event(self, event_type: str, details: str, severity: str = "info") -> None:
        """Log system telemetry event (non-blocking on failure)."""
        try:
            self.telemetry.insert_one({
                "timestamp": datetime.now(timezone.utc),
                "event_type": str(event_type),
                "details": str(details)[:1000],
                "severity": str(severity),
            })
        except Exception as e:
            logger.error(f"log_system_event failed: {e}")
    
    # ────────────────────────────────────────────────────────────
    # 11. LOCAL SESSION RELOAD (vars.txt + .session files)
    # ────────────────────────────────────────────────────────────
    
    def resolve_session_path(self, phone: str, sessions_dir: pathlib.Path) -> Optional[pathlib.Path]:
        """Flexible matching system for session files."""
        normalized = self._normalize(phone)
        candidates = [
            sessions_dir / f"{normalized}.session",
            sessions_dir / f"+{normalized}.session",
        ]
        for candidate in candidates:
            if candidate.exists():
                return candidate
        
        for file in sessions_dir.glob("*.session"):
            cleaned_stem = re.sub(r'[^\d]', '', file.stem)
            if cleaned_stem and (cleaned_stem in normalized or normalized in cleaned_stem):
                return file
        return None
    
    def parse_vars_txt(self, vars_path: str = "vars.txt") -> dict:
        """Parse vars.txt with pickle and text fallback. Returns {phone: {api_id, api_hash}}."""
        vars_map = {}
        path = pathlib.Path(vars_path)
        if not path.exists() or path.stat().st_size == 0:
            return vars_map
        
        # Binary Pickle Parser
        try:
            with open(path, "rb") as bf:
                while True:
                    try:
                        data_object = pickle.load(bf)
                    except EOFError:
                        break
                    except Exception:
                        if vars_map: break
                        raise
                    
                    def add_record(raw_api_id, raw_api_hash, raw_phone):
                        phone = self._normalize(str(raw_phone))
                        if not phone: return False
                        try:
                            api_id = int(raw_api_id)
                        except (ValueError, TypeError):
                            return False
                        vars_map[phone] = {"api_id": api_id, "api_hash": str(raw_api_hash).strip()}
                        return True
                    
                    if isinstance(data_object, dict):
                        for raw_phone, creds in data_object.items():
                            if isinstance(creds, dict):
                                add_record(creds.get("api_id"), creds.get("api_hash"), raw_phone)
                            else:
                                add_record(data_object.get("api_id"), data_object.get("api_hash"), raw_phone)
                        continue
                    
                    if isinstance(data_object, (list, tuple)):
                        if len(data_object) == 3 and not any(isinstance(item, (list, tuple, dict)) for item in data_object):
                            add_record(data_object[0], data_object[1], data_object[2])
                        elif len(data_object) % 3 == 0 and all(not isinstance(item, (list, tuple, dict)) for item in data_object):
                            for idx in range(0, len(data_object), 3):
                                add_record(data_object[idx], data_object[idx + 1], data_object[idx + 2])
                        elif all(isinstance(item, (list, tuple)) and len(item) >= 3 for item in data_object):
                            for item in data_object:
                                add_record(item[0], item[1], item[2])
            if vars_map: return vars_map
        except Exception:
            pass
        
        # Text Parser (fallback)
        for enc in ("utf-8", "utf-8-sig", "latin-1"):
            try:
                with open(path, "r", encoding=enc, errors="ignore") as f:
                    for line in f:
                        cleaned_line = line.replace("\x00", "").strip()
                        if not cleaned_line or cleaned_line.startswith("#"):
                            continue
                        parts = [p.strip() for p in cleaned_line.split(",")]
                        if len(parts) >= 3:
                            phone = self._normalize(parts[0])
                            if phone:
                                try:
                                    vars_map[phone] = {
                                        "api_id": int(parts[1]),
                                        "api_hash": str(parts[2]).strip()
                                    }
                                except (ValueError, IndexError):
                                    continue
                break
            except Exception:
                continue
        
        return vars_map
    
    async def reload_local_accounts(
        self, event=None,
        sessions_dir: str = "sessions",
        vars_path: str = "vars.txt",
        json_2fa_path: str = "twofa_passwords.json"
    ) -> dict:
        try:
            migration_mod = importlib.import_module("session_migration")  # pyright: ignore[reportMissingImports]
            migrate_local_sessions = getattr(migration_mod, "migrate_local_sessions")
        except (ImportError, AttributeError):
            # session_migration module was removed in the resource_manager
            # consolidation; report gracefully instead of crashing.
            return {
                "staged": 0, "migrated": 0, "failed": 0, "skipped": 0,
                "errors": ["session_migration module not found — local reload is disabled"],
            }

        return await migrate_local_sessions(
            db=self,
            event=event,
            sessions_dir=sessions_dir,
            vars_path=vars_path,
            json_2fa_path=json_2fa_path,
        )
    
    # ────────────────────────────────────────────────────────────
    # 12. STATUS BAR CACHE (for UI)
    # ────────────────────────────────────────────────────────────
    
    def compute_status_bar_data(self) -> dict:
        
        try:
            pipeline = [
                {"$group": {
                    "_id": "$status",
                    "count": {"$sum": 1}
                }}
            ]
            results = list(self.src_accounts.aggregate(pipeline, allowDiskUse=True))
            
            total = 0
            active_cnt = 0
            revoked_cnt = 0
            pending_cnt = 0
            failed_cnt = 0
            
            for r in results:
                status = r.get("_id", "")
                count = r.get("count", 0)
                total += count
                if status == "active":
                    active_cnt = count
                elif status in PERMANENT_DEAD_STATUSES or status in (
                    "revoked", "quarantined", "permanently_failed",
                ):
                    revoked_cnt += count
                elif status in ("pending", "2fa_required"):
                    pending_cnt += count
                elif status in RECOVERABLE_HEALTH_STATUSES:
                    failed_cnt += count
                else:
                    pending_cnt += count
            
            return {
                "total": total,
                "active": active_cnt,
                "revoked": revoked_cnt,
                "pending": pending_cnt,
                "failed": failed_cnt,
            }
        except Exception as e:
            logger.error(f"compute_status_bar_data error: {e}")
            return {"total": 0, "active": 0, "revoked": 0, "pending": 0, "failed": 0}
        
        
    async def fetch_unprocessed_scraped_pool_paginated(self, skip: int, limit: int) -> list:
        """Page members that are still pending add. Skip already-added rows."""
        skip_n = max(0, int(skip))
        limit_n = max(1, int(limit))

        def run_find():
            self._ensure_connection()
            out: List[Any] = []
            kept = 0
            for member in self._iter_unprocessed_scraped_members():
                if kept < skip_n:
                    kept += 1
                    continue
                out.append(member)
                if len(out) >= limit_n:
                    break
            return out

        return await self._run_sync_retry(run_find)

    def close(self):
        """Close MongoDB connection gracefully (idempotent, PATCH #9)."""
        if getattr(self, "_closed", False):
            return
        self._closed = True
        try:
            if hasattr(self, 'client') and self.client:
                self.client.close()
                logger.info("MongoDB connection closed.")
        except AutoReconnect:
            logger.warning("MongoDB already disconnected on close (ignored).")
        except Exception as e:
            logger.error(f"Error closing MongoDB: {e}")

    # ────────────────────────────────────────────────────────────────
    # FLOOD TRACKING & QUARANTINE
    # ────────────────────────────────────────────────────────────────
    def get_flood(self, phone: str) -> Dict[str, Any]:
        """Get flood tracking document for an account."""
        clean_phone = self._normalize(phone)
        if not clean_phone:
            return {}
        self._check_open()
        # NOTE: projecting both "flood" and "flood.<field>" paths in one
        # projection raises Mongo OperationFailure 31249 (path collision).
        doc = self.src_accounts.find_one(
            {"phone": clean_phone},
            {"flood": 1}
        )
        return doc.get("flood", {}) if doc else {}

    def set_flood(self, phone: str, flood_doc: Dict[str, Any]) -> None:
        """Update flood tracking document for an account."""
        clean_phone = self._normalize(phone)
        if not clean_phone:
            return
        self._check_open()
        self.src_accounts.update_one(
            {"phone": clean_phone},
            {"$set": {"flood": flood_doc}},
        )
        self._session_cache.invalidate(f"session:{clean_phone}")

    def quarantine(self, phone: str, reason: str) -> None:
        """Permanently quarantine an account (status -> quarantined)."""
        clean_phone = self._normalize(phone)
        if not clean_phone:
            return
        self._check_open()
        self.src_accounts.update_one(
            {"phone": clean_phone},
            {"$set": {
                "status": "quarantined",
                "revocation_reason": reason,
                "last_updated": datetime.now(timezone.utc),
            }},
        )
        self._session_cache.invalidate(f"session:{clean_phone}")
        self._stats_cache.invalidate("status_bar")
        logger.warning(f"Account {clean_phone} quarantined: {reason}")

    # ────────────────────────────────────────────────────────────────
    # OPS DAILY CAPS (per account, per day)
    # ────────────────────────────────────────────────────────────────
    def get_ops(self, phone: str, day_key: str) -> Dict[str, int]:
        """Get daily ops counters for an account."""
        clean_phone = self._normalize(phone)
        if not clean_phone:
            return {"adds": 0, "dms": 0}
        self._check_open()
        doc = self.src_accounts.find_one(
            {"phone": clean_phone},
            {f"ops.{day_key}": 1}
        )
        return doc.get("ops", {}).get(day_key, {"adds": 0, "dms": 0}) if doc else {"adds": 0, "dms": 0}

    def increment_ops(self, phone: str, day_key: str, adds: int = 0, dms: int = 0) -> Dict[str, int]:
        """Increment daily ops counters atomically."""
        clean_phone = self._normalize(phone)
        if not clean_phone:
            return {"adds": 0, "dms": 0}
        self._check_open()
        inc = {}
        if adds:
            inc[f"ops.{day_key}.adds"] = adds
        if dms:
            inc[f"ops.{day_key}.dms"] = dms
        if not inc:
            return self.get_ops(phone, day_key)
        self.src_accounts.update_one(
            {"phone": clean_phone},
            {"$inc": inc, "$set": {"last_updated": datetime.now(timezone.utc)}},
        )
        return self.get_ops(phone, day_key)

    def check_daily_cap(self, phone: str, day_key: str, cap_type: str) -> bool:
        """Check if account has remaining capacity for type ('adds' or 'dms')."""
        caps = {"adds": CONFIG.get("ADDER_DAILY_CAP", 50), "dms": CONFIG.get("DM_DAILY_CAP", 25)}
        cap = caps.get(cap_type, 999)
        if cap <= 0:
            return True
        ops = self.get_ops(phone, day_key)
        return ops.get(cap_type, 0) < cap

    # ────────────────────────────────────────────────────────────────
    # GROUP METADATA (for adder preflight & wall tracking)
    # ────────────────────────────────────────────────────────────────
    # TLObject (full_chat) Mongo me encode nahi hota — upsert se pehle drop.
    _GROUP_META_DROP = ("_id", "full_chat")

    def upsert_group_meta(self, peer_id: int, data: Dict[str, Any]) -> None:
        """Insert or update group metadata (drops non-BSON fields)."""
        if not peer_id:
            return
        self._check_open()
        clean = {k: v for k, v in (data or {}).items() if k not in self._GROUP_META_DROP}
        clean.pop("peer_id", None)
        payload = {**clean, "peer_id": peer_id, "updated_at": datetime.now(timezone.utc)}
        self.groups.update_one(
            {"peer_id": peer_id},
            {"$set": payload, "$setOnInsert": {"created_at": datetime.now(timezone.utc)}},
            upsert=True,
        )

    def get_group_meta(self, peer_id: int) -> Optional[Dict[str, Any]]:
        """Get group metadata."""
        if not peer_id:
            return None
        self._check_open()
        return self.groups.find_one({"peer_id": peer_id})

    def mark_group_wall_hit(self, peer_id: int, invite_link: str = "") -> None:
        """Mark group as having hit the 200-member wall."""
        if not peer_id:
            return
        self._check_open()
        self.groups.update_one(
            {"peer_id": peer_id},
            {"$set": {
                "wall_hit_at": datetime.now(timezone.utc),
                "invite_link": invite_link,
                "can_add": False,
            }},
        )

    # ────────────────────────────────────────────────────────────────
    # JOB LOCK (one job type per account per day)
    # ────────────────────────────────────────────────────────────────
    def take_job_lock(self, phone: str, job_type: str, day_key: str) -> bool:
        """Atomic. Succeeds if no lock, stale lock (different day), or same job type."""
        clean_phone = self._normalize(phone)
        if not clean_phone:
            return False
        self._check_open()
        res = self.src_accounts.find_one_and_update(
            {"phone": clean_phone,
             "$or": [
                 {"job_lock.day_key": {"$ne": day_key}},
                 {"job_lock.type": job_type}
             ]},
            {"$set": {"job_lock": {"type": job_type, "day_key": day_key, "at": time.time()}}},
            return_document=False,
        )
        return res is not None

    def job_locked(self, doc: dict, day_key: str) -> Optional[str]:
        """Returns the blocking job type, or None."""
        lk = (doc or {}).get("job_lock") or {}
        if lk.get("day_key") != day_key:
            return None
        return lk.get("type")

    def clear_job_lock(self, phone: str) -> None:
        """Clear job lock (used for testing/admin)."""
        clean_phone = self._normalize(phone)
        if not clean_phone:
            return
        self._check_open()
        self.src_accounts.update_one(
            {"phone": clean_phone},
            {"$unset": {"job_lock": ""}},
        )

    # ────────────────────────────────────────────────────────────────
    # LINK JOBS (next-day invite link distribution)
    # ────────────────────────────────────────────────────────────────
    def queue_link_job(self, group_id: int, invite_link: str, due_day: str, context: str = "") -> None:
        """Queue a link job for next-day distribution."""
        if not group_id or not invite_link:
            return
        self._check_open()
        self.link_jobs.update_one(
            {"group_id": group_id, "due_day": due_day},
            {"$setOnInsert": {
                "group_id": group_id,
                "invite_link": invite_link,
                "due_day": due_day,
                "status": "queued",
                "context": context,
                "created_at": datetime.now(timezone.utc),
            }},
            upsert=True,
        )

    def claim_link_job(self, day_key: str) -> Optional[dict]:
        """Atomically claim a queued link job for today."""
        self._check_open()
        job = self.link_jobs.find_one_and_update(
            {"due_day": day_key, "status": "queued"},
            {"$set": {"status": "running", "started_at": datetime.now(timezone.utc)}},
            return_document=True,
        )
        return job

    def complete_link_job(self, group_id: int, day_key: str) -> None:
        """Mark link job as done."""
        self._check_open()
        self.link_jobs.update_one(
            {"group_id": group_id, "due_day": day_key},
            {"$set": {"status": "done", "completed_at": datetime.now(timezone.utc)}},
        )

    def get_link_job(self, group_id: int, day_key: str) -> Optional[dict]:
        """Get link job by group and day."""
        self._check_open()
        return self.link_jobs.find_one({"group_id": group_id, "due_day": day_key})

    def link_targets(self, group_id: int, day_key: str = "") -> List[Dict[str, Any]]:
        """DM-ready scraped members of this group that were never added.

        Source key = link job `context` (the resolved @group handle written at
        wall-hit time). success_added / already_member are excluded.
        """
        self._check_open()
        source_group = ""
        if day_key:
            job = self.link_jobs.find_one({"group_id": group_id, "due_day": day_key})
            source_group = str((job or {}).get("context") or "").strip()
        if not source_group:
            return []
        done_ids = self._addition_done_identities()
        out: List[Dict[str, Any]] = []
        seen: Set[str] = set()
        for m in self.scraped_members.find({"source_group": source_group}):
            if self._member_is_addition_done(m, done_ids):
                continue
            if not (m.get("phone") or scraper_username_safe(m.get("username"))):
                continue
            _digits = _norm_phone(m.get("phone"))
            if len(_digits) == 10 and _digits[0] in "6789":
                _digits = "91" + _digits  # E.164-equivalent key across formats
            key = _digits or scraper_username_safe(m.get("username")).lower()
            if not key or key in seen:
                continue
            seen.add(key)
            out.append({
                "user_id": m.get("user_id"),
                "username": m.get("username"),
                "phone": m.get("phone"),
                "first_name": m.get("first_name", "") or "Friend",
                "last_name": m.get("last_name", ""),
            })
        return out