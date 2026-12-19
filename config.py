#!/usr/bin/env python3
"""
Filename: config.py
"""

import os
import sys
import re
import logging
from typing import Dict, Any, Optional, List, Tuple
from dataclasses import dataclass, field, asdict
from dotenv import load_dotenv

load_dotenv()

logger = logging.getLogger("SuiteConfig")

# ────────────────────────────────────────────────────────────────
# 1. HELPER: Environment-aware coercers with validation
# ────────────────────────────────────────────────────────────────

def _env_int(key: str, default: int, min_val: Optional[int] = None, max_val: Optional[int] = None) -> int:
    """Read integer from env with bounds clamping."""
    raw = os.environ.get(key)
    if raw is None:
        return default
    try:
        val = int(raw.strip())
    except (ValueError, TypeError):
        logger.warning(f"⚠️ Env {key!r} = {raw!r} is not a valid int, using default {default}")
        return default
    if min_val is not None:
        val = max(val, min_val)
    if max_val is not None:
        val = min(val, max_val)
    return val


def _env_str(key: str, default: str) -> str:
    """Read string from env with trim."""
    raw = os.environ.get(key)
    return raw.strip() if raw else default


def _env_float(key: str, default: float) -> float:
    """Read float from env."""
    raw = os.environ.get(key)
    if raw is None:
        return default
    try:
        return float(raw.strip())
    except (ValueError, TypeError):
        return default


def _env_bool(key: str, default: bool) -> bool:
    """Read boolean from env (true/1/yes = True)."""
    raw = os.environ.get(key)
    if raw is None:
        return default
    return raw.strip().lower() in ("true", "1", "yes", "y", "on")


def _validate_required(key: str, value: Any, display_name: str) -> None:
    """Log a fatal warning if a critical config value is missing/placeholder."""
    if not value or (isinstance(value, str) and len(value) < 4):
        logger.warning(
            f"⚠️ CRITICAL: {display_name} ({key}) appears incomplete or missing. "
            f"Set environment variable {key} or update CONFIG."
        )


# ────────────────────────────────────────────────────────────────
# 2. TYPED SUBCONFIG DATACLASSES FOR PERFORMANCE TUNING
# ────────────────────────────────────────────────────────────────

@dataclass
class PoolConfig:
    max_pool_size: int = field(default_factory=lambda: _env_int("MAX_POOL_SIZE", 50, 10, 500))
    max_pool_absolute: int = field(default_factory=lambda: _env_int("MAX_POOL_ABSOLUTE", 200, 20, 1000))
    status_bar_cache_ttl: int = field(default_factory=lambda: _env_int("STATUS_BAR_CACHE_TTL", 30, 5, 300))
    pool_cleanup_max_idle: int = field(default_factory=lambda: _env_int("POOL_CLEANUP_MAX_IDLE", 3600, 300, 14400))
    auth_state_ttl: int = field(default_factory=lambda: _env_int("AUTH_STATE_TTL", 600, 60, 1800))
    client_timeout: float = field(default_factory=lambda: _env_float("CLIENT_TIMEOUT", 10.0))
    connect_timeout: float = field(default_factory=lambda: _env_float("CONNECT_TIMEOUT", 15.0))

@dataclass
class AuditorConfig:
    """Background session auditor tuning."""
    batch_size: int = field(default_factory=lambda: _env_int("AUDITOR_BATCH_SIZE", 10, 1, 100))
    batch_stagger: int = field(default_factory=lambda: _env_int("AUDITOR_BATCH_STAGGER", 15, 5, 120))
    cooldown_min: int = field(default_factory=lambda: _env_int("AUDITOR_COOLDOWN_MIN", 300, 60, 3600))
    cooldown_max: int = field(default_factory=lambda: _env_int("AUDITOR_COOLDOWN_MAX", 600, 120, 7200))
    recheck_minutes: int = field(default_factory=lambda: _env_int("AUDITOR_RECHECK_MINUTES", 720, 30, 2880))
    concurrency: int = field(default_factory=lambda: _env_int("AUDITOR_CONCURRENCY", 1, 1, 10))
    enabled: bool = field(default_factory=lambda: _env_bool("AUDITOR_ENABLED", False))

@dataclass
class AdderConfig:
    """Member adder rate-limit & burst protection."""
    max_workers: int = field(default_factory=lambda: _env_int("ADDER_MAX_WORKERS", 90, 1, 100))
    max_worker_sessions: int = field(default_factory=lambda: _env_int("ADDER_MAX_WORKER_SESSIONS", 90, 1, 100))
    batch_size: int = field(default_factory=lambda: _env_int("ADDER_BATCH_SIZE", 10, 1, 50))
    max_concurrent_batches: int = field(default_factory=lambda: _env_int("ADDER_MAX_CONCURRENT_BATCHES", 2, 1, 20))
    max_live_accounts: int = field(default_factory=lambda: _env_int("ADDER_MAX_LIVE_ACCOUNTS", 12, 1, 20))
    human_add_interval: Tuple[int, int] = (25, 45)
    burst_add_limit: int = field(default_factory=lambda: _env_int("ADDER_BURST_ADD_LIMIT", 6, 1, 20))
    burst_cooldown: Tuple[int, int] = (30, 50)
    progress_interval: int = field(default_factory=lambda: _env_int("ADDER_PROGRESS_UPDATE_INTERVAL", 8, 2, 30))
    account_launch_delay: Tuple[int, int] = (8, 15)

@dataclass
class MongoConfig:
    """MongoDB connection & pool tuning."""
    min_pool_size: int = field(default_factory=lambda: _env_int("MONGO_MIN_POOL_SIZE", 5, 1, 50))
    max_pool_size: int = field(default_factory=lambda: _env_int("MONGO_MAX_POOL_SIZE", 100, 10, 500))
    max_idle_time_ms: int = field(default_factory=lambda: _env_int("MONGO_MAX_IDLE_MS", 300000, 60000, 600000))  # 5 min
    wait_queue_timeout_ms: int = field(default_factory=lambda: _env_int("MONGO_WAIT_QUEUE_MS", 10000, 1000, 60000))
    connect_timeout_ms: int = field(default_factory=lambda: _env_int("MONGO_CONNECT_TIMEOUT_MS", 10000, 2000, 30000))
    server_selection_timeout_ms: int = field(default_factory=lambda: _env_int("MONGO_SERVER_SEL_TIMEOUT_MS", 10000, 2000, 60000))
    retry_writes: bool = field(default_factory=lambda: _env_bool("MONGO_RETRY_WRITES", True))
    retry_reads: bool = field(default_factory=lambda: _env_bool("MONGO_RETRY_READS", True))
    compressors: str = field(default_factory=lambda: _env_str("MONGO_COMPRESSORS", "zlib"))
    zlib_compression_level: int = field(default_factory=lambda: _env_int("MONGO_ZLIB_LEVEL", 5, 1, 9))


# ────────────────────────────────────────────────────────────────
# 3. MASTER CONFIG DICT (backward-compatible with existing code)
# ────────────────────────────────────────────────────────────────

# ── CORE CREDENTIALS ──
# Telegram API id/hash intentionally NOT here: account logins rotate through
# the DB seed pairs (database.SEED_API_PAIRS / allocate_api_pair). No env pair.
CONFIG: Dict[str, Any] = {
    "BOT_TOKEN": _env_str("BOT_TOKEN", ""),

    # ── Admin ──
    "ADMIN_ID": _env_str("ADMIN_ID", ""),

    # ── Web API security ──
    # Token required to call any /console/api/* route (Authorization: Bearer or
    # X-API-Token header). Unset -> requests are rejected with 503 until the
    # operator configures it. NEVER leave the REST console unauthenticated.
    "WEB_API_TOKEN": _env_str("WEB_API_TOKEN", ""),

    # ── Worker Identity ──
    "WORKER_NODE_ID": _env_str("WORKER_NODE_ID", "worker_01"),

    # ── Batch Sequencing ──
    "BATCH_SEQUENCE_START": _env_int("BATCH_START", 0, 0),
    "BATCH_SEQUENCE_END": _env_int("BATCH_END", 250, 1),

    # ── Timeouts & Retries ──
    "CONNECTION_TIMEOUT": _env_float("CONNECTION_TIMEOUT", 15.0),
    "API_REQUEST_RETRIES": _env_int("API_RETRIES", 3, 1, 10),

    # ── API PAIR ROTATION ──────────────────────────────────────────────
    "API_PAIR_PLATFORMS": ("android", "desktop", "ios", "macos"),
    "API_PAIR_ACCOUNT_CAP": 300,
    "API_PAIR_DAILY_CAP": 400,
    "FARM_SALT": "farm-a-2026",

    # ── Anti-Ban / Rate-Limiting ──
    "ACCOUNT_LAUNCH_DELAY": (8, 15),
    "HUMAN_ADD_INTERVAL": (25, 45),
    "BURST_ADD_LIMIT": _env_int("BURST_ADD_LIMIT", 5, 1, 20),
    "BURST_COOLDOWN_TIME": (60, 120),
    "LOOP_KEEP_ALIVE": (30, 45),

    # ── Proxy Provider Routing ──
    # Default provider for all modules. Specific modules can be routed to the
    # free public proxy scraper via FREE_PROXY_MODULES.
    "DEFAULT_PROXY_PROVIDER": _env_str("DEFAULT_PROXY_PROVIDER", "free"),
    "FREE_PROXY_MODULES": frozenset(
        {m.strip() for m in (_env_str("FREE_PROXY_MODULES", "login,auditor,adder,dmsender")).split(",") if m.strip()}
    ),
    # Login ALWAYS uses the free pool; campaigns may never dip into its reserve.
    "LOGIN_PROXY_PROVIDER": _env_str("LOGIN_PROXY_PROVIDER", "custom"),
    "LOGIN_RESERVED_PROXIES": _env_int("LOGIN_RESERVED_PROXIES", 5, 0, 30),
    # ── Bucket / Window Scheduler Config ──
    "TARGET_COUNTRIES": _env_str("TARGET_COUNTRIES", "IN,BD,ID,PK,US,GB"),
    "BUCKET_TARGET_LIVE": _env_int("BUCKET_TARGET_LIVE", 8, 2, 40),
    "BUCKET_ACCOUNTS_PER_PROXY": _env_int("BUCKET_ACCOUNTS_PER_PROXY", 3, 1, 5),
    "BUCKET_COOLDOWN_MIN_SECONDS": _env_float("BUCKET_COOLDOWN_MIN_SECONDS", 900.0),
    "BUCKET_COOLDOWN_MAX_SECONDS": _env_float("BUCKET_COOLDOWN_MAX_SECONDS", 1800.0),
    "PROXY_LEASE_STALE_TTL": _env_float("PROXY_LEASE_STALE_TTL", 1800.0),
    "SESSION_WINDOW_MIN_SECONDS": _env_int("SESSION_WINDOW_MIN_SECONDS", 1080),
    "SESSION_WINDOW_MAX_SECONDS": _env_int("SESSION_WINDOW_MAX_SECONDS", 1680),
    "PROXY_ACCOUNTS_PER_PROXY": _env_int("PROXY_ACCOUNTS_PER_PROXY", 3, 1, 5),
    "ASN_ENRICH_BATCH": _env_int("ASN_ENRICH_BATCH", 100, 10, 500),
    "ASN_ENRICH_RPM": _env_int("ASN_ENRICH_RPM", 40, 10, 200),
    "ALLOW_HOSTING": _env_bool("ALLOW_HOSTING", False),
    # ── Free Proxy Sources (bucket-aware) ──
    "FREE_PROXY_REFRESH_HOURS": _env_int("FREE_PROXY_REFRESH_HOURS", 12, 1, 168),
    "FREE_PROXY_TIMEOUT_SECONDS": _env_int("FREE_PROXY_TIMEOUT_SECONDS", 8, 1, 30),
    "FREE_PROXY_TEST_TIMEOUT_SECONDS": _env_int("FREE_PROXY_TEST_TIMEOUT_SECONDS", 5, 1, 30),
    "FREE_PROXY_TEST_WORKERS": _env_int("FREE_PROXY_TEST_WORKERS", 24, 4, 100),
    "FREE_PROXY_FETCH_WORKERS": _env_int("FREE_PROXY_FETCH_WORKERS", 6, 1, 20),
    # Bound background proxy validation. A full scrape can contain ~19k
    # candidates, but the live pool only needs a small reserve; testing every
    # candidate on every refresh wastes sockets, CPU and egress.
    "FREE_PROXY_MAX_TEST_CANDIDATES": _env_int("FREE_PROXY_MAX_TEST_CANDIDATES", 600, 50, 5000),
    "FREE_PROXY_TARGET_WORKING": _env_int("FREE_PROXY_TARGET_WORKING", 40, 5, 200),
    # Pool sizing rule: keep usable free proxies at ~120% of usable accounts.
    # The lease manager recomputes this from MongoDB periodically and tops
    # up only when the pool is below target.
    "FREE_PROXY_TARGET_RATIO": _env_float("FREE_PROXY_TARGET_RATIO", 1.20),
    "FREE_PROXY_MIN_WORKING": _env_int("FREE_PROXY_MIN_WORKING", 10, 1, 200),
    "FREE_PROXY_MAINTENANCE_INTERVAL_SECONDS": _env_int(
        "FREE_PROXY_MAINTENANCE_INTERVAL_SECONDS", 60, 15, 3600
    ),
    "FREE_PROXY_CONFIRM_ROUNDS": _env_int("FREE_PROXY_CONFIRM_ROUNDS", 0, 0, 2),
    "FREE_PROXY_HOT_CACHE": _env_str("FREE_PROXY_HOT_CACHE", "hot_proxies.json"),
    "FREE_PROXY_SOURCES": _env_str(
        "FREE_PROXY_SOURCES",
        # --- country-parameterised, expanded per TARGET_COUNTRIES ({cc} = ISO-2) ---
        "https://api.proxyscrape.com/v2/?request=getproxies&protocol=socks5&country={cc},"
        "https://www.proxy-list.download/api/v1/get?type=socks5&country={cc},"
        "https://proxylist.geonode.com/api/proxy-list?limit=200&protocols=socks5&country={cc},"
        "https://raw.githubusercontent.com/proxifly/free-proxy-list/main/proxies/countries/{cc}/data.txt,"
        # --- re-validated every 30 min ---
        "https://raw.githubusercontent.com/proxmint/free-proxy-list/main/proxies/all.txt,"
        # --- geolocation-annotated ---
        "https://raw.githubusercontent.com/monosans/proxy-list/main/proxies_geolocation/socks5.txt,"
        # --- high-volume SOCKS5 mirrors ---
        "https://raw.githubusercontent.com/monosans/proxy-list/main/proxies/socks5.txt,"
        "https://raw.githubusercontent.com/zloi-user/hideip.me/main/socks5.txt,"
        "https://raw.githubusercontent.com/ALIILAPRO/Proxy/main/socks5.txt,"
        "https://raw.githubusercontent.com/proxifly/free-proxy-list/main/proxies/all/data.txt,"
        # --- HTTP fallback (2 only) ---
        "https://raw.githubusercontent.com/TheSpeedX/PROXY-List/master/http.txt,"
        "https://api.proxyscrape.com/v2/?request=getproxies&protocol=http&country={cc}",
    ),

    # Custom dashboard proxies live in DB (suite_settings) — no env keys.
    "MAX_POOL_SIZE": _env_int("MAX_POOL_SIZE", 50, 10, 500),
    "MAX_POOL_ABSOLUTE": _env_int("MAX_POOL_ABSOLUTE", 200, 20, 1000),
    "STATUS_BAR_CACHE_TTL": _env_int("STATUS_BAR_CACHE_TTL", 30, 5, 300),
    "POOL_CLEANUP_MAX_IDLE": _env_int("POOL_CLEANUP_MAX_IDLE", 3600, 300, 14400),
    "AUTH_STATE_TTL": _env_int("AUTH_STATE_TTL", 600, 60, 1800),
    "CLIENT_TIMEOUT": _env_float("CLIENT_TIMEOUT", 10.0),
    "SESSION_IDLE_TTL": _env_float("SESSION_IDLE_TTL", 600.0),
    "SESSION_CLEANUP_STARTUP_GRACE": _env_float("SESSION_CLEANUP_STARTUP_GRACE", 180.0),
    "SESSION_CLEANUP_MIN_HOLD": _env_float("SESSION_CLEANUP_MIN_HOLD", 90.0),
    "SESSION_CLEANUP_INTERVAL": _env_float("SESSION_CLEANUP_INTERVAL", 45.0),

    # ── Auditor ──
    "AUDITOR_BATCH_SIZE": _env_int("AUDITOR_BATCH_SIZE", 10, 1, 100),
    "AUDITOR_BATCH_STAGGER": _env_int("AUDITOR_BATCH_STAGGER", 60, 35, 220),
    # Pass gap between auditor sweeps (per-account recheck cadence is
    # AUDITOR_RECHECK_MINUTES below). The 3-5 min proxy rest window lives in
    # resource_manager and paces individual checks on top of this.
    "AUDITOR_COOLDOWN_MIN": _env_int("AUDITOR_COOLDOWN_MIN", 300, 60, 3600),
    "AUDITOR_COOLDOWN_MAX": _env_int("AUDITOR_COOLDOWN_MAX", 600, 120, 7200),
    "AUDITOR_RECHECK_MINUTES": _env_int("AUDITOR_RECHECK_MINUTES", 720, 30, 2880),
    "AUDITOR_CONCURRENCY": _env_int("AUDITOR_CONCURRENCY", 1, 1, 10),
    "AUDITOR_ENABLED": _env_bool("AUDITOR_ENABLED", False),
    "AUDITOR_JIT_ACCOUNT_DELAY": (20, 55),
    "AUDITOR_JIT_SETTLE": (2, 8),

    # ── Adder ──
    "ADDER_MAX_WORKERS": _env_int("ADDER_MAX_WORKERS", 90, 1, 100),
    "ADDER_MAX_WORKER_SESSIONS": _env_int("ADDER_MAX_WORKER_SESSIONS", 90, 1, 100),
    "ADDER_BATCH_SIZE": _env_int("ADDER_BATCH_SIZE", 10, 1, 50),
    "ADDER_MAX_CONCURRENT_BATCHES": _env_int("ADDER_MAX_CONCURRENT_BATCHES", 2, 1, 20),
    "ADDER_MAX_LIVE_ACCOUNTS": _env_int("ADDER_MAX_LIVE_ACCOUNTS", 12, 1, 20),
    "ADDER_CHAT_BAN_STOP_THRESHOLD": _env_int("ADDER_CHAT_BAN_STOP_THRESHOLD", 3, 1, 50),
    "ADDER_SHORT_FLOOD_WAIT": _env_int("ADDER_SHORT_FLOOD_WAIT", 30, 5, 120),
    "ADDER_ACCOUNT_LAUNCH_DELAY": (8, 15),
    "ADDER_HUMAN_ADD_INTERVAL": (25, 45),
    "ADDER_CONTACT_PHASE_DELAY": (3, 7),
    "ADDER_CONTACT_IMPORT_ATTEMPTS": _env_int("ADDER_CONTACT_IMPORT_ATTEMPTS", 3, 1, 5),
    # DM pacing: fixed interval, not 45/proxy_count (that collapsed to ~0.5s).
    "DM_HUMAN_INTERVAL": (25, 45),
    "DM_MAX_WORKERS": _env_int("DM_MAX_WORKERS", 20, 1, 50),
    "DM_MAX_RETRY_DELAY": _env_int("DM_MAX_RETRY_DELAY", 60, 5, 300),
    "DM_BATCH_SIZE": _env_int("DM_BATCH_SIZE", 10, 1, 50),
    "DM_MAX_CONCURRENT_BATCHES": _env_int("DM_MAX_CONCURRENT_BATCHES", 2, 1, 20),
    "DM_MEMBERS_PER_ACCOUNT": _env_int("DM_MEMBERS_PER_ACCOUNT", 30, 1, 200),
    "DM_SHORT_FLOOD_WAIT": _env_int("DM_SHORT_FLOOD_WAIT", 30, 5, 120),
    "DM_ACCOUNT_LAUNCH_DELAY": (8, 15),
    "ADDER_BURST_ADD_LIMIT": _env_int("ADDER_BURST_ADD_LIMIT", 6, 1, 20),
    "ADDER_BURST_COOLDOWN_TIME": (30, 50),
    "ADDER_PROGRESS_UPDATE_INTERVAL": _env_int("ADDER_PROGRESS_UPDATE_INTERVAL", 8, 2, 30),

    # ── Daily Caps & PeerFlood Ladder ──
    "ADDER_DAILY_CAP": _env_int("ADDER_DAILY_CAP", 50, 0, 500),
    "DM_DAILY_CAP": _env_int("DM_DAILY_CAP", 25, 0, 500),
    "LINK_DM_CAP": _env_int("LINK_DM_CAP", 15, 0, 500),
    "LINK_JOB_TEXT": _env_str("LINK_JOB_TEXT", "Yeh group join karein, useful hai 👇"),
    "MEDIA_CACHE_CHANNEL_ID": _env_int("MEDIA_CACHE_CHANNEL_ID", 0, -10**18, 10**18),

    "DIRECTFALL_MAX_LIVE": _env_int("DIRECTFALL_MAX_LIVE", 100, 1, 200),
    "DIRECTFALL_OFFLINE_WAIT": (10, 30),
    "DIRECTFALL_ACCOUNT_LAUNCH_DELAY": (10, 30),
    "DIRECTFALL_MEMBER_INTERVAL": (60, 120),
    "DIRECTFALL_ERROR_RETRY": (180, 300),
    "DIRECTFALL_JOIN_SETTLE": (0, 0),

    # ── MongoDB ──
    "MONGO_MIN_POOL_SIZE": _env_int("MONGO_MIN_POOL_SIZE", 5, 1, 50),
    "MONGO_MAX_POOL_SIZE": _env_int("MONGO_MAX_POOL_SIZE", 100, 10, 500),
    "MONGO_MAX_IDLE_TIME_MS": _env_int("MONGO_MAX_IDLE_MS", 300000, 60000, 600000),
    "MONGO_WAIT_QUEUE_TIMEOUT_MS": _env_int("MONGO_WAIT_QUEUE_MS", 10000, 1000, 60000),
    "MONGO_CONNECT_TIMEOUT_MS": _env_int("MONGO_CONNECT_TIMEOUT_MS", 10000, 2000, 30000),
    "MONGO_SERVER_SELECTION_TIMEOUT_MS": _env_int("MONGO_SERVER_SEL_TIMEOUT_MS", 10000, 2000, 60000),
    "MONGO_RETRY_WRITES": _env_bool("MONGO_RETRY_WRITES", True),
    "MONGO_RETRY_READS": _env_bool("MONGO_RETRY_READS", True),
    "MONGO_COMPRESSORS": _env_str("MONGO_COMPRESSORS", "zstd,zlib,snappy"),
    "MONGO_ZLIB_COMPRESSION_LEVEL": _env_int("MONGO_ZLIB_LEVEL", 5, 1, 9),

    # ── Feature Flags ──
    "ENABLE_AUTO_RECOVERY": _env_bool("ENABLE_AUTO_RECOVERY", False),

    # ── Auto-Recovery / Health Scan ──
    # Human-paced sweep of failed/muted accounts: initial delay before the first
    # sweep, interval between sweeps, and the 3-6 minute per-account delay
    # (micro-jitter is added in code).
    "RECOVERY_INITIAL_DELAY": _env_int("RECOVERY_INITIAL_DELAY", 600, 60, 3600),
    "RECOVERY_INTERVAL": _env_int("RECOVERY_INTERVAL", 21600, 3600, 86400),
    "RECOVERY_ACCOUNT_DELAY": (
        min(_env_int("RECOVERY_ACCOUNT_DELAY_MIN", 180, 0, 3600),
            _env_int("RECOVERY_ACCOUNT_DELAY_MAX", 360, 0, 3600)),
        max(_env_int("RECOVERY_ACCOUNT_DELAY_MIN", 180, 0, 3600),
            _env_int("RECOVERY_ACCOUNT_DELAY_MAX", 360, 0, 3600)),
    ),
    "HEALTH_SCAN_CONCURRENCY": _env_int("HEALTH_SCAN_CONCURRENCY", 10, 1, 10),
    # TAO check_spam_status: temp "limited until" parks spam_until for this many hours.
    "SPAM_RECHECK_HOURS": max(1.0, min(168.0, _env_float("SPAM_RECHECK_HOURS", 24.0))),
    "ENABLE_CONTACT_SCRAPER": _env_bool("ENABLE_CONTACT_SCRAPER", True),
    "ENABLE_VOICE_CHAT": _env_bool("ENABLE_VOICE_CHAT", True),
    "ENABLE_HEALTH_CHECK": _env_bool("ENABLE_HEALTH_CHECK", True),

    # ── Logging ──
    "LOG_LEVEL": _env_str("LOG_LEVEL", "INFO").upper(),
    "TELETHON_LOG_LEVEL": _env_str("TELETHON_LOG_LEVEL", "WARNING").upper(),
    "SUITE_LOG_FORMAT": _env_str("SUITE_LOG_FORMAT", "%(asctime)s - %(name)s - %(levelname)s - %(message)s"),
}

# ── Runtime validation of critical values ──
if not CONFIG["BOT_TOKEN"]:
    logger.warning("⚠️ CRITICAL: BOT_TOKEN is not set. Bot will not start without a valid token.")
if not CONFIG["ADMIN_ID"]:
    logger.warning("⚠️ CRITICAL: ADMIN_ID is not set. All users will be treated as admin (insecure for production).")


# ────────────────────────────────────────────────────────────────
# 4. TYPED SUBCONFIG INSTANCES (for use in performance-critical paths)
# ────────────────────────────────────────────────────────────────

POOL_CFG = PoolConfig()
AUDITOR_CFG = AuditorConfig()
ADDER_CFG = AdderConfig()
MONGO_CFG = MongoConfig()


# ────────────────────────────────────────────────────────────────
# 5. MONGODB SETTINGS (single-DB ecosystem, 5 collections)
# ────────────────────────────────────────────────────────────────

# Build Mongo URI from env with secure fallback (NO HARDCODED CREDENTIALS)
# Check both standard names and .env-compatible names
_MONGO_USER = os.environ.get("MONGO_USER") or os.environ.get("_MONGO_USER", "")
_MONGO_PASS = os.environ.get("MONGO_PASS") or os.environ.get("_MONGO_PASS", "")
_MONGO_HOST = os.environ.get("MONGO_HOST") or os.environ.get("_MONGO_HOST", "")
_MONGO_OPTIONS = _env_str("MONGO_OPTIONS", "retryWrites=true&w=majority&appName=Cluster0")

_MONGO_URI_BUILT = os.environ.get("MONGO_URI") or os.environ.get("MONGODB_URI", "")

MONGODB_SETTINGS = {
    "MONGO_URI": _MONGO_URI_BUILT,

    # ── 6-Collection Ecosystem (Single-DB) ──
    "SOURCE_DB_NAME": _env_str("MONGO_DB_NAME", "telegram_bot_db"),
    "SOURCE_ACCOUNTS_COLLECTION": "source_accounts",
    "OTP_LOGS_COLLECTION": "otps",
    "SESSION_BACKUP_COLLECTION": "session_backups",
    "SCRAPED_MEMBERS_COLLECTION": "scraped_data",
    "PROCESSED_MEMBERS_COLLECTION": "processed_history",
    "TELEMETRY_LOGS_COLLECTION": "system_telemetry",
    "SUITE_SETTINGS_COLLECTION": "suite_settings",

    # ── SSL/TLS (use certifi system CA bundle) ──
    "MONGO_KWARGS": {
        "tls": _env_bool("MONGO_TLS", True),
        "tlsCAFile": os.environ.get("SSL_CERT_FILE", ""),
        "tlsAllowInvalidCertificates": _env_bool("MONGO_TLS_INSECURE", False),
        "serverSelectionTimeoutMS": MONGO_CFG.server_selection_timeout_ms,
        "connectTimeoutMS": MONGO_CFG.connect_timeout_ms,
        "maxPoolSize": MONGO_CFG.max_pool_size,
        "minPoolSize": MONGO_CFG.min_pool_size,
        "maxIdleTimeMS": MONGO_CFG.max_idle_time_ms,
        "waitQueueTimeoutMS": MONGO_CFG.wait_queue_timeout_ms,
        "retryWrites": MONGO_CFG.retry_writes,
        "retryReads": MONGO_CFG.retry_reads,
        "compressors": MONGO_CFG.compressors,
        "zlibCompressionLevel": MONGO_CFG.zlib_compression_level,
        "appName": "TelegramSuite",
    },
}

# ── If no explicit cert file, fall back to certifi ──
if not MONGODB_SETTINGS["MONGO_KWARGS"]["tlsCAFile"]:
    import certifi
    MONGODB_SETTINGS["MONGO_KWARGS"]["tlsCAFile"] = certifi.where()


# ────────────────────────────────────────────────────────────────
# 6. VALIDATION & STARTUP SANITY CHECK
# ────────────────────────────────────────────────────────────────

def validate_config() -> List[str]:
    """
    Run pre-flight checks on all critical config values.
    Returns a list of warning messages (empty = all good).
    """
    warnings: List[str] = []

    if not CONFIG["BOT_TOKEN"]:
        warnings.append("FATAL: BOT_TOKEN is not set. Set environment variable BOT_TOKEN.")
    if not CONFIG["ADMIN_ID"]:
        warnings.append("FATAL: ADMIN_ID is not set. Set environment variable ADMIN_ID.")

    # MongoDB - FATAL if missing
    mongo_uri = MONGODB_SETTINGS.get("MONGO_URI", "")
    if not mongo_uri:
        # Try building from components
        user = _MONGO_USER
        pwd = _MONGO_PASS
        host = _MONGO_HOST
        if user and pwd and host:
            mongo_uri = f"mongodb+srv://{user}:{pwd}@{host}/?{_MONGO_OPTIONS}"
            MONGODB_SETTINGS["MONGO_URI"] = mongo_uri
        else:
            warnings.append("FATAL: MONGO_URI is not set. Set environment variable MONGO_URI or MONGO_USER/MONGO_PASS/MONGO_HOST.")

    # Pool sizing sanity
    if CONFIG["MAX_POOL_SIZE"] > CONFIG["MAX_POOL_ABSOLUTE"]:
        warnings.append(f"MAX_POOL_SIZE ({CONFIG['MAX_POOL_SIZE']}) > MAX_POOL_ABSOLUTE ({CONFIG['MAX_POOL_ABSOLUTE']}). Clamping will occur.")

    # Batch sequencing
    if CONFIG["BATCH_SEQUENCE_START"] >= CONFIG["BATCH_SEQUENCE_END"]:
        warnings.append(f"BATCH_SEQUENCE_START ({CONFIG['BATCH_SEQUENCE_START']}) >= BATCH_SEQUENCE_END ({CONFIG['BATCH_SEQUENCE_END']}). No accounts will be processed.")

    return warnings


def log_config_summary() -> None:
    """Log a one-line summary of key operational parameters at startup."""
    summary = (
        f"⚙️ Config Summary: "
        f"Worker={CONFIG['WORKER_NODE_ID']}, "
        f"ApiPairs=seed-rotating, "
        f"Batch={CONFIG['BATCH_SEQUENCE_START']}-{CONFIG['BATCH_SEQUENCE_END']}, "
        f"Pool={CONFIG['MAX_POOL_SIZE']}/{CONFIG['MAX_POOL_ABSOLUTE']}, "
        f"Auditor={CONFIG['AUDITOR_BATCH_SIZE']}x{CONFIG['AUDITOR_BATCH_STAGGER']}s, "
        f"MongoPool={MONGO_CFG.max_pool_size}, "
        f"Adder={CONFIG['ADDER_MAX_CONCURRENT_BATCHES']}x{CONFIG['ADDER_BATCH_SIZE']} "
        f"(live<={CONFIG['ADDER_MAX_LIVE_ACCOUNTS']})"
    )
    logger.info(summary)

    # Log warnings if any
    for w in validate_config():
        logger.warning(f"⚠️ {w}")


# ────────────────────────────────────────────────────────────────
# ────────────────────────────────────────────────────────────────
# 7. DETERMINISTIC DEVICE IDENTITY + API PAIR CATALOGS
#    (merged from fingerprint.py and catalogs.py — never randomize at call time)
# ────────────────────────────────────────────────────────────────

import hashlib

FARM_SALT = "farm-a-2026"          # change per farm, keep stable forever
CATALOG_VERSION = 2

LANG_PACK = {"android": "android", "desktop": "tdesktop", "ios": "ios", "macos": "macos"}

TZ = {"91": 19800, "880": 21600, "62": 25200, "92": 18000,
      "1": -18000, "44": 0, "7": 10800, "20": 7200, "234": 3600,
      "84": 25200, "63": 28800, "60": 28800, "66": 25200}

LANG = {"91": ("hi", "en-IN"), "880": ("bn", "bn-BD"), "62": ("id", "id-ID"),
        "92": ("ur", "ur-PK"), "1": ("en", "en-US"), "44": ("en", "en-GB"),
        "7": ("ru", "ru-RU"), "20": ("ar", "ar-EG"), "234": ("en", "en-NG"),
        "84": ("vi", "vi-VN"), "63": ("fil", "fil-PH"), "60": ("ms", "ms-MY"),
        "66": ("th", "th-TH")}

COUNTRY_PROFILE = {
    "91":  {"platform": {"android": 92, "desktop": 8},   "tier": {"low": 55, "mid": 35, "high": 10}},
    "880": {"platform": {"android": 94, "desktop": 6},   "tier": {"low": 60, "mid": 32, "high": 8}},
    "92":  {"platform": {"android": 90, "desktop": 10},  "tier": {"low": 58, "mid": 32, "high": 10}},
    "62":  {"platform": {"android": 88, "desktop": 12},  "tier": {"low": 50, "mid": 38, "high": 12}},
    "1":   {"platform": {"android": 52, "desktop": 30, "ios": 15, "macos": 3},
            "tier": {"low": 15, "mid": 45, "high": 40}},
    "44":  {"platform": {"android": 45, "desktop": 25, "ios": 25, "macos": 5},
            "tier": {"low": 18, "mid": 44, "high": 38}},
    "_":   {"platform": {"android": 70, "desktop": 22, "ios": 6, "macos": 2},
            "tier": {"low": 35, "mid": 45, "high": 20}},
}


def _n(seed: str, slot: str) -> int:
    return int(hashlib.sha1(f"{seed}|{slot}|{CATALOG_VERSION}".encode()).hexdigest(), 16) % 10**12


def country_key(phone: str) -> str:
    """Return the 1-3 digit calling-code prefix, longest match against TZ/LANG keys, '_' on miss."""
    if not phone:
        return "_"
    digits = "".join(ch for ch in str(phone).lstrip("+") if ch.isdigit())
    for length in (3, 2, 1):
        if len(digits) >= length:
            key = digits[:length]
            if key in TZ:
                return key
    return "_"


def _pick(catalog: List, n: int):
    total = sum(w for w, _, _ in catalog)
    acc = 0
    for w, model, sysver in catalog:
        acc += w * (10**12 // total)
        if n < acc:
            return model, sysver
    return catalog[-1][1], catalog[-1][2]


def _draw(weighted: dict, n: int, span: int):
    total = sum(weighted.values())
    acc = 0
    for key, w in weighted.items():
        acc += w * (span // total)
        if n < acc:
            return key
    return next(iter(weighted))


APP_VER = {
    "android": {"low": "11.2.4 (5400)", "mid": "13.0.3 (7183)", "high": "13.1.1 (7302)"},
    "desktop": {"low": "7.3.1 x64",     "mid": "7.3.1 x64",       "high": "7.3.1 x64"},
    "ios":     {"low": "11.9",          "mid": "13.0",            "high": "13.0"},
    "macos":   {"low": "7.3.1 arm64",   "mid": "7.3.1 arm64",     "high": "7.3.1 arm64"},
}

CATALOGS = {
"android": {
 "low": [
  (22,"Infinix X6525","SDK 34"),(20,"Tecno KJ5","SDK 34"),(19,"Redmi A3","SDK 34"),
  (18,"Redmi 13C","SDK 34"),(17,"Realme C53","SDK 33"),(16,"Samsung SM-A055F","SDK 34"),
  (15,"vivo V2234","SDK 33"),(14,"OPPO CPH2599","SDK 34"),(13,"Lava Z33","SDK 33"),
  (12,"Nokia C32","SDK 33"),(11,"Micromax E7544","SDK 31"),(11,"Moto g24","SDK 34"),
  (10,"Infinix X6837","SDK 33"),(10,"Tecno LH7n","SDK 34"),(9,"Redmi 12C","SDK 32"),
  (9,"Realme C55","SDK 33"),(8,"Samsung SM-A155F","SDK 34"),(8,"vivo Y17s","SDK 33"),
  (7,"OPPO A18","SDK 33"),(7,"Honor X5 Plus","SDK 33"),(6,"Nokia G22","SDK 33"),
  (6,"Moto e14","SDK 34"),(5,"Infinix Hot 40i","SDK 34"),(5,"Tecno Spark 20C","SDK 33"),
  (5,"Redmi 9A","SDK 29"),(4,"Samsung SM-A047F","SDK 31"),(4,"vivo Y02","SDK 32"),
  (4,"OPPO A17","SDK 31"),(3,"Micromax In 2c","SDK 30"),(3,"Lava Blaze 2","SDK 33"),
  (3,"Nokia C12","SDK 31"),(2,"Infinix Smart 8","SDK 33"),(2,"Tecno Pop 8","SDK 33"),
  (2,"Redmi A2+","SDK 31"),
 ],
 "mid": [
  (20,"Redmi Note 13 Pro","SDK 34"),(18,"Poco X6 5G","SDK 34"),(17,"Realme 12 Pro+ 5G","SDK 34"),
  (16,"Samsung SM-A556E","SDK 34"),(15,"vivo V2311","SDK 34"),(14,"Moto g84 5G","SDK 33"),
  (13,"Honor X9b","SDK 33"),(13,"OPPO CPH2525","SDK 34"),(12,"iQOO Z9s","SDK 34"),
  (12,"Redmi Note 12 5G","SDK 33"),(11,"Poco M6 Pro","SDK 33"),(11,"Samsung SM-A356E","SDK 34"),
  (10,"Realme 11 5G","SDK 33"),(10,"vivo T3 5G","SDK 34"),(9,"Moto G54","SDK 33"),
  (9,"Honor 200 Lite","SDK 34"),(8,"OPPO Reno 11F","SDK 34"),(8,"iQOO Z6 Lite","SDK 32"),
  (7,"Redmi Note 11","SDK 31"),(7,"Poco X5","SDK 33"),(7,"Samsung SM-M346B","SDK 34"),
  (6,"Realme Narzo 70 Pro","SDK 34"),(6,"vivo Y200 Pro","SDK 34"),(6,"Moto Edge 40 Neo","SDK 34"),
  (5,"Honor X7b","SDK 34"),(5,"OPPO F25 Pro","SDK 34"),(5,"iQOO Z7","SDK 33"),
  (4,"Redmi Note 10 Pro","SDK 30"),(4,"Poco F5","SDK 33"),(4,"Samsung SM-A346E","SDK 34"),
  (4,"Realme 10","SDK 33"),(3,"vivo V2225","SDK 33"),(3,"Moto G73","SDK 33"),
  (3,"Honor 90 Lite","SDK 33"),(3,"OPPO A98","SDK 33"),(2,"iQOO Neo 7","SDK 33"),
  (2,"Redmi Note 9","SDK 29"),(2,"Poco M5","SDK 32"),(2,"Samsung SM-A336E","SDK 33"),
 ],
 "high": [
  (20,"Samsung SM-S928B","SDK 34"),(16,"Samsung SM-S921B","SDK 34"),
  (14,"Pixel 8 Pro","SDK 34"),(13,"OnePlus CPH2581","SDK 34"),
  (12,"Xiaomi 23127PN0CG","SDK 34"),(11,"vivo V2324","SDK 34"),
  (10,"OPPO CPH2609","SDK 34"),(9,"iQOO I2220","SDK 34"),
  (9,"Honor BVL-N49","SDK 34"),(8,"Samsung SM-S918B","SDK 33"),
  (7,"Pixel 7a","SDK 34"),(7,"OnePlus CPH2449","SDK 33"),
  (6,"Xiaomi 2210132G","SDK 33"),(6,"vivo V2250","SDK 33"),
  (5,"OPPO PGZ110","SDK 34"),(5,"iQOO PD2309","SDK 34"),
  (4,"Honor PGT-N19","SDK 34"),(4,"Samsung SM-F946B","SDK 34"),
  (4,"Pixel 9","SDK 35"),(3,"OnePlus CPH2583","SDK 34"),
  (3,"Xiaomi 2405CPX3DG","SDK 34"),(3,"vivo V2339","SDK 34"),
  (2,"OPPO CPH2551","SDK 34"),(2,"Sony XQ-DQ72","SDK 34"),
  (2,"Asus ASUS_AI2205","SDK 34"),(1,"Nothing A065","SDK 34"),
 ],
},
"desktop": {
 "low": [
  (30,"Vostro 3520","Windows 10 x64"),(26,"Aspire 5 A515","Windows 10 x64"),
  (22,"IdeaPad Slim 3","Windows 10 x64"),(20,"ProBook 450 G9","Windows 10 x64"),
  (18,"Vivobook 15 X1504","Windows 11 x64"),(16,"Inspiron 15 3520","Windows 11 x64"),
  (14,"ThinkPad E14 Gen 5","Windows 11 x64"),(12,"Latitude 5540","Windows 11 x64"),
  (10,"OptiPlex 7010","Windows 11 x64"),(9,"ProDesk 400 G9","Windows 11 x64"),
  (8,"B450M DS3H","Windows 11 x64"),(7,"ThinkCentre M70q","Windows 11 x64"),
  (6,"Ubuntu 24.04 x64","Ubuntu 24.04 x64"),(5,"Ubuntu 22.04 x64","Ubuntu 22.04 x64"),
  (4,"Linux Mint 22 x64","Linux Mint 22 x64"),(3,"Fedora 41 x64","Fedora 41 x64"),
  (3,"Debian 12 x64","Debian 12 x64"),(2,"Arch Linux x64","Arch Linux x64"),
  (2,"Pop!_OS 24.04 x64","Pop!_OS 24.04 x64"),(2,"openSUSE Tumbleweed x64","openSUSE Tumbleweed x64"),
 ],
 "mid": [
  (26,"EliteBook 840 G10","Windows 11 x64"),(22,"ThinkPad T14 Gen 4","Windows 11 x64"),
  (20,"Zenbook 14","Windows 11 x64"),(18,"Prestige 15","Windows 11 x64"),
  (16,"Surface Laptop 5","Windows 11 x64"),(14,"Surface Pro 9","Windows 11 x64"),
  (12,"Nitro V15","Windows 11 x64"),(10,"IdeaPad Pro 5","Windows 11 x64"),
  (9,"Vivobook Pro 15","Windows 11 x64"),(8,"Latitude 7440","Windows 11 x64"),
  (7,"ProBook 440 G10","Windows 11 x64"),(6,"B650M Aorus","Windows 11 x64"),
  (5,"XPS 13 9315","Windows 11 x64"),(4,"Ubuntu 24.04 x64","Ubuntu 24.04 x64"),
  (3,"Fedora 41 x64","Fedora 41 x64"),(3,"Arch Linux x64","Arch Linux x64"),
  (2,"Debian 12 x64","Debian 12 x64"),(2,"Ubuntu 22.04 x64","Ubuntu 22.04 x64"),
 ],
 "high": [
  (24,"XPS 15 9530","Windows 11 x64"),(20,"ThinkPad X1 Carbon Gen 12","Windows 11 x64"),
  (16,"MacBook Pro 14","macOS 26.7.1"),(14,"MacBook Air M3","macOS 26.7.1"),
  (12,"Mac mini M2","macOS 15.6"),(10,"iMac 24","macOS 15.6"),
  (9,"Zephyrus G14","Windows 11 x64"),(8,"Blade 15","Windows 11 x64"),
  (7,"Mac Studio","macOS 15.6"),(6,"MacBook Pro 16","macOS 14.7.1"),
  (5,"Precision 5680","Windows 11 x64"),(4,"ZBook Fury G10","Windows 11 x64"),
  (3,"Ubuntu 24.04 x64","Ubuntu 24.04 x64"),(2,"Arch Linux x64","Arch Linux x64"),
 ],
},
"ios": {
 "low": [
  (24,"iPhone 11","17.5.1"),(20,"iPhone XR","17.5.1"),(16,"iPhone SE (3rd gen)","17.5.1"),
  (14,"iPhone 12 mini","17.5.1"),(12,"iPhone 11 Pro","16.7.8"),(10,"iPhone SE (2nd gen)","16.7.8"),
  (8,"iPhone X","16.7.8"),(6,"iPad 9th gen","17.5.1"),
 ],
 "mid": [
  (22,"iPhone 13","17.5.1"),(20,"iPhone 14","17.5.1"),(16,"iPhone 13 mini","17.5.1"),
  (14,"iPhone 12","17.5.1"),(12,"iPhone 15","17.5.1"),(10,"iPad Air 5","17.5.1"),
  (6,"iPhone 13 Pro","16.7.8"),
 ],
 "high": [
  (24,"iPhone 15 Pro Max","17.5.1"),(20,"iPhone 16 Pro Max","18.0"),
  (16,"iPhone 16 Pro","18.0"),(14,"iPhone 15 Pro","17.5.1"),
  (12,"iPhone 16","18.0"),(8,"iPad Pro 11 M4","17.6"),(6,"iPhone 14 Pro Max","17.4"),
 ],
},
"macos": {
 "low":  [(30,"MacBook Air","14.6"),(20,"MacBook Pro","14.6"),(14,"iMac","14.6"),
          (10,"Mac mini","13.6"),(6,"MacBook Air","13.6")],
 "mid":  [(30,"MacBook Air","15.6"),(24,"MacBook Pro","15.6"),(14,"iMac","15.6"),
          (12,"Mac mini","15.6"),(8,"Mac Studio","14.7.1")],
 "high": [(34,"MacBook Pro","26.7.1"),(26,"MacBook Air","26.7.1"),(16,"Mac Studio","15.6"),
          (12,"Mac mini","15.6"),(8,"iMac","15.6")],
},
}


_ANDROID_RELEASES = {"29": "Android 10", "30": "Android 11", "31": "Android 12",
                     "32": "Android 12L", "33": "Android 13", "34": "Android 14",
                     "35": "Android 15"}


def profile_for(account: dict, pair: dict) -> dict:
    """Build a deterministic, immutable device profile from an account seed + API pair.

    The platform is ALWAYS taken from the API pair (pair["platform"]).
    No fallback to COUNTRY_PROFILE - the pair determines the platform.
    """
    seed = account["fp_seed"]
    cc = country_key(account["phone"])

    platform = pair["platform"]
    tier = _draw(COUNTRY_PROFILE.get(cc, COUNTRY_PROFILE["_"])["tier"], _n(seed, "tier"), 10**12)
    model, sysver = _pick(CATALOGS[platform][tier], _n(seed, "dev"))
    # Real clients send human OS releases ("Android 14", "iOS 17.5.1",
    # "macOS 15.6"), not bare SDK numbers / bare versions.
    if platform == "android" and str(sysver).startswith("SDK "):
        sysver = _ANDROID_RELEASES.get(str(sysver)[4:], f"Android {sysver[4:]}")
    elif platform == "ios" and not str(sysver).startswith("iOS "):
        sysver = f"iOS {sysver}"
    elif platform == "macos" and not str(sysver).startswith("macOS "):
        sysver = f"macOS {sysver}"
    lang_code, system_lang_code = LANG.get(cc, ("en", "en-US"))

    return {
        "api_id": pair["api_id"],
        "api_hash": pair["api_hash"],
        "platform": platform,
        "lang_pack": LANG_PACK[platform],
        "device_model": model,
        "system_version": sysver,
        "app_version": APP_VER[platform][tier],
        "lang_code": lang_code,
        "system_lang_code": system_lang_code,
        "tz_offset": TZ.get(cc, 0),
        "fp_version": CATALOG_VERSION,
    }


def compute_session_fingerprint(session_str: str, api_id: int) -> str:
    """Compute a deterministic session fingerprint from session string and api_id.

    Returns first 16 chars of SHA256(session_str:api_id).
    """
    import hashlib
    return hashlib.sha256(f"{session_str}:{api_id}".encode()).hexdigest()[:16]


# 8. AUTO-RUN VALIDATION ON IMPORT
# ────────────────────────────────────────────────────────────────

log_config_summary()