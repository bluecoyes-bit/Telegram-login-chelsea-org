#!/usr/bin/env python3
"""
resource_manager.py
Consolidated resource orchestration layer for the Telegram Suite.
Manages proxies, sessions, and account leases with strict async/thread boundaries.

USAGE:
  Replace old imports in your codebase with:
    from resource_manager import ProxyManager, ProxyLeaseManager
    from resource_manager import AccountLeaseManager, AccountState
    from resource_manager import SessionManager, SessionAlreadyOwnedError, SessionLifecycleState
"""
from __future__ import annotations

import asyncio
import enum
import hashlib
import json
import logging
import math
import os
import random
import socket
import struct
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed, TimeoutError as FuturesTimeoutError
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, AsyncIterator, Callable, Dict, List, Optional, Set, Tuple
from urllib.parse import urlparse

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from config import CONFIG, profile_for
from database import SuiteDatabase, is_spam_park_active, is_module_rest_active, seed_pair_for, BAD_SEED_API_IDS
from exception_classifier import ErrorCategory, classify_exception

logger = logging.getLogger("ResourceManager")

# ────────────────────────────────────────────────────────────────
# OPERATION → AUDITOR LIFECYCLE HOOKS
# main_bot registers stop/start hooks at startup; engines call the notify
# helpers when an operation begins/ends so the auditor is FULLY stopped
# (task cancelled, zero proxy churn) while campaigns run.
# ────────────────────────────────────────────────────────────────
_operation_hooks: Dict[str, Callable[[], Any]] = {}


def register_auditor_hooks(stop_hook: Callable[[], Any], start_hook: Callable[[], Any]) -> None:
    _operation_hooks["stop"] = stop_hook
    _operation_hooks["start"] = start_hook


def notify_auditor_stop() -> None:
    hook = _operation_hooks.get("stop")
    if hook is not None:
        try:
            hook()
        except Exception as exc:
            logger.warning(f"Auditor stop hook failed: {exc}")


def notify_auditor_resume() -> None:
    hook = _operation_hooks.get("start")
    if hook is not None:
        try:
            hook()
        except Exception as exc:
            logger.warning(f"Auditor resume hook failed: {exc}")

# ────────────────────────────────────────────────────────────────
# 0. SHARED UTILITIES & UNIFIED CONSTANTS
# ────────────────────────────────────────────────────────────────
def compute_session_fingerprint(session_str: str, api_id: int) -> str:
    """Deterministic fingerprint from session string + api_id."""
    raw = f"{session_str}:{api_id}"
    return hashlib.sha256(raw.encode()).hexdigest()[:16]

# Unified terminal/eligible sets to prevent state drift across modules
TERMINAL_DB_STATUSES = frozenset({
    "revoked", "banned", "deactivated", "invalid",
    "auth_key_duplicated", "permanently_failed", "quarantined",
})
ELIGIBLE_DB_STATUSES = frozenset({
    "active", "pending", "2fa_required", "restricted",
})
TERMINAL_STATUSES = TERMINAL_DB_STATUSES  # Backward compatibility alias

# ────────────────────────────────────────────────────────────────
# 1. PROXY LAYER (Sync Testing + Async Lease Management)
# ────────────────────────────────────────────────────────────────
PROXY_TEST_URL: str = "https://httpbin.org/ip"
PROXY_TEST_TIMEOUT: float = 5.0
PROXY_TEST_TIMEOUT_SLOW: float = 15.0
# TAO proxycheck: probe Telegram DC2 through the proxy, not an HTTP website.
TELEGRAM_DC_PROBE: Tuple[str, int] = ("149.154.167.51", 443)
TELEGRAM_DC_PROBE_TIMEOUT: float = 10.0
# Free proxies must reach the DC the accounts actually connect to. Every active
# session lives on DC5 (91.108.56.x); passing a DC2 probe says nothing about it
# (30% of DC2-passing public proxies are blocked from DC5). A proxy is also only
# admitted after extra handshakes on fresh sockets: public proxies are
# intermittent and a single pass is mostly luck.
FREE_PROXY_PROBE_DC: Tuple[str, int] = ("91.108.56.199", 443)
# Configuration can reduce the default to zero confirmation rounds. The
# former default forced three full MTProto handshakes for every candidate.
FREE_PROXY_CONFIRM_ROUNDS: int = max(
    0,
    min(2, int(CONFIG.get("FREE_PROXY_CONFIRM_ROUNDS", 0) or 0)),
)
FREE_PROXY_CONFIRM_GAP: float = 3.0
MAX_PROXY_FAILURES: int = 3
PROXY_ROTATION_WINDOW: float = 5 * 60
MIN_WORKING_PROXIES_TO_START: int = 1
TEST_BATCH_SIZE: int = 50
MAX_WORKERS_DEFAULT: int = 30
CONNECTION_POOL_SIZE: int = 20
PROXY_COOLDOWN_SECONDS: int = 600  # legacy default, superseded by the humanized window below
PROXY_COOLDOWN_MIN_SECONDS: float = 180.0   # human rest window after every disconnect: 3-5 min
PROXY_COOLDOWN_MAX_SECONDS: float = 300.0
PROXY_MICRO_JITTER_SECONDS: Tuple[float, float] = (2.0, 8.0)  # micro delay on top of the rest window
ACCOUNT_COOLDOWN_SECONDS: int = 900
COOLDOWN_CHECK_INTERVAL: float = 5.0
PROXY_LEASE_STALE_TTL: float = 900.0  # orphaned leases (no live session) reaped after this
PROXY_PROVIDER: str = os.environ.get("PROXY_PROVIDER", "free").lower()
PROXY_ACQUIRE_TIMEOUT: float = 330.0  # wait up to one full cooldown window for a free proxy
# Keep N proxies free for NEW LOGINS: normal operations (campaigns, auditor)
# may never lease into this reserve, so a login is always possible.
LOGIN_RESERVED_PROXIES: int = int(CONFIG.get("LOGIN_RESERVED_PROXIES", 5))
LOGIN_PROVIDER_FALLBACK_SECONDS: float = float(CONFIG.get("LOGIN_PROVIDER_FALLBACK_SECONDS", 25.0))


def humanized_proxy_cooldown() -> float:
    """3-5 minute proxy rest window plus a few seconds of micro-jitter."""
    return random.uniform(PROXY_COOLDOWN_MIN_SECONDS, PROXY_COOLDOWN_MAX_SECONDS) + random.uniform(*PROXY_MICRO_JITTER_SECONDS)


class Governor:
    """Per-account rate limiter with hourly cap and jitter."""

    def __init__(self, per_hour: int = 40):
        self.per_hour = per_hour
        self.used: List[float] = []

    async def gate(self) -> None:
        now = time.time()
        self.used = [t for t in self.used if now - t < 3600]
        if len(self.used) >= self.per_hour:
            wait = 3600 - (now - self.used[0]) + random.uniform(5, 90)
            if wait > 0:
                await asyncio.sleep(wait)
        await asyncio.sleep(random.uniform(18, 74))
        self.used.append(time.time())


def resolve_account_device(record: Optional[dict]) -> dict:
    """Full sticky per-account Telethon fingerprint — stored profile verbatim.

    Returns every fingerprint field present (device_metadata wins, then
    top-level columns) so what was pinned at login is exactly what every
    later session sends. NEVER random: a legacy record with no stored model
    gets the deterministic generic desktop profile (next login pins it
    properly via pin_account_profile). Empty {} metadata is ignored so it
    cannot wipe a stored fingerprint.
    """
    rec = record if isinstance(record, dict) else {}
    meta = rec.get("device_metadata") if isinstance(rec.get("device_metadata"), dict) else {}

    def pick(key, fallback=None):
        v = meta.get(key)
        if v is None or v == "":
            v = rec.get(key)
        return fallback if v is None or v == "" else v

    model = str(pick("device_model", "") or "")
    if model:
        return {
            "device_model": model,
            "system_version": str(pick("system_version", "Windows 11") or "Windows 11"),
            "app_version": str(pick("app_version", "4.8.4") or "4.8.4"),
            "lang_code": str(pick("lang_code", "en") or "en"),
            "system_lang_code": str(pick("system_lang_code", "en-US") or "en-US"),
            "platform": pick("platform"),
            "lang_pack": pick("lang_pack"),
            "tz_offset": pick("tz_offset"),
            "api_id": pick("api_id"),
            "api_hash": pick("api_hash"),
        }
    return {
        "device_model": "PC 64bit",
        "system_version": "Windows 11",
        "app_version": "4.8.4",
        "lang_code": "en",
        "system_lang_code": "en-US",
        "platform": None,
        "lang_pack": None,
        "tz_offset": None,
        "api_id": None,
        "api_hash": None,
    }

try:
    from colorama import Fore, Style
    G, Y, R, RS = Fore.GREEN, Fore.YELLOW, Fore.RED, Style.RESET_ALL
except ImportError:
    G = Y = R = RS = ""

@dataclass
class ProxyNode:
    proxy_id: str
    host: str
    port: int
    protocol: str = "socks5"
    username: Optional[str] = None
    password: Optional[str] = None
    url: str = ""
    latency: float = 5000.0
    health_state: str = "unknown"
    failure_count: int = 0
    is_leased: bool = False
    leased_to: Optional[str] = None
    lease_id: Optional[str] = None
    lease_time: float = 0.0
    cooldown_until: float = 0.0
    last_tested: float = 0.0
    provider: str = "file"
    added_at: float = field(default_factory=time.time)

    def __post_init__(self) -> None:
        if not self.url:
            self.url = self._build_url()

    def _build_url(self) -> str:
        if self.username and self.password:
            return f"{self.protocol}://{self.username}:{self.password}@{self.host}:{self.port}"
        return f"{self.protocol}://{self.host}:{self.port}"

    def to_telethon_proxy(self) -> Optional[Dict[str, Any]]:
        if not self.host or not self.port:
            return None
        return {"proxy_type": self.protocol, "addr": self.host, "port": self.port,
                "rdns": True, "username": self.username, "password": self.password}

    def to_telethon_tuple(self) -> Optional[Tuple[str, str, int, bool, Optional[str], Optional[str]]]:
        if not self.host or not self.port:
            return None
        return (self.protocol, self.host, self.port, True, self.username, self.password)

    def is_in_cooldown(self) -> bool:
        return time.time() < self.cooldown_until

    def acquire(self, phone: str, lease_id: str) -> bool:
        if self.is_leased or self.is_in_cooldown():
            return False
        self.is_leased = True
        self.leased_to = phone
        self.lease_id = lease_id
        self.lease_time = time.time()
        return True

    def release(self) -> None:
        self.is_leased = False
        self.leased_to = None
        self.lease_id = None
        self.lease_time = 0.0

    def put_in_cooldown(self, duration_seconds: Optional[float] = None) -> None:
        self.release()
        self.cooldown_until = time.time() + (duration_seconds if duration_seconds is not None else humanized_proxy_cooldown())
        self.failure_count += 1

    def start_cooldown(self, duration_seconds: Optional[float] = None) -> None:
        """Rest the proxy without counting it as a failure (normal human pacing)."""
        self.cooldown_until = time.time() + (duration_seconds if duration_seconds is not None else humanized_proxy_cooldown())

    def safe_label(self) -> str:
        return f"{self.host}:{self.port}"

class ProxyProvider:
    name: str = "base"
    def load(self) -> List[ProxyNode]:
        raise NotImplementedError

class DashboardProxyProvider(ProxyProvider):
    """Dashboard-managed custom proxies — DB-backed, replaces proxies.txt.

    Lines live in suite_settings["custom_proxy_lines"] and are written only
    through the Monitoring UI endpoints. reload_from_db() re-reads and
    replaces the in-place working list so ProxyLeaseManager._sync_proxies
    picks changes up on the next acquire. Clear (UI) empties the DB setting
    and this pool; the scraped free pool is a separate provider, untouched.
    """
    name = "custom"
    SETTING_KEY = "custom_proxy_lines"

    def __init__(self, db=None):
        self._db = db
        self.working_proxies: List[ProxyNode] = []
        self._probe_key: Optional[str] = None
        self._probe_at: float = 0.0
        self.reload_from_db()

    @staticmethod
    def parse_line(line: str, idx: int = 0) -> Optional[ProxyNode]:
        protocol = "socks5"
        username: Optional[str] = None
        password: Optional[str] = None
        if "://" in line:
            proto_part, rest = line.split("://", 1)
            if proto_part.lower() in ("http", "https", "socks4", "socks5"):
                protocol = proto_part.lower()
                if protocol == "https":
                    protocol = "http"
                line = rest
        if "@" in line:
            auth, line = line.rsplit("@", 1)
            if ":" in auth:
                username, password = auth.split(":", 1)
                username = username or None
                password = password or None
        parts = line.split(":")
        if len(parts) < 2:
            return None
        try:
            host = parts[0]
            port = int(parts[1])
            if len(parts) >= 4:
                username = username or (parts[2] or None)
                password = password or (parts[3] or None)
        except (ValueError, IndexError):
            return None
        if not host or not (0 < port < 65536):
            return None
        return ProxyNode(proxy_id=f"custom_{host}_{port}", host=host, port=port,
                         protocol=protocol, username=username, password=password,
                         provider="custom")

    def _setting_lines(self) -> List[str]:
        if self._db is None:
            return []
        try:
            raw = self._db.get_setting(self.SETTING_KEY, [])
        except Exception as exc:
            logger.warning(f"DashboardProxyProvider settings read failed: {exc}")
            return []
        if isinstance(raw, list):
            return [str(x).strip() for x in raw if str(x).strip()]
        if isinstance(raw, str):
            return [ln.strip() for ln in raw.splitlines() if ln.strip()]
        return []

    @staticmethod
    def _probe_node_dc5(node: ProxyNode, timeout: float = 8.0) -> Optional[float]:
        """TCP CONNECT through the proxy to Telegram DC5. None = dead/bad-auth."""
        try:
            from urllib.parse import quote

            from python_socks.sync import Proxy

            if node.username and node.password:
                url = (f"{node.protocol}://{quote(str(node.username), safe='')}:"
                       f"{quote(str(node.password), safe='')}@{node.host}:{node.port}")
            else:
                url = f"{node.protocol}://{node.host}:{node.port}"
            started = time.monotonic()
            sock = Proxy.from_url(url).connect(
                dest_host=FREE_PROXY_PROBE_DC[0], dest_port=FREE_PROXY_PROBE_DC[1], timeout=timeout)
            try:
                sock.close()
            except Exception:
                pass
            return (time.monotonic() - started) * 1000.0
        except Exception:
            return None

    def reload_from_db(self) -> int:
        lines = self._setting_lines()
        nodes: List[ProxyNode] = []
        seen: Set[str] = set()
        for idx, line in enumerate(lines):
            node = self.parse_line(line, idx)
            if node and node.proxy_id not in seen:
                seen.add(node.proxy_id)
                nodes.append(node)
        if not nodes:
            self.working_proxies[:] = []
            return 0
        # Health-probe (parallel) so leases never land on dead/bad-auth
        # endpoints until a login burns 20s timeouts discovering them.
        # Cached for 60s per unchanged line set (ensure_min_working calls
        # reload on every login reserve check).
        probe_key = "\n".join(lines)
        if probe_key == self._probe_key and (time.time() - self._probe_at) < 60 and self.working_proxies:
            return len(self.working_proxies)
        from concurrent.futures import ThreadPoolExecutor

        with ThreadPoolExecutor(max_workers=min(10, len(nodes))) as ex:
            latencies = list(ex.map(lambda n: self._probe_node_dc5(n), nodes))
        healthy: List[ProxyNode] = []
        for node, latency in zip(nodes, latencies):
            if latency is not None:
                node.latency = float(latency)
                healthy.append(node)
            else:
                logger.warning(
                    "DashboardProxyProvider dropping unreachable custom proxy %s", node.safe_label())
        dropped = len(nodes) - len(healthy)
        if dropped:
            logger.warning(
                "DashboardProxyProvider: %d/%d custom proxies dropped (unreachable/bad-auth)",
                dropped, len(nodes))
        self.working_proxies[:] = healthy
        self._probe_key = probe_key
        self._probe_at = time.time()
        return len(healthy)

    def load(self) -> List[ProxyNode]:
        return list(self.working_proxies)

    def ensure_min_working(self, minimum: int) -> bool:
        return self.reload_from_db() >= max(0, int(minimum))


class FreeProxyProvider(ProxyProvider):
    """Public free proxy scraper + tester.

    Loads a hot cache instantly, then keeps a background daemon thread that
    scrapes public lists and probes Telegram DC5 (the accounts' DC) every FREE_PROXY_REFRESH_HOURS.
    The returned ProxyNode list is kept as a shared, in-place mutated list so
    ProxyManager/ProxyLeaseManager see updates without re-loading.
    """
    name = "free"

    def __init__(self):
        self.sources = self._load_sources()
        self.refresh_interval = max(300, CONFIG.get("FREE_PROXY_REFRESH_HOURS", 12) * 3600)
        self.fetch_timeout = max(1, CONFIG.get("FREE_PROXY_TIMEOUT_SECONDS", 8))
        self.test_timeout = max(1, CONFIG.get("FREE_PROXY_TEST_TIMEOUT_SECONDS", 5))
        self.fetch_workers = max(1, int(CONFIG.get("FREE_PROXY_FETCH_WORKERS", 6) or 6))
        self.test_workers = max(4, min(100, int(CONFIG.get("FREE_PROXY_TEST_WORKERS", 24) or 24)))
        self.max_test_candidates = max(
            50,
            min(5000, int(CONFIG.get("FREE_PROXY_MAX_TEST_CANDIDATES", 600) or 600)),
        )
        self.target_working = max(
            5,
            min(200, int(CONFIG.get("FREE_PROXY_TARGET_WORKING", 40) or 40)),
        )
        self.hot_cache_path = str(CONFIG.get("FREE_PROXY_HOT_CACHE", "hot_proxies.json")).strip()

        self._lock = threading.Lock()
        self.working_proxies: List[ProxyNode] = []
        self.raw_proxies: List[str] = []
        self.failed_proxies: Set[str] = set()
        self.failure_counts: Dict[str, int] = {}
        self._testing_progress: Dict[str, Any] = {
            "tested": 0,
            "total": 0,
            "working": len(self.working_proxies),
            "failed": 0,
            "percent": 0.0,
            "batch": 0,
            "batches": 0,
            "status": "idle",
            "error": None,
        }

        self._stop_event = threading.Event()
        self._background_thread: Optional[threading.Thread] = None
        self._refresh_lock = threading.Lock()
        self._manual_thread: Optional[threading.Thread] = None

        self._load_hot_cache()
        self._start_background()

    @staticmethod
    def _source_protocol(url: str) -> str:
        """Protocol from the list CONTENT, never from the https:// scheme.

        Every source is served over https, so keying off the scheme labelled
        every SOCKS5 list as HTTP and the probe sent CONNECT to a SOCKS server.
        """
        low = url.lower()
        path = low.split("?", 1)[0]
        if "socks5" in low:
            return "socks5"
        if "socks4" in low:
            return "socks4"
        if "protocol=http" in low or "type=http" in low:
            return "http"
        if path.rsplit("/", 1)[-1].startswith("http") or "http.txt" in path:
            return "http"
        return "socks5"

    @staticmethod
    def _expand_country_tokens(line: str) -> List[str]:
        """{cc} -> one URL per TARGET_COUNTRIES entry (config ships {cc} URLs)."""
        if "{cc}" not in line:
            return [line]
        ccs = [c.strip().upper() for c in str(CONFIG.get("TARGET_COUNTRIES", "")).split(",") if c.strip()]
        return [line.replace("{cc}", cc) for cc in ccs] if ccs else [line.replace("{cc}", "")]

    def _load_sources(self) -> List[Dict[str, str]]:
        raw = str(CONFIG.get("FREE_PROXY_SOURCES", "")).strip()
        if not raw:
            return [
                # ── High-volume GitHub lists ──
                {"url": "https://raw.githubusercontent.com/TheSpeedX/PROXY-List/master/http.txt", "protocol": "http"},
                {"url": "https://raw.githubusercontent.com/TheSpeedX/SOCKS-List/master/socks4.txt", "protocol": "socks4"},
                {"url": "https://raw.githubusercontent.com/TheSpeedX/SOCKS-List/master/socks5.txt", "protocol": "socks5"},
                {"url": "https://raw.githubusercontent.com/jetkai/proxy-list/main/online-proxies/txt/proxies-http.txt", "protocol": "http"},
                {"url": "https://raw.githubusercontent.com/jetkai/proxy-list/main/online-proxies/txt/proxies-socks4.txt", "protocol": "socks4"},
                {"url": "https://raw.githubusercontent.com/jetkai/proxy-list/main/online-proxies/txt/proxies-socks5.txt", "protocol": "socks5"},
                {"url": "https://raw.githubusercontent.com/mmpx12/proxy-list/master/http.txt", "protocol": "http"},
                {"url": "https://raw.githubusercontent.com/mmpx12/proxy-list/master/socks4.txt", "protocol": "socks4"},
                {"url": "https://raw.githubusercontent.com/mmpx12/proxy-list/master/socks5.txt", "protocol": "socks5"},
                {"url": "https://raw.githubusercontent.com/roosterkid/openproxylist/main/HTTPS_RAW.txt", "protocol": "http"},
                {"url": "https://raw.githubusercontent.com/roosterkid/openproxylist/main/SOCKS4_RAW.txt", "protocol": "socks4"},
                {"url": "https://raw.githubusercontent.com/roosterkid/openproxylist/main/SOCKS5_RAW.txt", "protocol": "socks5"},
                {"url": "https://raw.githubusercontent.com/hookzof/socks5_list/master/proxy.txt", "protocol": "socks5"},
                # ── API endpoints ──
                {"url": "https://api.proxyscrape.com/v2/?request=getproxies&protocol=http&timeout=10000&country=all", "protocol": "http"},
                {"url": "https://api.proxyscrape.com/v2/?request=getproxies&protocol=socks4&timeout=10000&country=all", "protocol": "socks4"},
                {"url": "https://api.proxyscrape.com/v2/?request=getproxies&protocol=socks5&timeout=10000&country=all", "protocol": "socks5"},
                {"url": "https://api.openproxylist.xyz/http.txt", "protocol": "http"},
                {"url": "https://api.openproxylist.xyz/socks4.txt", "protocol": "socks4"},
                {"url": "https://api.openproxylist.xyz/socks5.txt", "protocol": "socks5"},
                {"url": "https://www.proxy-list.download/api/v1/get?type=http", "protocol": "http"},
                {"url": "https://www.proxy-list.download/api/v1/get?type=socks4", "protocol": "socks4"},
                {"url": "https://www.proxy-list.download/api/v1/get?type=socks5", "protocol": "socks5"},
            ]
        sources: List[Dict[str, str]] = []
        seen: Set[str] = set()
        for line in raw.split(","):
            line = line.strip()
            if not line:
                continue
            for url in self._expand_country_tokens(line):
                if not url or url in seen:
                    continue
                seen.add(url)
                sources.append({"url": url, "protocol": self._source_protocol(url)})
        return sources

    def _load_hot_cache(self) -> None:
        if not self.hot_cache_path or not os.path.exists(self.hot_cache_path):
            return
        try:
            with open(self.hot_cache_path, "r", encoding="utf-8") as f:
                data = json.load(f)
            if not isinstance(data, list):
                return
            nodes = []
            for item in data:
                if not isinstance(item, dict):
                    continue
                host = str(item.get("addr") or item.get("host") or "").strip()
                port = item.get("port")
                if not host or not port:
                    continue
                protocol = str(item.get("proxy_type") or item.get("type") or item.get("protocol", "socks5")).lower()
                nodes.append(ProxyNode(
                    proxy_id=f"free_{host}_{port}",
                    host=host,
                    port=int(port),
                    protocol=protocol,
                    username=item.get("username") or None,
                    password=item.get("password") or None,
                    latency=float(item.get("latency_ms", item.get("latency", 5000.0))),
                    provider=self.name,
                ))
            if nodes:
                nodes.sort(key=lambda n: n.latency)
                with self._lock:
                    self.working_proxies[:] = nodes
                    self._testing_progress.update({
                        "tested": len(nodes),
                        "total": len(nodes),
                        "working": len(nodes),
                        "failed": 0,
                        "percent": 100.0,
                        "batch": 1,
                        "batches": 1,
                        "status": "cached",
                        "error": None,
                    })
                logger.info(f"FreeProxyProvider hot cache loaded: {len(nodes)} proxies")
        except Exception as e:
            logger.warning(f"FreeProxyProvider failed to load hot cache: {e}")

    def _save_hot_cache(self) -> None:
        if not self.hot_cache_path:
            return
        try:
            with self._lock:
                data = [
                    {
                        "proxy_type": p.protocol,
                        "addr": p.host,
                        "host": p.host,
                        "port": p.port,
                        "username": p.username,
                        "password": p.password,
                        "latency_ms": p.latency,
                    }
                    for p in self.working_proxies
                ]
            with open(self.hot_cache_path, "w", encoding="utf-8") as f:
                json.dump(data, f, indent=2)
        except Exception as e:
            logger.warning(f"FreeProxyProvider failed to save hot cache: {e}")

    @staticmethod
    def _detect_proxy_type(port: int) -> str:
        http_ports = {80, 8080, 3128, 8888, 8000, 8118, 3129, 8081, 8181, 9090, 8889, 10000}
        socks_ports = {1080, 1081, 4145, 9050, 9150, 9999, 9002, 7000, 6667, 6697, 9098, 25302}
        if port in http_ports:
            return "http"
        if port in socks_ports:
            return "socks5"
        return "socks5"

    def _parse_proxy_string(self, proxy_str: str) -> Optional[Dict[str, Any]]:
        try:
            clean = proxy_str.strip()
            detected_type: Optional[str] = None
            for prefix in ["socks5://", "socks4://", "http://", "https://"]:
                if clean.lower().startswith(prefix):
                    detected_type = prefix.replace("://", "").replace("https", "http")
                    clean = clean[len(prefix):]
                    break

            if "@" in clean:
                auth, host_part = clean.split("@", 1)
                host, port = host_part.split(":", 1)
                username, password = auth.split(":", 1)
                port_num = int(port.strip())
                if detected_type is None:
                    detected_type = self._detect_proxy_type(port_num)
                return {
                    "protocol": detected_type,
                    "host": host.strip(),
                    "port": port_num,
                    "username": username.strip() or None,
                    "password": password.strip() or None,
                }

            parts = clean.split(":")
            if len(parts) == 4:
                port_num = int(parts[1].strip())
                if detected_type is None:
                    detected_type = self._detect_proxy_type(port_num)
                return {
                    "protocol": detected_type,
                    "host": parts[0].strip(),
                    "port": port_num,
                    "username": parts[2].strip() or None,
                    "password": parts[3].strip() or None,
                }

            if len(parts) == 2:
                port_num = int(parts[1].strip())
                if detected_type is None:
                    detected_type = self._detect_proxy_type(port_num)
                return {
                    "protocol": detected_type,
                    "host": parts[0].strip(),
                    "port": port_num,
                    "username": None,
                    "password": None,
                }
        except Exception:
            pass
        return None

    def _fetch_source(self, src: Dict[str, str]) -> List[str]:
        url = src["url"]
        protocol = src.get("protocol", "socks5")
        try:
            import urllib.request
            import ssl
            ctx = ssl.create_default_context()
            ctx.check_hostname = False
            ctx.verify_mode = ssl.CERT_NONE
            req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"})
            with urllib.request.urlopen(req, timeout=self.fetch_timeout, context=ctx) as resp:
                text = resp.read().decode("utf-8", errors="ignore")
            results = []
            for line in text.splitlines():
                line = line.strip()
                if not line or line.startswith("#"):
                    continue
                if "://" not in line:
                    results.append(f"{protocol}://{line}")
                else:
                    results.append(line)
            return results
        except Exception as e:
            logger.debug(f"FreeProxyProvider fetch failed for {url}: {e}")
            return []

    def _source_label(self, url: str) -> str:
        try:
            from urllib.parse import urlparse
            host = urlparse(url).netloc
            if host:
                return host
        except Exception:
            pass
        return url[:48]

    def _note(self, message: str, *, quiet: bool = False, **fields: Any) -> None:
        if not quiet:
            logger.info(f"FreeProxyProvider {message}")
        with self._lock:
            log = self._testing_progress.setdefault("log", [])
            log.append(message)
            if len(log) > 40:
                del log[:-40]
            if not quiet:
                self._testing_progress["phase"] = message
            if fields:
                self._testing_progress.update(fields)

    def _fetch_fresh_proxies(self) -> List[str]:
        total_sources = len(self.sources)
        self._note(f"Scraping {total_sources} public lists", status="scraping", sources_total=total_sources, sources_done=0, scraped=0)
        all_fetched: List[str] = []
        done = 0
        with ThreadPoolExecutor(max_workers=self.fetch_workers) as executor:
            futures = {executor.submit(self._fetch_source, s): s for s in self.sources}
            for future in as_completed(futures):
                src = futures[future]
                label = self._source_label(src.get("url", ""))
                done += 1
                try:
                    res = future.result(timeout=self.fetch_timeout + 2)
                    if isinstance(res, list):
                        all_fetched.extend(res)
                        self._note(f"List {done}/{total_sources} {label}: {len(res)} proxies", sources_done=done)
                    else:
                        self._note(f"List {done}/{total_sources} {label}: empty", sources_done=done)
                except Exception:
                    self._note(f"List {done}/{total_sources} {label}: failed", sources_done=done)
        seen = set()
        deduped = []
        for p in all_fetched:
            if p not in seen:
                seen.add(p)
                deduped.append(p)
        with self._lock:
            self.raw_proxies[:] = deduped
            self._testing_progress["scraped"] = len(deduped)
        self._note(f"Scraped {len(deduped)} unique proxies", scraped=len(deduped), sources_done=total_sources)
        return deduped

    def _build_proxy_url(self, parsed: Dict[str, Any]) -> str:
        protocol = parsed.get("protocol", "socks5").lower()
        host = parsed["host"]
        port = parsed["port"]
        username = parsed.get("username")
        password = parsed.get("password")
        if username and password:
            return f"{protocol}://{username}:{password}@{host}:{port}"
        return f"{protocol}://{host}:{port}"

    @staticmethod
    def _recv_exact(sock: socket.socket, size: int) -> bytes:
        chunks = bytearray()
        while len(chunks) < size:
            part = sock.recv(size - len(chunks))
            if not part:
                raise ConnectionError("Telegram closed the MTProto probe")
            chunks.extend(part)
        return bytes(chunks)

    def _verify_telegram_mtproto(self, sock: socket.socket) -> bool:
        """Require a valid Telegram resPQ reply, not just an open TCP tunnel."""
        nonce = os.urandom(16)
        body = struct.pack("<I", 0xBE7E8EF1) + nonce  # req_pq_multi
        message_id = int(time.time() * (1 << 32)) & ~3
        envelope = (
            b"\x00" * 8
            + struct.pack("<Q", message_id)
            + struct.pack("<I", len(body))
            + body
        )
        # MTProto abridged transport: 0xef marker, then payload length in words.
        words = len(envelope) // 4
        if words >= 0x7F:
            frame = b"\x7f" + words.to_bytes(3, "little") + envelope
        else:
            frame = bytes([words]) + envelope
        sock.sendall(b"\xef" + frame)

        first = self._recv_exact(sock, 1)[0]
        if first == 0x7F:
            response_words = int.from_bytes(self._recv_exact(sock, 3), "little")
        else:
            response_words = first
        if response_words <= 0 or response_words > 1024:
            return False
        response = self._recv_exact(sock, response_words * 4)
        if len(response) < 24 or response[:8] != b"\x00" * 8:
            return False
        body_size = struct.unpack("<I", response[16:20])[0]
        response_body = response[20:20 + body_size]
        return (
            len(response_body) >= 20
            and struct.unpack("<I", response_body[:4])[0] == 0x05162463
            and response_body[4:20] == nonce
        )

    def _test_node_socket_raw(self, parsed: Dict[str, Any], t0: float) -> Optional[ProxyNode]:
        """Fallback raw-socket probe used when python-socks is unavailable."""
        host = parsed["host"]
        port = parsed["port"]
        protocol = parsed.get("protocol", "socks5").lower()
        username = parsed.get("username")
        password = parsed.get("password")
        dc_host, dc_port = FREE_PROXY_PROBE_DC
        dc_ip = socket.inet_aton(dc_host)
        dc_port_b = dc_port.to_bytes(2, "big")

        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.settimeout(self.test_timeout)
        try:
            s.connect((host, port))

            if protocol in ("http", "https"):
                creds = ""
                if username and password:
                    import base64
                    creds = f"Proxy-Authorization: Basic {base64.b64encode(f'{username}:{password}'.encode()).decode()}\r\n"
                connect_req = (
                    f"CONNECT {dc_host}:{dc_port} HTTP/1.1\r\n"
                    f"Host: {dc_host}:{dc_port}\r\n"
                    f"{creds}\r\n"
                ).encode()
                s.sendall(connect_req)
                resp = s.recv(1024)
                # Many proxies return "Connection established" with a capital E.
                resp_lower = resp.lower()
                if b" 200 " not in resp and b"connection established" not in resp_lower:
                    return None

            elif protocol == "socks4":
                s.sendall(b"\x04\x01" + dc_port_b + dc_ip + b"\x00")
                resp = s.recv(8)
                if len(resp) < 2 or resp[1] != 0x5A:
                    return None

            else:  # socks5
                auth_methods = b"\x02\x00" if (username and password) else b"\x01\x00"
                s.sendall(b"\x05" + auth_methods)
                resp = s.recv(2)
                if len(resp) < 2 or resp[0] != 0x05:
                    return None
                if resp[1] == 0x02 and username and password:
                    auth_req = bytes([0x01, len(username)]) + username.encode() + bytes([len(password)]) + password.encode()
                    s.sendall(auth_req)
                    auth_resp = s.recv(2)
                    if len(auth_resp) < 2 or auth_resp[1] != 0x00:
                        return None
                s.sendall(b"\x05\x01\x00\x01" + dc_ip + dc_port_b)
                conn_resp = s.recv(10)
                if len(conn_resp) < 2 or conn_resp[1] != 0x00:
                    return None

            if not self._verify_telegram_mtproto(s):
                return None
            latency = round((time.time() - t0) * 1000, 1)
            return ProxyNode(
                proxy_id=f"free_{host}_{port}",
                host=host,
                port=port,
                protocol=protocol,
                username=username,
                password=password,
                latency=latency,
                provider=self.name,
            )
        except Exception:
            return None
        finally:
            try:
                s.close()
            except Exception:
                pass

    def _test_node_socket(self, proxy_str: str) -> Optional[ProxyNode]:
        parsed = self._parse_proxy_string(proxy_str)
        if not parsed:
            return None
        host = parsed["host"]
        port = parsed["port"]
        protocol = parsed.get("protocol", "socks5").lower()
        username = parsed.get("username")
        password = parsed.get("password")
        url = self._build_proxy_url(parsed)

        t0 = time.time()
        try:
            from python_socks.sync import Proxy
        except ImportError:
            return self._test_node_socket_raw(parsed, t0)

        latency = 0.0
        for round_no in range(1 + FREE_PROXY_CONFIRM_ROUNDS):
            if round_no:
                time.sleep(FREE_PROXY_CONFIRM_GAP)
            sock: Optional[socket.socket] = None
            try:
                sock = Proxy.from_url(url).connect(
                    dest_host=FREE_PROXY_PROBE_DC[0],
                    dest_port=FREE_PROXY_PROBE_DC[1],
                    timeout=self.test_timeout,
                )
                sock.settimeout(self.test_timeout)
                if not self._verify_telegram_mtproto(sock):
                    return None
                if round_no == 0:
                    latency = round((time.time() - t0) * 1000, 1)
            except Exception:
                return None
            finally:
                if sock is not None:
                    try:
                        sock.close()
                    except Exception:
                        pass
        return ProxyNode(
            proxy_id=f"free_{host}_{port}",
            host=host,
            port=port,
            protocol=protocol,
            username=username,
            password=password,
            latency=latency,
            provider=self.name,
        )

    def _test_proxies(
        self,
        candidates: List[str],
        *,
        stop_after: Optional[int] = None,
        preserve_existing: bool = False,
    ) -> List[ProxyNode]:
        """Test a bounded candidate list and stop once enough proxies pass.

        ``candidates`` is deliberately expected to already be bounded by the
        caller. Existing working proxies are retained when ``preserve_existing``
        is set so a failed/short refresh cannot shrink a healthy pool.
        """
        candidates = list(dict.fromkeys(candidates))[: self.max_test_candidates]
        total = len(candidates)
        target_count = max(1, int(stop_after or self.target_working))
        batch_size = max(1, self.test_workers)
        tested = 0
        found: List[ProxyNode] = []
        found_ids: Set[str] = set()
        unsaved = 0
        with self._lock:
            previous = list(self.working_proxies)
            live_ids = {p.proxy_id for p in previous}
            # Keep the current pool usable while new finds are appended as they pass.
            self._testing_progress.update({
                "tested": 0,
                "total": total,
                "working": len(self.working_proxies),
                "pool": len(self.working_proxies),
                "failed": 0,
                "percent": 0.0,
                "batch": 0,
                "batches": (total + batch_size - 1) // batch_size if total else 0,
                "status": "testing",
                "error": None,
                "phase": f"Testing up to {total} proxies against Telegram (target {target_count})",
                "target_working": target_count,
                "max_test_candidates": self.max_test_candidates,
            })
        if not candidates:
            return list(previous) if preserve_existing else []

        def _evaluate(proxy_str: str) -> Optional[ProxyNode]:
            return self._test_node_socket(proxy_str)

        with ThreadPoolExecutor(max_workers=self.test_workers) as executor:
            futures = {}
            next_index = 0

            def _submit_next() -> bool:
                nonlocal next_index
                if next_index >= len(candidates):
                    return False
                future = executor.submit(_evaluate, candidates[next_index])
                futures[future] = candidates[next_index]
                next_index += 1
                return True

            # Keep roughly one worker-window in flight instead of submitting
            # ~19k sockets up front. This bounds threads, file descriptors and
            # simultaneous outbound connection attempts.
            for _ in range(self.test_workers):
                _submit_next()

            while futures:
                # ``as_completed`` over a dynamically replenished set cannot
                # be used directly, so consume the current window and refill.
                window = list(futures)
                for future in as_completed(window):
                    fresh_note = ""
                    try:
                        node = future.result(timeout=self.test_timeout + 5.0)
                        if node and node.proxy_id not in found_ids:
                            found_ids.add(node.proxy_id)
                            found.append(node)
                            if node.proxy_id not in live_ids:
                                live_ids.add(node.proxy_id)
                                with self._lock:
                                    self.working_proxies.append(node)
                                unsaved += 1
                            fresh_note = f"Working {node.protocol}://{node.host}:{node.port} · {node.latency}ms"
                    except Exception:
                        pass
                    futures.pop(future, None)
                    tested += 1
                    with self._lock:
                        pool_now = len(self.working_proxies)
                        self._testing_progress.update({
                            "tested": tested,
                            "working": pool_now,
                            "pool": pool_now,
                            "failed": max(0, tested - len(found)),
                            "percent": (tested / total * 100.0) if total else 100.0,
                            "batch": (tested + batch_size - 1) // batch_size if tested else 0,
                            "phase": f"Testing {tested}/{total} · {pool_now} in pool",
                        })
                    if fresh_note:
                        self._note(fresh_note, quiet=True)
                    elif tested % 500 == 0:
                        self._note(f"Testing {tested}/{total} · {len(self.working_proxies)} in pool")
                    if unsaved >= 25:
                        self._save_hot_cache()
                        unsaved = 0
                    # Keep the in-flight window bounded.
                    _submit_next()
                    if len(found) >= target_count:
                        break
                if len(found) >= target_count:
                    for pending_future in list(futures):
                        pending_future.cancel()
                    break

        found.sort(key=lambda n: n.latency)
        kept = list(found[:target_count]) if target_count else list(found)
        if preserve_existing and previous:
            by_id = {p.proxy_id: p for p in previous}
            present = {p.proxy_id for p in kept}
            extras = [p for p in previous if p.proxy_id not in present]
            # Cached/previously-working nodes remain available if the new
            # bounded sample is short; the final list is latency-sorted.
            kept = sorted(list(kept) + extras, key=lambda n: n.latency)
        with self._lock:
            self.working_proxies[:] = kept
            working_total = len(self.working_proxies)
            self._testing_progress.update({
                "tested": tested,
                "total": total,
                "working": working_total,
                "pool": working_total,
                "failed": max(0, tested - len(found)),
                "percent": (tested / total * 100.0) if total else 100.0,
                "batch": (tested + batch_size - 1) // batch_size if tested else 0,
                "target_working": target_count,
                "stopped_early": len(found) >= target_count,
            })
        self._save_hot_cache()
        return list(kept)

    def get_testing_progress(self) -> Dict[str, Any]:
        with self._lock:
            progress = dict(self._testing_progress)
            progress["log"] = list(self._testing_progress.get("log") or [])
            progress["pool"] = len(self.working_proxies)
            return progress

    def get_stats(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "total": len(self.raw_proxies),
                "working": len(self.working_proxies),
                "failed": len(self.failed_proxies),
                "testing": self._testing_progress.get("status") == "testing",
                "progress": dict(self._testing_progress),
            }

    def _run_refresh(self, force_fetch: bool = False) -> None:
        try:
            if self._stop_event.is_set():
                return
            with self._lock:
                existing = [f"{p.protocol}://{p.host}:{p.port}" for p in self.working_proxies]
                low = len(self.working_proxies)
            if force_fetch:
                fresh = self._fetch_fresh_proxies()
                # Keep the healthy pool live; sample only new candidates.
                fresh_new = [
                    item for item in dict.fromkeys(fresh)
                    if item not in existing
                ]
                candidates = fresh_new
            elif low < 20:
                fresh = self._fetch_fresh_proxies()
                candidates = list(dict.fromkeys(fresh))
            else:
                # Healthy pool: do not retest every known-good proxy on the
                # periodic path. Lease failures still quarantine individual
                # nodes, and ensure_min_working() triggers a fresh sample
                # only when the usable pool becomes scarce.
                self._note(
                    f"Pool healthy ({low} proxies) · skipping redundant full retest",
                    status="complete",
                    pool=low,
                    working=low,
                )
                return
            if not candidates:
                self._note("Scrape returned no proxies", status="error", error="No proxies scraped")
                return
            if self._stop_event.is_set():
                return
            self._note(f"Testing {len(candidates)} proxies against Telegram", status="testing", total=len(candidates))
            with self._lock:
                previous = list(self.working_proxies)
            working = self._test_proxies(
                candidates,
                stop_after=self.target_working,
                preserve_existing=True,
            )
            if not working and previous:
                with self._lock:
                    self.working_proxies[:] = previous
                logger.warning(
                    "FREE_PROXY_REFRESH_EMPTY | keeping %s previous proxies", len(previous)
                )
                self._note(f"Refresh found 0 · keeping {len(previous)} previous", status="complete")
                self._save_hot_cache()
                return
            self._note(f"Saving {len(working)} working proxies", status="saving")
            with self._lock:
                self.failed_proxies.clear()
                self.failure_counts.clear()
            self._save_hot_cache()
            fastest = f" · fastest {working[0].latency}ms" if working else ""
            self._note(f"Pool updated · {len(working)} working{fastest}", status="complete", error=None, pool=len(working), working=len(working))
        except RuntimeError as e:
            if "interpreter shutdown" in str(e) or "cannot schedule new futures" in str(e):
                return
            self._note(f"Refresh failed: {e}", status="error", error=str(e)[:300])
        except Exception as e:
            self._note(f"Refresh failed: {e}", status="error", error=str(e)[:300])

    def _refresh_guarded(self, force_fetch: bool = False) -> None:
        if not self._refresh_lock.acquire(blocking=False):
            logger.info("FreeProxyProvider refresh skipped; one is already running")
            return
        try:
            self._run_refresh(force_fetch=force_fetch)
        finally:
            self._refresh_lock.release()

    def request_refresh(self) -> Dict[str, Any]:
        """Scrape a fresh public list and retest it without blocking the caller."""
        if not self._refresh_lock.acquire(blocking=False):
            progress = self.get_testing_progress()
            progress["already_running"] = True
            return progress
        with self._lock:
            self.failed_proxies.clear()
            self.failure_counts.clear()
            self._testing_progress.update({
                "status": "scraping",
                "phase": "Scraping a new list · current pool stays live",
                "tested": 0,
                "total": 0,
                "failed": 0,
                "percent": 0.0,
                "scraped": 0,
                "sources_done": 0,
                "sources_total": len(self.sources),
                "error": None,
                "log": ["Pool kept live during refresh", "Starting free proxy refresh"],
                "working": len(self.working_proxies),
                "pool": len(self.working_proxies),
            })

        def _job() -> None:
            try:
                self._run_refresh(force_fetch=True)
            finally:
                self._refresh_lock.release()

        self._manual_thread = threading.Thread(target=_job, name="FreeProxyManualRefresh", daemon=True)
        self._manual_thread.start()
        return self.get_testing_progress()

    def ensure_min_working(self, minimum: int) -> bool:
        """Kick a background fetch when the pool is below `minimum`."""
        with self._lock:
            have = len(self.working_proxies)
        if have >= max(0, int(minimum)):
            return False
        if self._refresh_lock.locked():
            return False
        self.request_refresh()
        logger.warning("FREE_PROXY_TOPUP | have=%s need=%s | refresh triggered", have, minimum)
        return True

    def _background_loop(self) -> None:
        # Initial refresh if cache was empty or small.
        if len(self.working_proxies) < 20:
            self._refresh_guarded()
        while not self._stop_event.is_set():
            self._stop_event.wait(self.refresh_interval)
            if self._stop_event.is_set():
                break
            self._refresh_guarded()

    def _start_background(self) -> None:
        if self._background_thread is not None and self._background_thread.is_alive():
            return
        self._stop_event.clear()
        self._background_thread = threading.Thread(target=self._background_loop, name="FreeProxyRefresh", daemon=True)
        self._background_thread.start()
        logger.info("FreeProxyProvider background refresh started")

    def stop_background(self) -> None:
        self._stop_event.set()
        if self._background_thread and self._background_thread.is_alive():
            self._background_thread.join(timeout=2.0)

    def load(self) -> List[ProxyNode]:
        self._start_background()
        with self._lock:
            return list(self.working_proxies)

    def refresh(self) -> List[ProxyNode]:
        with self._refresh_lock:
            self._run_refresh()
        return self.load()


def get_proxy_provider(provider_name: Optional[str] = None, db=None) -> ProxyProvider:
    name = (provider_name or PROXY_PROVIDER).lower()
    if name == "custom":
        return DashboardProxyProvider(db)
    return FreeProxyProvider()

def probe_telegram_dc(url: str, timeout: float = TELEGRAM_DC_PROBE_TIMEOUT) -> Optional[float]:
    """Open a TCP path through the proxy to Telegram DC2.

    Same method as TAO ``tam/proxycheck.py``: CONNECT to 149.154.167.51:443.
    Returns latency_ms on success, None on failure. Does not fetch websites.
    """
    if not url:
        return None
    started = time.monotonic()
    sock = None
    try:
        from python_socks.sync import Proxy
        sock = Proxy.from_url(url).connect(
            dest_host=TELEGRAM_DC_PROBE[0],
            dest_port=TELEGRAM_DC_PROBE[1],
            timeout=timeout,
        )
        return round((time.monotonic() - started) * 1000, 1)
    except Exception:
        return None
    finally:
        if sock is not None:
            try:
                sock.close()
            except Exception:
                pass


class ProxyManager:
    def __init__(self, proxy_file: Optional[str] = None, provider_name: Optional[str] = None, db=None):
        self.proxy_file: str = proxy_file or "proxies.txt"  # legacy arg, unused (dashboard DB replaces the file)
        self.provider: ProxyProvider = get_proxy_provider(provider_name, db=db)
        self.proxies: List[Dict[str, Any]] = []
        self.working_proxies: List[Dict[str, Any]] = []
        self.failed_proxies: Dict[str, int] = {}
        self.last_rotation: Dict[str, float] = {}
        self.count: int = 0
        self.working_count: int = 0
        self._testing_thread: Optional[threading.Thread] = None
        self._stop_testing: bool = False
        self._tested_count: int = 0
        self._working_found: int = 0
        self._testing_active: bool = False
        self._testing_progress: Dict[str, Any] = {"tested": 0, "working": 0, "failed": 0, "percent": 0.0, "status": "idle", "error": None}
        self._lock: threading.Lock = threading.Lock()
        self._session: requests.Session = self._create_session()
        self._load_proxies()

    def _create_session(self) -> requests.Session:
        session = requests.Session()
        retry = Retry(total=1, backoff_factor=0.1, status_forcelist=[429, 500, 502, 503, 504], allowed_methods=["GET"])
        session.mount("http://", HTTPAdapter(max_retries=retry, pool_connections=CONNECTION_POOL_SIZE, pool_maxsize=CONNECTION_POOL_SIZE))
        session.mount("https://", HTTPAdapter(max_retries=retry, pool_connections=CONNECTION_POOL_SIZE, pool_maxsize=CONNECTION_POOL_SIZE))
        return session

    def _load_proxies(self) -> None:
        nodes = self.provider.load()

        # Live-list providers (free scraper, dashboard custom) keep their own
        # in-place mutated working list (background refresh / DB reload).
        # Reference it directly so the lease manager sees updates without
        # reloading. No file merging anymore — dashboard DB is the only
        # custom-proxy source.
        if self.provider.name in ("free", "custom"):
            self.proxies = self.provider.working_proxies
            self.working_proxies = self.provider.working_proxies
            self.count = len(self.working_proxies)
            self.working_count = self.count
            logger.info(
                f"{self.provider.name} provider snapshot: {self.working_count} working proxies"
            )
            return

        self.proxies = [{"addr": n.host, "host": n.host, "port": n.port, "proxy_type": n.protocol,
                         "type": n.protocol, "username": n.username, "password": n.password,
                         "url": n.url, "added_at": n.added_at, "proxy_id": n.proxy_id, "latency": n.latency} for n in nodes]
        self.count = len(self.proxies)
        logger.info(f"Loaded {self.count} proxies from {self.provider.name} provider")
        if self.count == 0:
            logger.warning("No proxies found for provider %s", self.provider.name)

    def _test_proxy_sync(self, proxy: Dict[str, Any], timeout: Optional[float] = None) -> bool:
        latency = probe_telegram_dc(
            str(proxy.get("url") or ""),
            timeout=timeout or TELEGRAM_DC_PROBE_TIMEOUT,
        )
        if latency is None:
            return False
        proxy["latency"] = latency
        return True

    def get_testing_progress(self) -> Dict[str, Any]:
        provider_progress = getattr(self.provider, "get_testing_progress", None)
        if callable(provider_progress):
            progress = provider_progress()
            if getattr(self.provider, "name", "") in ("free", "custom"):
                live = len(self.working_proxies)
                self.working_count = live
                self.count = live
            return progress
        with self._lock: return self._testing_progress.copy()

    def start_background_testing(self, max_workers: Optional[int] = None, progress_callback: Optional[Callable[[Dict[str, Any]], None]] = None, initial_batch: Optional[int] = None) -> None:
        if self.provider.name == "free":
            starter = getattr(self.provider, "_start_background", None)
            if callable(starter):
                starter()
            return
        if self.provider.name == "custom":
            # User-supplied dashboard list: reload from DB, no probing thread.
            reloader = getattr(self.provider, "reload_from_db", None)
            if callable(reloader):
                reloader()
            return
        if self._testing_active: return
        max_workers = max_workers or MAX_WORKERS_DEFAULT
        initial_batch = initial_batch or min(100, len(self.proxies))
        self._stop_testing = False
        self._testing_active = True
        self._tested_count = 0
        self._working_found = 0

        def _update_progress(finished: bool = False) -> None:
            with self._lock:
                total = len(self.proxies)
                tested = self._tested_count
                working = self._working_found
                self._testing_progress.update({"tested": tested, "working": working, "failed": tested - working,
                                               "percent": (tested / total * 100) if total > 0 else 0.0, "status": "complete" if finished else "testing", "error": None})
                if progress_callback:
                    try: progress_callback(self._testing_progress.copy())
                    except Exception as e: logger.error(f"Progress callback error: {e}")

        def _test_batch(proxies_to_test: List[Dict[str, Any]]) -> None:
            with ThreadPoolExecutor(max_workers=max_workers) as executor:
                future_to_proxy = {executor.submit(self._test_proxy_sync, p): p for p in proxies_to_test}
                for future in as_completed(future_to_proxy):
                    if self._stop_testing:
                        for f in future_to_proxy: f.cancel()
                        break
                    proxy = future_to_proxy[future]
                    try:
                        result = future.result(timeout=PROXY_TEST_TIMEOUT_SLOW)
                        with self._lock:
                            self._tested_count += 1
                            if result:
                                if proxy not in self.working_proxies: self.working_proxies.append(proxy)
                                self._working_found += 1
                                self.working_count = len(self.working_proxies)
                            else:
                                self.failed_proxies[proxy["url"]] = self.failed_proxies.get(proxy["url"], 0) + 1
                                if proxy in self.working_proxies:
                                    self.working_proxies.remove(proxy)
                                    self.working_count = len(self.working_proxies)
                    except (FuturesTimeoutError, Exception):
                        with self._lock:
                            self._tested_count += 1
                            self.failed_proxies[proxy["url"]] = self.failed_proxies.get(proxy["url"], 0) + 1
                            if proxy in self.working_proxies:
                                self.working_proxies.remove(proxy)
                                self.working_count = len(self.working_proxies)
                    if self._tested_count % TEST_BATCH_SIZE == 0: _update_progress()
            _update_progress()

        def _run_testing() -> None:
            try:
                if not self.proxies:
                    with self._lock: self._testing_progress.update({"status": "error", "error": "No proxies to test"})
                    _update_progress(finished=True)
                    return
                initial = self.proxies[:initial_batch]
                if initial: _test_batch(initial)
                remaining = self.proxies[initial_batch:]
                if remaining and not self._stop_testing: _test_batch(remaining)
            except Exception as e:
                logger.error(f"Proxy testing error: {e}")
                with self._lock: self._testing_progress.update({"status": "error", "error": str(e)})
            finally:
                self._testing_active = False
                _update_progress(finished=True)
                logger.info(
                    f"Proxy DC probe complete: {self._working_found}/{self._tested_count} "
                    f"reached Telegram DC {TELEGRAM_DC_PROBE[0]}:{TELEGRAM_DC_PROBE[1]}"
                )

        self._testing_thread = threading.Thread(target=_run_testing, name="ProxyTester", daemon=True)
        self._testing_thread.start()

    def stop_background_testing(self) -> None:
        self._stop_testing = True
        if self._testing_thread and self._testing_thread.is_alive(): self._testing_thread.join(timeout=2.0)
        self._testing_active = False

    def test_all(self, max_workers: Optional[int] = None, progress_callback: Optional[Callable[[int, int, int], None]] = None) -> None:
        if not self.proxies: return
        max_workers = max_workers or MAX_WORKERS_DEFAULT
        total = len(self.proxies)
        self.working_proxies.clear()
        self.working_count = 0
        tested = 0
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            future_to_proxy = {executor.submit(self._test_proxy_sync, p): p for p in self.proxies}
            for future in as_completed(future_to_proxy):
                proxy = future_to_proxy[future]
                try:
                    if future.result(timeout=PROXY_TEST_TIMEOUT_SLOW):
                        self.working_proxies.append(proxy)
                except Exception: pass
                tested += 1
                if tested % 10 == 0 and progress_callback: progress_callback(tested, len(self.working_proxies), total)
        self.working_count = len(self.working_proxies)
        if progress_callback: progress_callback(tested, self.working_count, total)
        logger.info(f"Proxy test complete: {self.working_count}/{total} working")

    def get_proxy(self) -> Optional[Dict[str, Any]]:
        with self._lock:
            if not self.working_proxies: return None
            available = [p for p in self.working_proxies if not self.should_rotate(p)]
            if not available:
                for p in self.working_proxies: self.rotate(p)
                available = self.working_proxies
            if not available: return None
            try:
                max_lat = max(p.get("latency", 5000.0) for p in available) or 1.0
                weights = [max(1.0, max_lat - p.get("latency", 5000.0) + 1.0) for p in available]
                return random.choices(available, weights=weights, k=1)[0]
            except Exception:
                return random.choice(available)

    def get_telethon_proxy(self) -> Optional[Tuple[str, str, int, bool, Optional[str], Optional[str]]]:
        p = self.get_proxy()
        if not p: return None
        ptype_map = {"http": "http", "socks4": "socks4", "socks5": "socks5"}
        return (ptype_map.get(p["type"], "socks5"), p["host"], p["port"], True, p.get("username"), p.get("password"))

    def mark_failed(self, proxy: Dict[str, Any]) -> None:
        url = proxy.get("url", f"{proxy['host']}:{proxy['port']}")
        with self._lock:
            self.failed_proxies[url] = self.failed_proxies.get(url, 0) + 1
            if self.failed_proxies[url] >= MAX_PROXY_FAILURES and proxy in self.working_proxies:
                self.working_proxies.remove(proxy)
                self.working_count = len(self.working_proxies)

    def rotate(self, proxy: Dict[str, Any]) -> None:
        url = proxy.get("url", f"{proxy['host']}:{proxy['port']}")
        self.last_rotation[url] = time.time()

    def should_rotate(self, proxy: Dict[str, Any]) -> bool:
        url = proxy.get("url", f"{proxy['host']}:{proxy['port']}")
        last = self.last_rotation.get(url, 0.0)
        return (time.time() - last) > PROXY_ROTATION_WINDOW

    def get_stats(self) -> Dict[str, Any]:
        with self._lock:
            return {"total": self.count, "working": self.working_count, "failed": len(self.failed_proxies),
                    "testing": self._testing_active, "progress": self._testing_progress.copy()}

    def clear_working(self) -> None:
        with self._lock: self.working_proxies.clear(); self.working_count = 0
    def reload(self) -> None: self._load_proxies()
    def wait_for_first_proxy(self, timeout: float = 30.0) -> bool:
        start = time.time()
        while self._testing_active and self.working_count == 0:
            if time.time() - start > timeout: return False
            time.sleep(0.5)
        return self.working_count > 0

    @property
    def raw_proxies(self) -> List[str]: return [p["url"] for p in self.proxies]
    def parse_proxy_string(self, proxy_str: str) -> Optional[Dict[str, Any]]: return self._dict_to_proxy_node(proxy_str)
    @staticmethod
    def _dict_to_proxy_node(line: str) -> Optional[Dict[str, Any]]:
        line = line.strip()
        if not line or line.startswith("#"): return None
        protocol, username, password = "http", None, None
        if "://" in line:
            proto_part, rest = line.split("://", 1)
            if proto_part.lower() in ("http", "https", "socks4", "socks5"): protocol, line = proto_part.lower(), rest
        parts = line.split(":")
        if len(parts) < 2: return None
        try:
            host, port = parts[0], int(parts[1])
            if len(parts) >= 4: username, password = parts[2], parts[3]
        except (ValueError, IndexError): return None
        from urllib.parse import quote
        enc_user, enc_pass = ((quote(u, safe="") if u else None) for u in (username, password))
        return {"addr": host, "host": host, "port": port, "proxy_type": protocol, "type": protocol,
                "username": username, "password": password,
                "url": f"{protocol}://{enc_user}:{enc_pass}@{host}:{port}" if enc_user and enc_pass else f"{protocol}://{host}:{port}"}
    def get_secured_proxy(self) -> Optional[Dict[str, Any]]: return self.get_proxy()
    def flag_proxy_failure(self, proxy: Dict[str, Any]) -> None: self.mark_failed(proxy)

class ProxyLeaseManager:
    def __init__(
        self,
        proxy_managers: Dict[str, ProxyManager],
        default_provider: str = "free",
        free_modules: Optional[Set[str]] = None,
        db: Optional[Any] = None,
    ):
        # Accept a single manager for backward compatibility during transition.
        if not isinstance(proxy_managers, dict):
            provider = getattr(getattr(proxy_managers, "provider", None), "name", "free")
            default_provider = provider
            proxy_managers = {provider: proxy_managers}

        self.proxy_managers: Dict[str, Any] = dict(proxy_managers)
        self.default_provider = default_provider
        # Backward-compatible alias for code/tests that still reference the
        # single proxy manager. Points to the default provider or first manager.
        self.proxy_manager = self.proxy_managers.get(self.default_provider) or next(iter(self.proxy_managers.values()), None)
        self.free_modules: Set[str] = set(free_modules or {"login", "auditor", "adder", "dmsender"})
        self.login_provider: str = str(CONFIG.get("LOGIN_PROXY_PROVIDER", "free") or "free").lower()
        if self.login_provider not in self.proxy_managers:
            self.login_provider = "free"
        self.module_overrides: Dict[str, str] = {}
        self.db = db

        self._lock = asyncio.Lock()
        self._condition = asyncio.Condition(self._lock)
        self.proxy_nodes: Dict[str, ProxyNode] = {}
        self.proxy_cooldown: Set[str] = set()
        self.account_cooldown: Dict[str, float] = {}
        self._reaper_task: Optional[asyncio.Task] = None
        self._pool_maintenance_task: Optional[asyncio.Task] = None
        self._pool_target: int = int(CONFIG.get("FREE_PROXY_TARGET_WORKING", 40) or 40)
        self._last_pool_target: int = self._pool_target
        self._last_usable_accounts: int = 0
        self._is_running = False
        self._liveness_check: Optional[Callable[[str, Optional[str], Optional[str]], Any]] = None
        self.stats: Dict[str, int] = {"total_acquires": 0, "total_releases": 0, "cooldown_activations": 0, "current_active_leases": 0, "stale_leases_reaped": 0}

        self._load_module_overrides_sync()

    def _load_module_overrides_sync(self) -> None:
        if self.db is None:
            return
        try:
            stored_default = self.db.get_setting("proxy_default_provider", None)
            if stored_default in self.proxy_managers:
                self.default_provider = str(stored_default)
                self.proxy_manager = self.proxy_managers[self.default_provider]
            stored_login = str(self.db.get_setting("proxy_login_provider", None) or "").lower()
            if stored_login in self.proxy_managers:
                self.login_provider = stored_login
            raw = self.db.get_setting("proxy_module_overrides", {})
            if isinstance(raw, dict):
                self.module_overrides = {str(k): str(v) for k, v in raw.items() if v in self.proxy_managers}
        except Exception as e:
            logger.warning(f"ProxyLeaseManager failed to load module overrides: {e}")

    async def _persist_module_overrides(self) -> None:
        if self.db is None:
            return
        try:
            await self.db.set_setting_async("proxy_module_overrides", self.module_overrides)
        except Exception as e:
            logger.warning(f"ProxyLeaseManager failed to persist module overrides: {e}")

    def set_module_provider(self, module: str, provider: str) -> bool:
        provider = str(provider or "").lower()
        if provider not in self.proxy_managers:
            return False
        module = str(module or "").strip().lower()
        if not module:
            return False
        self.module_overrides[module] = provider
        asyncio.create_task(self._persist_module_overrides())
        return True

    def clear_module_override(self, module: str) -> bool:
        module = str(module or "").strip().lower()
        if module in self.module_overrides:
            del self.module_overrides[module]
            asyncio.create_task(self._persist_module_overrides())
            return True
        return False

    def _custom_pool_live(self) -> bool:
        mgr = self.proxy_managers.get("custom")
        return bool(mgr is not None and getattr(mgr, "working_proxies", None))

    def get_module_provider(self, module: Optional[str]) -> str:
        module = str(module or "").strip().lower()
        if module in self.module_overrides:
            return self.module_overrides[module]
        if module == "login" and self.login_provider in self.proxy_managers:
            # Dashboard custom pool is the login primary; starve fallback in
            # acquire_proxy jumps to the free pool when it has no nodes.
            return self.login_provider
        if module in self.free_modules:
            # Dashboard custom list wins when populated, else scraped free pool.
            return "custom" if self._custom_pool_live() else "free"
        if self.default_provider == "custom" and not self._custom_pool_live():
            # Switch ON (custom) but list empty: never starve unlisted modules.
            return "free"
        return self.default_provider

    def get_routing_summary(self) -> Dict[str, Any]:
        return {
            "default_provider": self.default_provider,
            "login_provider": self.login_provider,
            "free_modules": sorted(self.free_modules),
            "module_overrides": dict(self.module_overrides),
            "providers": sorted(self.proxy_managers.keys()),
        }

    def set_liveness_check(self, hook: Callable[[str, Optional[str], Optional[str]], Any]) -> None:
        """Register an async hook(leased_to, proxy_id, lease_id) -> bool used by the
        reaper to decide whether a long-held lease still backs a live session."""
        self._liveness_check = hook

    def _proxy_id_from_record(self, proxy_dict: Dict[str, Any]) -> Optional[str]:
        proxy_id = proxy_dict.get("proxy_id")
        if proxy_id: return str(proxy_id)
        url = proxy_dict.get("url")
        if url: return str(url)
        host = proxy_dict.get("host", proxy_dict.get("addr", ""))
        port = proxy_dict.get("port")
        return f"{host}:{port}" if host and port else None

    async def start(self) -> None:
        if self._is_running: return
        self._is_running = True
        await self._sync_proxies()
        self._reaper_task = asyncio.create_task(self._auto_reaper_loop())
        self._pool_maintenance_task = asyncio.create_task(self._pool_maintenance_loop())
        logger.info("ProxyLeaseManager started with auto-reaper")

    async def stop(self) -> None:
        self._is_running = False
        if self._pool_maintenance_task:
            self._pool_maintenance_task.cancel()
            try: await self._pool_maintenance_task
            except asyncio.CancelledError: pass
        self._pool_maintenance_task = None
        if self._reaper_task:
            self._reaper_task.cancel()
            try: await self._reaper_task
            except asyncio.CancelledError: pass
        self._reaper_task = None
        logger.info("ProxyLeaseManager stopped")

    async def _sync_proxies(self) -> None:
        incoming: Dict[str, Dict[str, Any]] = {}
        for manager in self.proxy_managers.values():
            working = list(manager.working_proxies)
            if not working:
                working = list(getattr(manager, "proxies", None) or [])
            manager_name = getattr(manager.provider, "name", "unknown")
            for pd in working:
                if not isinstance(pd, dict):
                    pd = {
                        "proxy_id": getattr(pd, "proxy_id", None),
                        "host": getattr(pd, "host", ""),
                        "addr": getattr(pd, "host", ""),
                        "port": getattr(pd, "port", 0),
                        "type": getattr(pd, "protocol", "socks5"),
                        "proxy_type": getattr(pd, "protocol", "socks5"),
                        "username": getattr(pd, "username", None),
                        "password": getattr(pd, "password", None),
                        "url": getattr(pd, "url", ""),
                        "latency": getattr(pd, "latency", 5000.0),
                    }
                pid = self._proxy_id_from_record(pd)
                if pid:
                    pd = dict(pd)
                    pd.setdefault("provider", manager_name)
                    incoming[pid] = pd
        async with self._condition:
            for pid, pd in incoming.items():
                node = self.proxy_nodes.get(pid)
                if node is None:
                    node = ProxyNode(proxy_id=pid, host=pd.get("host", pd.get("addr", "")), port=int(pd.get("port", 0)),
                                     protocol=pd.get("type", pd.get("proxy_type", "socks5")), username=pd.get("username"),
                                     password=pd.get("password"), url=pd.get("url", ""), latency=float(pd.get("latency", 5000.0)),
                                     provider=pd.get("provider", "unknown"))
                    self.proxy_nodes[pid] = node
                else:
                    node.latency = float(pd.get("latency", node.latency))
                    node.health_state = "healthy"
            for pid in list(self.proxy_nodes):
                if pid in incoming: continue
                if not self.proxy_nodes[pid].is_leased:
                    self.proxy_nodes.pop(pid, None)
                    self.proxy_cooldown.discard(pid)

    async def _auto_reaper_loop(self) -> None:
        while self._is_running:
            try:
                await asyncio.sleep(COOLDOWN_CHECK_INTERVAL)
                # Refresh the node pool continuously: start() snapshots BEFORE
                # background proxy testing has found anything, so without this
                # the pool stays empty until some consumer calls acquire_proxy.
                await self._sync_proxies()
                now = time.time()
                expired_proxies = [pid for pid in list(self.proxy_cooldown) if not self.proxy_nodes.get(pid) or not self.proxy_nodes[pid].is_in_cooldown()]
                expired_accounts = [ph for ph, cu in list(self.account_cooldown.items()) if now >= cu]
                # Snapshot stale-lease candidates under the lock, verify liveness
                # outside it (the hook takes SessionManager's lock).
                stale_candidates: List[Tuple[ProxyNode, str, float]] = []
                async with self._condition:
                    for node in self.proxy_nodes.values():
                        if node.is_leased and node.lease_time and (now - node.lease_time) > PROXY_LEASE_STALE_TTL:
                            stale_candidates.append((node, node.lease_id or "", now - node.lease_time))
                    for pid in expired_proxies: self.proxy_cooldown.discard(pid)
                    for ph in expired_accounts: self.account_cooldown.pop(ph, None)
                    self._condition.notify_all()
                for node, snapshot_lease_id, lease_age in stale_candidates:
                    live = True
                    if self._liveness_check is not None:
                        try:
                            live = bool(await self._liveness_check(node.leased_to or "", node.proxy_id, node.lease_id or ""))
                        except Exception:
                            live = True  # cannot verify: never force-release on hook failure
                    if live:
                        continue
                    async with self._condition:
                        # Re-verify: only reap if the SAME lease is still held.
                        if not node.is_leased or node.lease_id != snapshot_lease_id:
                            continue
                        held_by = node.leased_to
                        node.release()
                        self.stats["current_active_leases"] = max(0, self.stats["current_active_leases"] - 1)
                        self.stats["stale_leases_reaped"] += 1
                        self._condition.notify_all()
                    logger.warning(
                        "PROXY_LEASE_REAPED | proxy=%s | held_by=%s | lease=%s | age=%.0fs | no live session",
                        node.safe_label(), held_by or "?", snapshot_lease_id or "?", lease_age,
                    )
            except asyncio.CancelledError: break
            except Exception as e:
                logger.error(f"Auto-Reaper error: {e}")
                await asyncio.sleep(COOLDOWN_CHECK_INTERVAL)

    async def acquire_proxy(
        self,
        phone: str,
        timeout: float = 10.0,
        allow_reserved: bool = False,
        module: Optional[str] = None,
        sticky_proxy_id: Optional[str] = None,
        provider_override: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        if not self._is_running:
            return None
        provider = provider_override if provider_override in self.proxy_managers else self.get_module_provider(module)
        manager = self.proxy_managers.get(provider)
        if manager is None:
            logger.warning(f"PROXY_ROUTE_NO_PROVIDER | module={module or 'default'} | provider={provider}")
            return None
        await self._sync_proxies()
        login_route = bool(allow_reserved)
        started_at = time.monotonic()
        fell_back = False
        if login_route:
            kicker = getattr(getattr(manager, "provider", None), "ensure_min_working", None)
            if callable(kicker) and self._get_available_count(provider) < (self.login_reserve_limit(provider) or 1):
                try:
                    await asyncio.to_thread(kicker, self.login_reserve_limit(provider) or 1)
                except Exception:
                    pass
        deadline = time.monotonic() + max(0.0, timeout)
        async with self._condition:
            while self._is_running:
                cooldown_until = self.account_cooldown.get(phone)
                if cooldown_until is not None:
                    remaining = cooldown_until - time.time()
                    if remaining > 0:
                        wait_for = min(remaining, max(0.0, deadline - time.monotonic()))
                        if wait_for <= 0: return None
                        try: await asyncio.wait_for(self._condition.wait(), timeout=wait_for)
                        except asyncio.TimeoutError:
                            if time.monotonic() >= deadline: return None
                            continue
                    else: self.account_cooldown.pop(phone, None)
                if (
                    login_route
                    and not fell_back
                    and "login" not in self.module_overrides
                    and (
                        (time.monotonic() - started_at) > LOGIN_PROVIDER_FALLBACK_SECONDS
                        or self._get_available_count(provider) == 0
                    )
                ):
                    fell_back = True
                    alt = self._best_available_provider(exclude=provider)
                    if alt:
                        logger.warning(
                            "LOGIN_PROXY_FALLBACK | from=%s | to=%s | login pool starved",
                            provider, alt,
                        )
                        provider = alt
                        manager = self.proxy_managers.get(provider)
                reserve = 0 if allow_reserved else self.login_reserve_limit(provider)
                if not allow_reserved and self._get_available_count(provider) <= reserve:
                    # Preferred pool starved (e.g. tiny custom pool in 3-5min
                    # post-lease cooldowns while the free pool sits idle):
                    # fall back once to the best available provider instead
                    # of burning the whole acquire timeout.
                    if not fell_back:
                        alt = self._best_available_provider(exclude=provider)
                        if alt and self._get_available_count(alt) > self.login_reserve_limit(alt):
                            logger.warning(
                                "PROXY_PROVIDER_FALLBACK | module=%s | from=%s | to=%s | preferred pool starved",
                                module or "default", provider, alt,
                            )
                            fell_back = True
                            provider = alt
                            manager = self.proxy_managers.get(provider)
                            reserve = self.login_reserve_limit(provider)
                    remaining = deadline - time.monotonic()
                    if remaining <= 0: return None
                    try: await asyncio.wait_for(self._condition.wait(), timeout=min(remaining, 5.0))
                    except asyncio.TimeoutError:
                        if time.monotonic() >= deadline: return None
                    continue
                # 1. Try sticky proxy first
                if sticky_proxy_id:
                    node = self.proxy_nodes.get(sticky_proxy_id)
                    if node and node.provider == provider and not node.is_leased and not node.is_in_cooldown() and sticky_proxy_id not in self.proxy_cooldown:
                        lease_id = uuid.uuid4().hex[:16]
                        if node.acquire(phone, lease_id):
                            self.stats["total_acquires"] += 1
                            self.stats["current_active_leases"] += 1
                            proxy = node.to_telethon_proxy()
                            if proxy:
                                proxy["url"] = node.url
                                proxy["__proxy_id"] = sticky_proxy_id
                                proxy["__lease_id"] = lease_id
                                return proxy
                            node.release(); self.stats["current_active_leases"] = max(0, self.stats["current_active_leases"] - 1)
                # 2. Fallback: any free proxy in provider
                for pid, node in self.proxy_nodes.items():
                    if node.provider != provider:
                        continue
                    if node.is_leased:
                        continue
                    if pid in self.proxy_cooldown and not node.is_in_cooldown():
                        self.proxy_cooldown.discard(pid)
                    if pid in self.proxy_cooldown or node.is_in_cooldown():
                        continue
                    lease_id = uuid.uuid4().hex[:16]
                    if not node.acquire(phone, lease_id): continue
                    self.stats["total_acquires"] += 1
                    self.stats["current_active_leases"] += 1
                    proxy = node.to_telethon_proxy()
                    if proxy is None:
                        node.release(); self.stats["current_active_leases"] = max(0, self.stats["current_active_leases"] - 1)
                        continue
                    proxy["url"] = node.url
                    proxy["__proxy_id"] = pid; proxy["__lease_id"] = lease_id
                    return proxy
                remaining = deadline - time.monotonic()
                if remaining <= 0: return None
                try: await asyncio.wait_for(self._condition.wait(), timeout=min(remaining, 5.0))
                except asyncio.TimeoutError:
                    if time.monotonic() >= deadline: return None
        return None

    async def clear_account_cooldown(self, phone: str) -> None:
        async with self._condition:
            self.account_cooldown.pop(phone, None)
            self._condition.notify_all()

    async def release_proxy(self, *, proxy_url: Optional[str], phone: str, proxy_id: Optional[str] = None, lease_id: Optional[str] = None, should_cooldown: bool = False, cooldown_reason: str = "") -> None:
        async with self._condition:
            node = self.proxy_nodes.get(proxy_id) if proxy_id else None
            if node is None and proxy_url:
                for c in self.proxy_nodes.values():
                    if c.url == proxy_url: node = c; break
            if node is None: return
            if not node.is_leased or node.leased_to != phone: return
            if lease_id is not None and node.lease_id != lease_id: return
            if should_cooldown:
                # Error path: rest the proxy AND hold the account back so it is
                # not hammered again immediately.
                node.put_in_cooldown(duration_seconds=humanized_proxy_cooldown())
                self.proxy_cooldown.add(node.proxy_id)
                self.account_cooldown[phone] = time.time() + ACCOUNT_COOLDOWN_SECONDS
                self.stats["cooldown_activations"] += 1
                self.stats["current_active_leases"] = max(0, self.stats["current_active_leases"] - 1)
            else:
                # Normal disconnect: free the lease, then give the proxy its
                # human rest window (3-5 min + micro-jitter) before it may
                # serve another account. Zero rest (tests) skips the cooldown set
                # so the node is immediately reusable.
                node.release()
                rest = humanized_proxy_cooldown()
                if rest > 0:
                    node.start_cooldown(duration_seconds=rest)
                    self.proxy_cooldown.add(node.proxy_id)
                self.stats["total_releases"] += 1
                self.stats["current_active_leases"] = max(0, self.stats["current_active_leases"] - 1)
            self._condition.notify_all()

    def get_available_count(self) -> int:
        return self._get_available_count(None)

    def _get_available_count(self, provider: Optional[str] = None) -> int:
        return sum(
            1 for n in self.proxy_nodes.values()
            if (provider is None or n.provider == provider)
            and not n.is_leased
            and not n.is_in_cooldown()
            and n.proxy_id not in self.proxy_cooldown
        )

    def login_reserve_limit(self, provider: Optional[str] = None) -> int:
        """Login reserve for ONE provider. Never starves normal work: 10+ nodes
        -> up to LOGIN_RESERVED_PROXIES, 5-9 -> 3, 3-4 -> 1, fewer -> 0."""
        total = sum(
            1 for n in self.proxy_nodes.values()
            if provider is None or n.provider == provider
        )
        if total >= 10:
            return max(0, min(LOGIN_RESERVED_PROXIES, total - 4))
        if total >= 5:
            return min(3, total - 2)
        if total >= 3:
            return 1
        return 0

    def usable_available_count(self, provider: Optional[str] = None) -> int:
        """Proxies normal operations may actually consume (login reserve excluded)."""
        return max(0, self._get_available_count(provider) - self.login_reserve_limit(provider))

    def _best_available_provider(self, exclude: Optional[str] = None) -> Optional[str]:
        best, best_n = None, 0
        for name in self.proxy_managers:
            if name == exclude:
                continue
            n = self._get_available_count(name)
            if n > best_n:
                best, best_n = name, n
        return best

    def _free_pool_target(self, usable_accounts: int) -> int:
        ratio = float(CONFIG.get("FREE_PROXY_TARGET_RATIO", 1.20) or 1.20)
        minimum = int(CONFIG.get("FREE_PROXY_MIN_WORKING", 10) or 10)
        fallback = int(CONFIG.get("FREE_PROXY_TARGET_WORKING", 40) or 40)
        if usable_accounts <= 0:
            return max(minimum, fallback)
        return max(minimum, int(math.ceil(usable_accounts * max(1.0, ratio))))

    async def _refresh_free_pool_target(self) -> int:
        counter = getattr(self.db, "count_usable_accounts", None) if self.db else None
        if not callable(counter):
            return self._pool_target
        try:
            usable = int(await counter() or 0)
        except Exception:
            return self._pool_target
        self._last_usable_accounts = usable
        self._last_pool_target = self._free_pool_target(usable)
        self._pool_target = self._last_pool_target
        manager = self.proxy_managers.get("free")
        provider = getattr(manager, "provider", None) if manager else None
        if provider is not None:
            try:
                provider.target_working = self._pool_target
            except Exception:
                pass
        return self._pool_target

    async def _maintain_free_pool_once(self) -> None:
        manager = self.proxy_managers.get("free")
        provider = getattr(manager, "provider", None) if manager else None
        if provider is None:
            return
        target = await self._refresh_free_pool_target()
        await self._sync_proxies()
        usable_now = self.usable_available_count("free")
        total_now = sum(1 for n in self.proxy_nodes.values() if n.provider == "free")
        # Top up based on *usable* (unleased, not cooling) proxies. Total
        # pool membership is not enough: a pool full of resting nodes still
        # starves acquires.
        if usable_now >= target:
            return
        # ensure_min_working() compares against total pool membership, which
        # is the wrong signal here: much of the pool may be leased or in
        # cooldown. Force a fresh bounded scrape/sample instead.
        refresher = getattr(provider, "request_refresh", None)
        kicked = False
        if callable(refresher):
            try:
                await asyncio.to_thread(refresher)
                kicked = True
            except Exception:
                kicked = False
        if not kicked:
            kicker = getattr(provider, "ensure_min_working", None)
            if callable(kicker):
                try:
                    kicked = bool(await asyncio.to_thread(kicker, target))
                except Exception:
                    kicked = False
        if kicked:
            logger.warning(
                "FREE_PROXY_POOL_TOPUP | usable_accounts=%s target=%s usable=%s total=%s",
                self._last_usable_accounts,
                target,
                usable_now,
                total_now,
            )

    async def _pool_maintenance_loop(self) -> None:
        interval = max(
            15,
            int(CONFIG.get("FREE_PROXY_MAINTENANCE_INTERVAL_SECONDS", 60) or 60),
        )
        while self._is_running:
            try:
                await self._maintain_free_pool_once()
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.error(f"Proxy pool maintenance error: {exc}")
            await asyncio.sleep(interval)

    async def ensure_login_reserve(self) -> int:
        """Top the login reserve up before a login starts."""
        await self._maintain_free_pool_once()
        provider = self.get_module_provider("login")
        manager = self.proxy_managers.get(provider)
        if manager is None:
            return 0
        need = self.login_reserve_limit(provider) or 1
        kicker = getattr(getattr(manager, "provider", None), "ensure_min_working", None)
        if callable(kicker):
            try:
                await asyncio.to_thread(kicker, need)
            except Exception:
                pass
        await self._sync_proxies()
        return self._get_available_count(provider)

    async def get_usable_count_async(self) -> int:
        async with self._condition: return self.usable_available_count()

    async def get_available_count_async(self) -> int:
        async with self._condition: return self.get_available_count()

    async def get_stats(self) -> Dict[str, Any]:
        async with self._condition:
            provider_counts = {}
            for p in self.proxy_managers.keys():
                provider_counts[p] = {
                    "available": self._get_available_count(p),
                    "total": sum(1 for n in self.proxy_nodes.values() if n.provider == p),
                }
            return {
                **self.stats,
                "available_proxies": self.get_available_count(),
                "usable_proxies": self.usable_available_count(),
                "free_target": self._last_pool_target,
                "free_target_ratio": float(CONFIG.get("FREE_PROXY_TARGET_RATIO", 1.20) or 1.20),
                "usable_accounts": self._last_usable_accounts,
                "total_proxy_nodes": len(self.proxy_nodes),
                "proxies_in_cooldown": len(self.proxy_cooldown),
                "accounts_in_cooldown": len(self.account_cooldown),
                "provider_counts": provider_counts,
                "routing": self.get_routing_summary(),
            }

# ────────────────────────────────────────────────────────────────
# 2. ACCOUNT LEASE LAYER (Runtime Ownership & Eligibility)
# ────────────────────────────────────────────────────────────────
class AccountState(str, enum.Enum):
    AVAILABLE = "available"; RESERVED = "reserved"; BUSY = "busy"
    QUARANTINED = "quarantined"; TERMINAL = "terminal"; DB_TERMINAL = "db_terminal"

@dataclass
class AccountLease:
    phone: str; session_fingerprint: str; owner: str; worker_id: str; module: str
    proxy_id: Optional[str] = None
    acquired_at: float = field(default_factory=time.time)
    last_activity: float = field(default_factory=time.time)
    expires_at: float = field(default_factory=lambda: time.time() + 3600)
    lease_id: str = field(default_factory=lambda: uuid.uuid4().hex[:12])
    def is_expired(self) -> bool: return time.time() > self.expires_at
    def touch(self) -> None: self.last_activity = time.time(); self.expires_at = time.time() + 3600

class AccountLeaseManager:
    def __init__(self, db: SuiteDatabase, lease_ttl: float = 3600.0):
        self.db = db; self._lease_ttl = lease_ttl; self._lock = asyncio.Lock()
        self._leases: Dict[str, AccountLease] = {}; self._states: Dict[str, AccountState] = {}
        self._reaper_task: Optional[asyncio.Task] = None; self._is_running = False
        self._stats: Dict[str, Any] = {"leases_active": 0, "leases_acquired": 0, "leases_released": 0, "leases_expired": 0, "quarantines": 0}

    async def start(self) -> None:
        if self._is_running: return
        self._is_running = True; self._reaper_task = asyncio.create_task(self._reaper_loop())
    async def stop(self) -> None:
        self._is_running = False
        if self._reaper_task:
            self._reaper_task.cancel()
            try: await self._reaper_task
            except asyncio.CancelledError: pass
        self._reaper_task = None
        async with self._lock: self._leases.clear(); self._states.clear()

    async def _reaper_loop(self) -> None:
        while self._is_running:
            try:
                await asyncio.sleep(30)
                expired = [pk for pk, l in list(self._leases.items()) if l.is_expired()]
                async with self._lock:
                    for pk in expired:
                        self._leases.pop(pk, None); self._states[pk] = AccountState.AVAILABLE; self._stats["leases_expired"] += 1
            except asyncio.CancelledError: break
            except Exception as e: logger.error(f"Reaper error: {e}")

    @staticmethod
    def normalize_phone(phone: str) -> str: return "".join(c for c in str(phone) if c.isdigit())
    def _key(self, phone: str) -> str: return self.normalize_phone(phone)

    async def is_eligible(self, phone: str) -> bool:
        record = await self.db.get_session_by_phone_async(self._key(phone))
        if not record: return False
        if is_spam_park_active(record): return False
        return str(record.get("status", "")).lower() in ELIGIBLE_DB_STATUSES

    async def filter_eligible(self, accounts: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        return [
            acc for acc in accounts
            if str(acc.get("status", "")).lower() in ELIGIBLE_DB_STATUSES
            and not is_spam_park_active(acc)
        ]

    async def acquire(self, phone: str, *, module: str = "unknown", worker_id: Optional[str] = None, timeout: float = 30.0, skip_if_busy: bool = False) -> Optional[AccountLease]:
        clean_phone = self._key(phone)
        owner = f"{module}:{worker_id or uuid.uuid4().hex[:8]}"
        async with self._lock:
            existing = self._leases.get(clean_phone)
            state = self._states.get(clean_phone, AccountState.AVAILABLE)
            if existing and not existing.is_expired() and state in (AccountState.BUSY, AccountState.RESERVED):
                if skip_if_busy: return None
            if state == AccountState.QUARANTINED: return None

        deadline = time.time() + timeout
        while True:
            async with self._lock:
                existing = self._leases.get(clean_phone)
                state = self._states.get(clean_phone, AccountState.AVAILABLE)
                if state in (AccountState.QUARANTINED, AccountState.TERMINAL): return None
                if (existing is None or existing.is_expired()) and state in (AccountState.AVAILABLE, AccountState.TERMINAL):
                    record = await self.db.get_session_by_phone_async(clean_phone)
                    sess_str = record.get("session_string") or record.get("session", "") if record else ""
                    api_id = int(record.get("api_id", 0)) if record else 0
                    fingerprint = compute_session_fingerprint(sess_str, api_id) if sess_str else ""
                    lease = AccountLease(phone=clean_phone, session_fingerprint=fingerprint, owner=owner,
                                         worker_id=worker_id or "", module=module)
                    self._leases[clean_phone] = lease; self._states[clean_phone] = AccountState.RESERVED
                    self._stats["leases_acquired"] += 1; self._stats["leases_active"] = len(self._leases)
                    return lease
                if existing and not existing.is_expired() and state in (AccountState.BUSY, AccountState.RESERVED):
                    if skip_if_busy: return None
                    if existing.owner == owner: existing.touch(); self._states[clean_phone] = AccountState.BUSY; return existing
                if time.time() > deadline: return None
            await asyncio.sleep(0.5)

    async def release(self, phone: str, owner: str) -> bool:
        async with self._lock:
            lease = self._leases.get(self._key(phone))
            if lease and lease.owner == owner:
                del self._leases[self._key(phone)]; self._states[self._key(phone)] = AccountState.AVAILABLE
                self._stats["leases_released"] += 1; self._stats["leases_active"] = len(self._leases)
                return True
            return False

    async def fail_account(self, phone: str, category: ErrorCategory, reason: str) -> None:
        clean_phone = self._key(phone)
        async with self._lock:
            if category in (ErrorCategory.AUTH_KEY_DUPLICATED, ErrorCategory.SESSION_REVOKED, ErrorCategory.AUTH_KEY_UNREGISTERED, ErrorCategory.ACCOUNT_BANNED):
                self._states[clean_phone] = AccountState.QUARANTINED; self._stats["quarantines"] += 1
            else:
                self._states[clean_phone] = AccountState.AVAILABLE
            self._leases.pop(clean_phone, None); self._stats["leases_active"] = len(self._leases)
        db_mappings = {ErrorCategory.AUTH_KEY_DUPLICATED: "auth_key_duplicated", ErrorCategory.AUTH_KEY_UNREGISTERED: "revoked",
                       ErrorCategory.SESSION_REVOKED: "revoked", ErrorCategory.ACCOUNT_BANNED: "banned",
                       ErrorCategory.ACCOUNT_FLOOD: "failed", ErrorCategory.NETWORK_TIMEOUT: "failed", ErrorCategory.PROXY_ERROR: "failed"}
        db_status = db_mappings.get(category, "failed")
        try: await asyncio.to_thread(lambda: self.db.update_session_status(phone, db_status, reason=reason))
        except Exception as e: logger.error(f"DB status update failed in fail_account: {e}")

    async def get_state(self, phone: str) -> AccountState:
        async with self._lock: return self._states.get(self._key(phone), AccountState.AVAILABLE)
    async def is_busy(self, phone: str) -> bool:
        async with self._lock: return self._states.get(self._key(phone), AccountState.AVAILABLE) in (AccountState.BUSY, AccountState.RESERVED)
    async def get_stats(self) -> Dict[str, Any]:
        async with self._lock:
            return {**self._stats, "leases_active": len(self._leases),
                    "available": sum(1 for s in self._states.values() if s == AccountState.AVAILABLE),
                    "busy": sum(1 for s in self._states.values() if s in (AccountState.BUSY, AccountState.RESERVED)),
                    "quarantined": sum(1 for s in self._states.values() if s == AccountState.QUARANTINED),
                    "terminal": sum(1 for s in self._states.values() if s == AccountState.TERMINAL)}
    async def get_owned_phones(self) -> List[str]:
        async with self._lock: return list(self._leases.keys())

# ────────────────────────────────────────────────────────────────
# 3. SESSION LAYER (Client Lifecycle & Acquisition)
# ────────────────────────────────────────────────────────────────
class SessionLifecycleState(str, enum.Enum):
    UNKNOWN = "unknown"; AVAILABLE = "available"; RESERVED = "reserved"; BUSY = "busy"
    QUARANTINED = "quarantined"; DISCONNECTED = "disconnected"; TERMINAL = "terminal"
    LOGIN_PENDING = "login_pending"; OTP_WAITING = "otp_waiting"; TWOFA_WAITING = "twofa_waiting"

@dataclass
class SessionInfo:
    phone: str; session_fingerprint: str; status: str
    lifecycle: SessionLifecycleState = SessionLifecycleState.UNKNOWN
    client: Any = None; client_building: bool = False
    proxy_url: Optional[str] = None; proxy_id: Optional[str] = None; proxy_lease_id: Optional[str] = None
    owner: Optional[str] = None; worker_id: Optional[str] = None; reservation_id: Optional[str] = None
    lease_id: Optional[str] = None; client_id: Optional[str] = None
    connection_ts: Optional[float] = None; last_used_ts: float = field(default_factory=time.time)
    last_error: Optional[str] = None; creation_ts: float = field(default_factory=time.time)

@dataclass
class SessionLease:
    phone: str; session_fingerprint: str; client: Any; proxy_url: Optional[str]
    proxy_id: Optional[str]; proxy_lease_id: Optional[str]; owner: str; worker_id: Optional[str]
    lease_id: str; acquired_at: float = field(default_factory=time.time)
    proxy_record: Optional[dict] = None; proxy_should_cooldown: bool = False; proxy_cooldown_reason: str = ""
    released: bool = False

class SessionAlreadyOwnedError(Exception): pass

class SessionManager:
    def __init__(self, db: SuiteDatabase, proxy_manager: Optional[ProxyManager] = None, proxy_lease_manager: Optional[ProxyLeaseManager] = None, max_active_clients: int = 200, session_idle_ttl: float = 600.0):
        self.db = db; self.proxy_manager = proxy_manager; self.proxy_lease_manager = proxy_lease_manager
        self._lock = asyncio.Lock(); self._sessions: Dict[str, SessionInfo] = {}
        self._max_active_clients = max_active_clients; self._active_count = 0
        self._closed = False
        self._session_idle_ttl = float(session_idle_ttl)
        # JIT / hit-and-run: do not reap sockets during boot or while a
        # just-used client is still within the human hold window.
        self._born_at = time.time()
        self._startup_grace = float(CONFIG.get("SESSION_CLEANUP_STARTUP_GRACE", 180.0))
        self._cleanup_min_hold = float(CONFIG.get("SESSION_CLEANUP_MIN_HOLD", 90.0))
        self._idle_cleanup_interval = float(CONFIG.get("SESSION_CLEANUP_INTERVAL", 45.0))
        self._last_idle_cleanup_ts = 0.0
        if self.proxy_lease_manager is not None:
            set_liveness_check = getattr(self.proxy_lease_manager, "set_liveness_check", None)
            if callable(set_liveness_check):
                set_liveness_check(self._is_proxy_lease_live)

    async def _is_proxy_lease_live(self, phone: str, proxy_id: Optional[str], lease_id: Optional[str]) -> bool:
        """True while the phone still owns a live session that may be using this proxy lease."""
        async with self._lock:
            info = self._sessions.get(self._session_key(phone))
            if not info:
                return False
            owning = (SessionLifecycleState.BUSY, SessionLifecycleState.RESERVED,
                      SessionLifecycleState.LOGIN_PENDING, SessionLifecycleState.OTP_WAITING,
                      SessionLifecycleState.TWOFA_WAITING)
            if info.lifecycle not in owning:
                return False
            if (info.lifecycle == SessionLifecycleState.BUSY and lease_id
                    and info.proxy_lease_id and info.proxy_lease_id != lease_id):
                return False
            return True

    @staticmethod
    def _safe_proxy_label(proxy_url: Optional[str]) -> str:
        if not proxy_url: return ""
        try:
            parsed = urlparse(proxy_url); host = parsed.hostname or ""; port = parsed.port or ""
            return f"{host}:{port}" if host else "<proxy>"
        except Exception: return "<proxy>"

    @staticmethod
    def normalize_phone(phone: str) -> str: return "".join(c for c in str(phone) if c.isdigit())
    def _session_key(self, phone: str) -> str: return self.normalize_phone(phone)

    async def _log_lifecycle(self, event: str, *, phone: str = "", session_fp: str = "", module: str = "", worker_id: str = "", client_id: str = "", proxy_url: str = "", error: str = "", **extra: Any) -> None:
        logger.debug("SESSION_LIFECYCLE | event=%s | phone=%s | session_fp=%s | module=%s | worker=%s | client_id=%s | proxy=%s | error=%s | extra=%s",
                     event, phone, session_fp, module, worker_id, client_id, proxy_url, error, extra)

    @asynccontextmanager
    async def acquire(self, phone: str, *, module: str = "unknown", worker_id: Optional[str] = None, proxy_provider: Optional[Callable] = None, proxy_provider_name: Optional[str] = None, timeout: Optional[float] = None, auto_release: bool = True, allow_direct: bool = False, skip_idle_cleanup: bool = False) -> AsyncIterator[Optional[SessionLease]]:
        if self._closed: raise RuntimeError("SessionManager is closed")
        clean_phone = self._session_key(phone)
        lease_owner_key = f"{module}:{worker_id or uuid.uuid4().hex[:8]}"
        reservation_id = uuid.uuid4().hex[:12]
        lease: Optional[SessionLease] = None; proxy_record: Optional[dict] = None; client: Any = None; yielded = False
        try:
            if not skip_idle_cleanup:
                await self.cleanup_idle_sessions()
            async with self._lock:
                existing = self._sessions.get(clean_phone)
                if existing and existing.lifecycle in (SessionLifecycleState.BUSY, SessionLifecycleState.RESERVED, SessionLifecycleState.LOGIN_PENDING, SessionLifecycleState.OTP_WAITING, SessionLifecycleState.TWOFA_WAITING):
                    raise SessionAlreadyOwnedError(f"Session +{clean_phone} is already owned by {existing.owner} (lifecycle={existing.lifecycle.value})")
                if existing and existing.lifecycle in (SessionLifecycleState.QUARANTINED, SessionLifecycleState.TERMINAL):
                    await self._log_lifecycle("SESSION_SKIPPED_TERMINAL", phone=clean_phone, session_fp=existing.session_fingerprint, module=module, worker_id=worker_id or "", error=f"lifecycle={existing.lifecycle.value}")
                    yield None; return
                if existing and existing.client is not None:
                    raise RuntimeError(f"Session +{clean_phone} has an unexpected retained client while lifecycle={existing.lifecycle.value}")
                if self._active_count >= self._max_active_clients:
                    raise RuntimeError(f"Maximum active clients ({self._max_active_clients}) reached")
                info = existing or SessionInfo(phone=clean_phone, session_fingerprint="", status="")
                self._sessions[clean_phone] = info
                info.lifecycle = SessionLifecycleState.RESERVED; info.owner = lease_owner_key
                info.worker_id = worker_id; info.reservation_id = reservation_id; info.lease_id = None
                info.last_used_ts = time.time()

            record = await self.db.get_session_by_phone_async(clean_phone)
            if not record: await self._rollback_reservation(clean_phone, lease_owner_key, reservation_id); yield None; return
            status = str(record.get("status", "")).lower()
            if status in TERMINAL_STATUSES:
                sess_str = record.get("session_string") or record.get("session", "")
                api_id = int(record.get("api_id") if record.get("api_id") not in BAD_SEED_API_IDS else seed_pair_for(record.get("platform"))[0])
                fingerprint = compute_session_fingerprint(sess_str, api_id)
                async with self._lock:
                    info = self._sessions.get(clean_phone)
                    if info and info.owner == lease_owner_key:
                        info.lifecycle = SessionLifecycleState.TERMINAL; info.status = status
                        info.session_fingerprint = fingerprint; info.owner = None; info.worker_id = None
                        info.reservation_id = None; info.lease_id = None
                await self._log_lifecycle("SESSION_SKIPPED_TERMINAL", phone=clean_phone, session_fp=fingerprint, module=module, worker_id=worker_id or "", error=f"status={status}")
                yield None; return

            session_str = record.get("session_string") or record.get("session")
            if not session_str: await self._rollback_reservation(clean_phone, lease_owner_key, reservation_id); yield None; return
            if is_spam_park_active(record) and str(module or "").lower() in ("adder", "dmsender"):
                await self._log_lifecycle(
                    "SESSION_SKIP_SPAM_PARK", phone=clean_phone, session_fp="",
                    module=module, worker_id=worker_id or "",
                    error="spam_until active — skip campaigns",
                )
                logger.info(
                    "SESSION_SKIP_SPAM_PARK | phone=%s | module=%s | not leasing for adding",
                    clean_phone, module,
                )
                await self._rollback_reservation(clean_phone, lease_owner_key, reservation_id)
                yield None
                return
            mod = str(module or "").lower()
            if is_module_rest_active(record, mod):
                await self._log_lifecycle(
                    "SESSION_SKIP_MODULE_REST", phone=clean_phone, session_fp="",
                    module=module, worker_id=worker_id or "",
                    error=f"{mod}_rest_until active",
                )
                logger.info(
                    "SESSION_SKIP_MODULE_REST | phone=%s | module=%s | 24h rest for this module only",
                    clean_phone, mod,
                )
                await self._rollback_reservation(clean_phone, lease_owner_key, reservation_id)
                yield None
                return
            _rec_api_id = record.get("api_id") if record.get("api_id") not in BAD_SEED_API_IDS else None
            api_id = int(_rec_api_id or seed_pair_for(record.get("platform"))[0]); api_hash = str((record.get("api_hash") if _rec_api_id else None) or seed_pair_for(record.get("platform"))[1])
            fingerprint = compute_session_fingerprint(session_str, api_id)
            device = resolve_account_device(record)
            stored_model = ""
            meta = record.get("device_metadata") if isinstance(record.get("device_metadata"), dict) else {}
            stored_model = str(meta.get("device_model") or record.get("device_model") or "").strip()
            if not stored_model:
                try:
                    stick = getattr(self.db, "stick_account_device_async", None)
                    if callable(stick):
                        await stick(clean_phone, device)
                    else:
                        stick_sync = getattr(self.db, "stick_account_device", None)
                        if callable(stick_sync):
                            await asyncio.to_thread(stick_sync, clean_phone, device)
                except Exception:
                    pass

            # Honor the caller's timeout for the proxy-wait phase. Callers that
            # omit it wait up to one full cooldown window (PROXY_ACQUIRE_TIMEOUT).
            # allow_direct is opt-in only (direct-fall adder): never a fallback
            # when the proxy pool is empty.
            proxy_wait = PROXY_ACQUIRE_TIMEOUT if timeout is None else max(1.0, min(float(timeout), PROXY_ACQUIRE_TIMEOUT))
            if allow_direct:
                proxy_record = None
                logger.info(
                    "SESSION_DIRECT_FALL | phone=%s | module=%s | connecting without proxy",
                    clean_phone, module,
                )
            else:
                if proxy_provider is not None: proxy_record = await proxy_provider(clean_phone)
                elif self.proxy_lease_manager is not None:
                    proxy_record = await self.proxy_lease_manager.acquire_proxy(clean_phone, timeout=proxy_wait, module=mod, provider_override=proxy_provider_name)
                if self.proxy_lease_manager is not None and proxy_record is None:
                    try:
                        proxy_stats = await self.proxy_lease_manager.get_stats()
                        logger.warning(
                            "SESSION_PROXY_UNAVAILABLE | phone=%s | module=%s | provider=%s | providers=%s",
                            clean_phone,
                            module,
                            self.proxy_lease_manager.get_module_provider(mod),
                            proxy_stats.get("provider_counts", {}),
                        )
                    except Exception:
                        pass
                    await self._log_lifecycle("SESSION_WAITING_FOR_PROXY", phone=clean_phone, session_fp=fingerprint, module=module, worker_id=worker_id or "", error="proxy acquisition returned no lease")
                    await self._rollback_reservation(clean_phone, lease_owner_key, reservation_id)
                    yield None; return

            client = self._create_client(session_str=session_str, api_id=api_id, api_hash=api_hash, device=device, proxy=proxy_record)
            client_id = str(id(client))
            logger.info(
                "SESSION_DEVICE | phone=%s | module=%s | device_model=%s | os=%s | app=%s",
                clean_phone, module,
                device.get("device_model"), device.get("system_version"), device.get("app_version"),
            )
            await self._log_lifecycle("SESSION_CLIENT_CREATED", phone=clean_phone, session_fp=fingerprint, module=module, worker_id=worker_id or "", client_id=client_id, proxy_url=(proxy_record or {}).get("url", "") if proxy_record else "")

            lease_id = uuid.uuid4().hex[:12]
            async with self._lock:
                info = self._sessions.get(clean_phone)
                if info is None: raise SessionAlreadyOwnedError(f"Session +{clean_phone} disappeared during acquisition")
                if info.owner != lease_owner_key: raise SessionAlreadyOwnedError(f"Session +{clean_phone} was acquired by another owner while I/O was in progress")
                if info.reservation_id != reservation_id: raise SessionAlreadyOwnedError(f"Session +{clean_phone} reservation changed while I/O was in progress")
                if info.client is not None: raise SessionAlreadyOwnedError(f"Session +{clean_phone} already has an active client")
                info.client = client; info.session_fingerprint = fingerprint; info.status = status
                info.lifecycle = SessionLifecycleState.BUSY; info.owner = lease_owner_key; info.worker_id = worker_id
                info.lease_id = lease_id; info.client_id = client_id; info.connection_ts = time.time()
                info.last_used_ts = time.time()
                info.proxy_url = proxy_record.get("url") if proxy_record else None
                info.proxy_id = proxy_record.get("__proxy_id") if proxy_record else None
                info.proxy_lease_id = proxy_record.get("__lease_id") if proxy_record else None
                self._active_count += 1

            lease = SessionLease(phone=clean_phone, session_fingerprint=fingerprint, client=client,
                                 proxy_url=proxy_record.get("url") if proxy_record else None,
                                 proxy_id=proxy_record.get("__proxy_id") if proxy_record else None,
                                 proxy_lease_id=proxy_record.get("__lease_id") if proxy_record else None,
                                 owner=lease_owner_key, worker_id=worker_id, lease_id=lease_id, proxy_record=proxy_record)
            await self._log_lifecycle("SESSION_ACQUIRED", phone=clean_phone, session_fp=fingerprint, module=module, worker_id=worker_id or "", client_id=client_id, proxy_url=lease.proxy_url or "", lease_id=lease_id)
            yielded = True
            yield lease
        except asyncio.CancelledError:
            if not yielded: await self._rollback_acquire_failure(clean_phone=clean_phone, owner_key=lease_owner_key, reservation_id=reservation_id, proxy_record=proxy_record, client=client)
            raise
        except BaseException:
            if not yielded: await self._rollback_acquire_failure(clean_phone=clean_phone, owner_key=lease_owner_key, reservation_id=reservation_id, proxy_record=proxy_record, client=client)
            raise
        finally:
            if lease is not None and auto_release: await self.release_lease(lease)

    async def reserve_login(self, phone: str, owner_key: str, client: Optional[Any] = None) -> bool:
        clean_phone = self._session_key(phone)
        record = await self.db.get_session_by_phone_async(clean_phone)
        if record and str(record.get("status", "")).lower() in TERMINAL_STATUSES: return False
        async with self._lock:
            info = self._sessions.get(clean_phone)
            if info and info.lifecycle in (SessionLifecycleState.BUSY, SessionLifecycleState.RESERVED, SessionLifecycleState.LOGIN_PENDING, SessionLifecycleState.OTP_WAITING, SessionLifecycleState.TWOFA_WAITING, SessionLifecycleState.QUARANTINED, SessionLifecycleState.TERMINAL): return False
            new_info = SessionInfo(phone=clean_phone, session_fingerprint="", status="login_pending", lifecycle=SessionLifecycleState.LOGIN_PENDING, client=client, owner=owner_key, worker_id=owner_key, lease_id=uuid.uuid4().hex[:12])
            if client is not None:
                new_info.client_id = str(id(client))
                new_info.connection_ts = time.time()
                # Count live clients only. A login reservation without a client
                # is ownership, not an active Telethon connection.
                self._active_count += 1
            self._sessions[clean_phone] = new_info
            return True

    async def set_login_stage(self, phone: str, owner_key: str, stage: SessionLifecycleState) -> bool:
        async with self._lock:
            info = self._sessions.get(self._session_key(phone))
            if not info or info.owner != owner_key: return False
            info.lifecycle = stage; return True

    async def release_login(self, phone: str, owner_key: str) -> None:
        clean_phone = self._session_key(phone)
        client_to_disconnect: Optional[Any] = None; proxy_url: Optional[str] = None; proxy_id: Optional[str] = None; proxy_lease_id: Optional[str] = None
        async with self._lock:
            info = self._sessions.get(clean_phone)
            if not info: return
            if info.owner != owner_key: return
            if info.lifecycle not in (SessionLifecycleState.LOGIN_PENDING, SessionLifecycleState.OTP_WAITING, SessionLifecycleState.TWOFA_WAITING): return
            client_to_disconnect = info.client; proxy_url = info.proxy_url; proxy_id = info.proxy_id; proxy_lease_id = info.proxy_lease_id
            if client_to_disconnect is not None: self._active_count = max(0, self._active_count - 1)
            self._sessions.pop(clean_phone, None)
        if client_to_disconnect is not None: await self._safe_disconnect_client(client_to_disconnect)
        if (proxy_url or proxy_id) and self.proxy_lease_manager is not None:
            try: await self.proxy_lease_manager.release_proxy(proxy_url=proxy_url, proxy_id=proxy_id, lease_id=proxy_lease_id, phone=clean_phone)
            except Exception as exc: logger.error("LOGIN_PROXY_RELEASE_FAILED | phone=%s | error=%s", clean_phone, exc)

    async def build_login_client(self, phone: str, owner_key: str, *, session_str: str, api_id: int, api_hash: str, device: dict, proxy: Optional[dict] = None) -> Optional[Any]:
        clean_phone = self._session_key(phone)
        login_lifecycles = (SessionLifecycleState.LOGIN_PENDING, SessionLifecycleState.OTP_WAITING, SessionLifecycleState.TWOFA_WAITING)
        async with self._lock:
            info = self._sessions.get(clean_phone)
            if not info or info.owner != owner_key or info.lifecycle not in login_lifecycles: return None
            if info.client is not None: return info.client
            if info.client_building: return None
            info.client_building = True
        client: Optional[Any] = None; proxy_record = proxy
        try:
            if proxy_record is None and self.proxy_lease_manager is not None:
                try:
                    await self.proxy_lease_manager.ensure_login_reserve()
                except Exception:
                    pass
                # Logins may dip into the reserved proxy buffer of the default provider.
                proxy_record = await self.proxy_lease_manager.acquire_proxy(clean_phone, timeout=PROXY_ACQUIRE_TIMEOUT, allow_reserved=True, module="login")
            if proxy_record is None: return None
            client = self._create_client(session_str=session_str, api_id=api_id, api_hash=api_hash, device=device, proxy=proxy_record)
            async with self._lock:
                info = self._sessions.get(clean_phone)
                if not info or info.owner != owner_key or info.lifecycle not in login_lifecycles: raise SessionAlreadyOwnedError(f"Login reservation lost for +{clean_phone}")
                if info.client is not None: raise SessionAlreadyOwnedError(f"Login client already exists for +{clean_phone}")
                info.client = client; info.proxy_url = proxy_record.get("url") if proxy_record else None
                info.proxy_id = proxy_record.get("__proxy_id") if proxy_record else None
                info.proxy_lease_id = proxy_record.get("__lease_id") if proxy_record else None
                info.client_id = str(id(client)); info.connection_ts = time.time(); info.last_used_ts = time.time()
                info.client_building = False; self._active_count += 1
                return client
        except BaseException:
            if client is not None: await self._safe_disconnect_client(client)
            if proxy_record and self.proxy_lease_manager is not None:
                try: await self.proxy_lease_manager.release_proxy(proxy_url=proxy_record.get("url"), proxy_id=proxy_record.get("__proxy_id"), lease_id=proxy_record.get("__lease_id"), phone=clean_phone)
                except Exception as exc: logger.error("LOGIN_BUILD_PROXY_ROLLBACK_FAILED | phone=%s | error=%s", clean_phone, exc)
            raise
        finally:
            async with self._lock:
                info = self._sessions.get(clean_phone)
                if info and info.owner == owner_key: info.client_building = False

    async def is_owned(self, phone: str) -> bool:
        async with self._lock:
            info = self._sessions.get(self._session_key(phone))
            if not info: return False
            return info.lifecycle in (SessionLifecycleState.BUSY, SessionLifecycleState.RESERVED, SessionLifecycleState.LOGIN_PENDING, SessionLifecycleState.OTP_WAITING, SessionLifecycleState.TWOFA_WAITING)

    async def peek_session(self, phone: str) -> Dict[str, Any]:
        owning = (
            SessionLifecycleState.BUSY, SessionLifecycleState.RESERVED,
            SessionLifecycleState.LOGIN_PENDING, SessionLifecycleState.OTP_WAITING,
            SessionLifecycleState.TWOFA_WAITING,
        )
        async with self._lock:
            info = self._sessions.get(self._session_key(phone))
            if not info:
                return {"owned": False, "owner": None, "lifecycle": None, "has_client": False, "worker_id": None}
            return {
                "owned": info.lifecycle in owning,
                "owner": info.owner,
                "lifecycle": info.lifecycle.value if info.lifecycle else None,
                "has_client": info.client is not None,
                "worker_id": info.worker_id,
            }

    async def snapshot_lease(self, phone: str) -> Optional[SessionLease]:
        """Return a lease handle for an already-owned live client without re-acquiring."""
        async with self._lock:
            info = self._sessions.get(self._session_key(phone))
            if not info or info.client is None or not info.owner:
                return None
            if info.lifecycle != SessionLifecycleState.BUSY:
                return None
            return SessionLease(
                phone=self._session_key(phone),
                session_fingerprint=info.session_fingerprint or "",
                client=info.client,
                proxy_url=info.proxy_url,
                proxy_id=info.proxy_id,
                proxy_lease_id=info.proxy_lease_id,
                owner=info.owner,
                worker_id=info.worker_id,
                lease_id=info.lease_id or "",
            )

    async def clear_account_cooldown(self, phone: str) -> None:
        plm = self.proxy_lease_manager
        if plm is None:
            return
        cleaner = getattr(plm, "clear_account_cooldown", None)
        if callable(cleaner):
            await cleaner(self._session_key(phone))

    async def _rollback_reservation(self, clean_phone: str, owner_key: str, reservation_id: Optional[str] = None) -> None:
        async with self._lock:
            info = self._sessions.get(clean_phone)
            if not info or info.owner != owner_key or (reservation_id is not None and info.reservation_id != reservation_id): return
            if info.lifecycle not in (SessionLifecycleState.QUARANTINED, SessionLifecycleState.TERMINAL): info.lifecycle = SessionLifecycleState.AVAILABLE
            info.owner = None; info.worker_id = None; info.reservation_id = None; info.lease_id = None
            info.last_used_ts = time.time()

    async def _rollback_acquire_failure(self, *, clean_phone: str, owner_key: str, reservation_id: Optional[str], proxy_record: Optional[dict], client: Optional[Any]) -> None:
        was_counted = False
        async with self._lock:
            info = self._sessions.get(clean_phone)
            if info and info.owner == owner_key and info.reservation_id == reservation_id:
                was_counted = info.client is not None
                info.client = None; info.proxy_url = None; info.proxy_id = None; info.proxy_lease_id = None
                info.owner = None; info.worker_id = None; info.reservation_id = None; info.lease_id = None
                info.client_id = None; info.connection_ts = None; info.last_used_ts = time.time()
                if info.lifecycle not in (SessionLifecycleState.QUARANTINED, SessionLifecycleState.TERMINAL): info.lifecycle = SessionLifecycleState.AVAILABLE
            if was_counted: self._active_count = max(0, self._active_count - 1)
        if client is not None: await self._safe_disconnect_client(client)
        if proxy_record and self.proxy_lease_manager is not None:
            try: await self.proxy_lease_manager.release_proxy(proxy_url=proxy_record.get("url"), proxy_id=proxy_record.get("__proxy_id"), lease_id=proxy_record.get("__lease_id"), phone=clean_phone, should_cooldown=True, cooldown_reason="acquire_failure")
            except Exception as exc: logger.error("ACQUIRE_ROLLBACK_PROXY_RELEASE_FAILED | phone=%s | error=%s", clean_phone, exc)

    async def _release_lease(self, phone_key: str, owner_key: str, lease_id: Optional[str] = None, should_cooldown: bool = False) -> None:
        client_to_disconnect: Optional[Any] = None; proxy_url: Optional[str] = None; proxy_id: Optional[str] = None; proxy_lease_id: Optional[str] = None
        lifecycle_after_release = SessionLifecycleState.AVAILABLE; client_was_active = False
        async with self._lock:
            info = self._sessions.get(phone_key)
            if not info: return
            if info.owner != owner_key: return
            if lease_id is not None and info.lease_id != lease_id: return
            if info.lifecycle in (SessionLifecycleState.QUARANTINED, SessionLifecycleState.TERMINAL): lifecycle_after_release = info.lifecycle
            client_to_disconnect = info.client; proxy_url = info.proxy_url; proxy_id = info.proxy_id; proxy_lease_id = info.proxy_lease_id
            if client_to_disconnect is not None: client_was_active = True; self._active_count = max(0, self._active_count - 1)
            info.client = None; info.proxy_url = None; info.proxy_id = None; info.proxy_lease_id = None
            info.owner = None; info.worker_id = None; info.reservation_id = None; info.lease_id = None
            info.client_id = None; info.connection_ts = None; info.last_used_ts = time.time()
            info.lifecycle = lifecycle_after_release
        if client_to_disconnect is not None: await self._safe_disconnect_client(client_to_disconnect)
        if (proxy_url or proxy_id) and self.proxy_lease_manager is not None:
            try: await self.proxy_lease_manager.release_proxy(proxy_url=proxy_url, proxy_id=proxy_id, lease_id=proxy_lease_id, phone=phone_key, should_cooldown=should_cooldown)
            except Exception as exc: logger.error("SESSION_PROXY_RELEASE_FAILED | phone=%s | proxy=%s | error=%s", phone_key, self._safe_proxy_label(proxy_url), exc)
        await self._log_lifecycle("SESSION_RELEASED", phone=phone_key, module=owner_key, client_id="", proxy_url=proxy_url or "", extra={"client_was_active": client_was_active, "active_count": self._active_count, "should_cooldown": should_cooldown})

    async def release_lease(self, lease: Optional[SessionLease]) -> None:
        if lease is None: return
        if lease.released: return
        phone_key = self._session_key(lease.phone)
        async with self._lock:
            info = self._sessions.get(phone_key)
            if not info: lease.released = True; return
            if info.owner != lease.owner: return
            if lease.lease_id is not None and info.lease_id != lease.lease_id: return
            lease.released = True
        await self._release_lease(phone_key, lease.owner, lease.lease_id, should_cooldown=lease.proxy_should_cooldown)

    async def mark_quarantined(self, phone: str, reason: str, category: ErrorCategory) -> None:
        clean_phone = self._session_key(phone); client_to_disconnect: Optional[Any] = None; proxy_url: Optional[str] = None
        proxy_id: Optional[str] = None; proxy_lease_id: Optional[str] = None; had_client = False; session_fp = ""
        async with self._lock:
            info = self._sessions.get(clean_phone)
            if info:
                session_fp = info.session_fingerprint; info.lifecycle = SessionLifecycleState.QUARANTINED
                info.last_error = f"{category.value}: {reason}"; client_to_disconnect = info.client
                proxy_url = info.proxy_url; proxy_id = info.proxy_id; proxy_lease_id = info.proxy_lease_id
                had_client = client_to_disconnect is not None
                info.client = None; info.proxy_url = None; info.proxy_id = None; info.proxy_lease_id = None
                info.owner = None; info.worker_id = None; info.lease_id = None; info.client_id = None
                if had_client: self._active_count = max(0, self._active_count - 1)
        if client_to_disconnect is not None: await self._safe_disconnect_client(client_to_disconnect)
        if (proxy_url or proxy_id) and self.proxy_lease_manager is not None:
            try: await self.proxy_lease_manager.release_proxy(proxy_url=proxy_url, proxy_id=proxy_id, lease_id=proxy_lease_id, phone=clean_phone, should_cooldown=True, cooldown_reason="quarantine")
            except Exception as exc: logger.error("QUARANTINE_PROXY_RELEASE_FAILED | phone=%s | error=%s", clean_phone, exc)
        # Never quarantine non-terminal categories (temporary spam restriction,
        # target-private, flood, privacy, etc.). If one reaches here, just log
        # and release the lease without touching the DB status.
        quarantinable_categories = {
            ErrorCategory.AUTH_KEY_DUPLICATED, ErrorCategory.SESSION_REVOKED,
            ErrorCategory.AUTH_KEY_UNREGISTERED, ErrorCategory.ACCOUNT_BANNED,
            ErrorCategory.UNAUTHORIZED,
        }
        if category not in quarantinable_categories:
            logger.warning(
                "QUARANTINE_SKIPPED_NON_TERMINAL | phone=%s | category=%s | reason=%s",
                clean_phone, category.value, reason[:80],
            )
            return

        db_status = {ErrorCategory.AUTH_KEY_DUPLICATED: "auth_key_duplicated", ErrorCategory.SESSION_REVOKED: "revoked",
                     ErrorCategory.AUTH_KEY_UNREGISTERED: "revoked", ErrorCategory.ACCOUNT_BANNED: "banned",
                     ErrorCategory.UNAUTHORIZED: "revoked"}.get(category, "permanently_failed")
        # `reason` goes to revocation_reason — NEVER to the session_str slot
        # (that would overwrite the stored session with the reason text).
        try: await asyncio.to_thread(lambda: self.db.update_session_status(clean_phone, db_status, reason=reason))
        except Exception as exc: logger.error("QUARANTINE_DB_UPDATE_FAILED | phone=%s | error=%s", clean_phone, exc)
        await self._log_lifecycle("SESSION_QUARANTINED", phone=clean_phone, session_fp=session_fp, module="session_manager", error=f"category={category.value}; reason={reason}")

    async def release(self, phone: str, module: str) -> None:
        clean_phone = self._session_key(phone)
        async with self._lock:
            info = self._sessions.get(clean_phone)
            if not info or info.owner != module: return
            lease_id = info.lease_id
        await self._release_lease(clean_phone, module, lease_id)

    async def release_proxy(self, phone: str, proxy_url: str) -> None:
        clean_phone = self._session_key(phone)
        async with self._lock:
            info = self._sessions.get(clean_phone)
            if info: info.proxy_url = None
        if self.proxy_lease_manager and proxy_url: await self.proxy_lease_manager.release_proxy(proxy_url=proxy_url, phone=clean_phone)
        elif self.proxy_manager and proxy_url:
            try: self.proxy_manager.mark_failed({"url": proxy_url})
            except Exception: pass

    def create_client(self, *, session_str: str, api_id: int = 0, api_hash: str = "", device: Optional[dict] = None, proxy: Optional[dict] = None) -> Any:
        _fb_id, _fb_hash = seed_pair_for((device or {}).get("platform"))
        return self._create_client(session_str=session_str, api_id=api_id or _fb_id, api_hash=api_hash or _fb_hash, device=device or {}, proxy=proxy)

    def _create_client(self, *, session_str: str, api_id: int, api_hash: str, device: dict, proxy: Optional[dict] = None) -> Any:
        from telethon import TelegramClient
        from telethon.sessions import StringSession
        # Telethon unpacks the proxy dict as **kwargs into Connection._parse_proxy,
        # so ONLY the six documented keys may be present. Lease metadata keys
        # (__proxy_id/__lease_id/url) raise TypeError instantly otherwise.
        clean_proxy: Optional[dict] = None
        if proxy:
            clean_proxy = {k: proxy[k] for k in
                           ("proxy_type", "addr", "port", "rdns", "username", "password")
                           if k in proxy}
        # Send the FULL stored fingerprint Telethon supports: device_model,
        # system_version, app_version, lang_code, system_lang_code. (lang_pack
        # is hardcoded '' by Telethon for unofficial clients and tz_offset is
        # derived from the host clock — neither is settable per client.)
        return TelegramClient(StringSession(session_str), api_id=api_id, api_hash=api_hash,
                              device_model=device.get("device_model", "PC 64bit"), system_version=device.get("system_version", "Windows 11"),
                              app_version=device.get("app_version", "4.8.4"),
                              lang_code=device.get("lang_code") or "en",
                              system_lang_code=device.get("system_lang_code") or "en-US",
                              proxy=clean_proxy, entity_cache_limit=100,
                              sequential_updates=False, receive_updates=False, auto_reconnect=True,
                              timeout=10.0, connection_retries=1, request_retries=1)

    async def _safe_disconnect_client(self, client: Optional[Any]) -> None:
        """Deep disconnect: cancel Telethon IO loops, disable reconnect, close TCP."""
        if not client:
            return
        try:
            try:
                client._auto_reconnect = False
            except Exception:
                pass
            sender = getattr(client, "_sender", None)
            if sender is not None and not isinstance(sender, bool):
                try:
                    sender._connecting = False
                except Exception:
                    pass
                for loop_name in ("_recv_loop", "_send_loop", "_ping_loop"):
                    task = getattr(sender, loop_name, None)
                    if isinstance(task, asyncio.Task) and not task.done():
                        task.cancel()
                connection = getattr(sender, "_connection", None)
                if connection is not None and not isinstance(connection, bool):
                    for loop_name in ("_recv_loop", "_send_loop", "_ping_loop"):
                        task = getattr(connection, loop_name, None)
                        if isinstance(task, asyncio.Task) and not task.done():
                            task.cancel()
            disc = getattr(client, "disconnect", None)
            if callable(disc):
                result = disc()
                if asyncio.iscoroutine(result):
                    await asyncio.wait_for(result, timeout=3.0)
        except Exception as e:
            logger.debug(f"Safe disconnect error: {e}")

    def _update_db_status_sync(self, phone: str, status: str, reason: str) -> None:
        try:
            if status not in ("revoked", "banned"): self.db.mark_account_failed(phone, reason)
            self.db.update_session_status(phone, status)
        except Exception as e: logger.error(f"DB status update failed for {phone}: {e}")

    async def disconnect_all(self) -> int:
        snapshots: list = []
        async with self._lock:
            for phone_key, info in list(self._sessions.items()):
                snapshots.append((phone_key, info.client, info.proxy_url, info.proxy_id, info.proxy_lease_id))
                if info.lifecycle not in (SessionLifecycleState.QUARANTINED, SessionLifecycleState.TERMINAL): info.lifecycle = SessionLifecycleState.DISCONNECTED
                info.client = None; info.proxy_url = None; info.proxy_id = None; info.proxy_lease_id = None
                info.owner = None; info.worker_id = None; info.lease_id = None; info.client_id = None
                info.connection_ts = None; info.last_used_ts = time.time()
            self._active_count = 0
        for phone_key, client, proxy_url, proxy_id, proxy_lease_id in snapshots:
            if client is not None: await self._safe_disconnect_client(client)
            if (proxy_url or proxy_id) and self.proxy_lease_manager is not None:
                try: await self.proxy_lease_manager.release_proxy(proxy_url=proxy_url, proxy_id=proxy_id, lease_id=proxy_lease_id, phone=phone_key)
                except Exception as exc: logger.error("DISCONNECT_ALL_PROXY_RELEASE_FAILED | phone=%s | error=%s", phone_key, exc)
        return len(snapshots)

    async def get_stats(self) -> Dict[str, Any]:
        async with self._lock:
            terminal = sum(1 for s in self._sessions.values() if s.lifecycle in (SessionLifecycleState.TERMINAL, SessionLifecycleState.QUARANTINED))
            busy = sum(1 for s in self._sessions.values() if s.lifecycle in (SessionLifecycleState.BUSY, SessionLifecycleState.RESERVED, SessionLifecycleState.LOGIN_PENDING, SessionLifecycleState.OTP_WAITING, SessionLifecycleState.TWOFA_WAITING))
            return {"total_tracked": len(self._sessions), "active_clients": self._active_count, "busy": busy, "quarantined": terminal, "max_clients": self._max_active_clients}

    async def validate_invariants(self) -> Dict[str, Any]:
        async with self._lock:
            live_clients = sum(1 for s in self._sessions.values() if s.client is not None)
            owned_sessions = sum(1 for s in self._sessions.values() if s.owner is not None)
            violations = []
            for phone, info in self._sessions.items():
                if info.lifecycle == SessionLifecycleState.BUSY and info.client is None: violations.append(f"{phone}: BUSY without client")
                if info.client is None and info.proxy_url is not None and info.lifecycle not in (SessionLifecycleState.LOGIN_PENDING, SessionLifecycleState.OTP_WAITING, SessionLifecycleState.TWOFA_WAITING): violations.append(f"{phone}: proxy exists without client")
                if info.owner is None and info.lease_id is not None: violations.append(f"{phone}: lease_id without owner")
                if info.owner is None and info.lifecycle == SessionLifecycleState.BUSY: violations.append(f"{phone}: BUSY without owner")
            if live_clients != self._active_count: violations.append(f"active_count mismatch: counter={self._active_count}, actual={live_clients}")
            return {"ok": not violations, "active_count": self._active_count, "live_clients": live_clients, "owned_sessions": owned_sessions, "tracked_sessions": len(self._sessions), "violations": violations}

    async def cleanup_idle_sessions(self) -> int:
        now = time.time()
        if (now - self._born_at) < self._startup_grace:
            return 0
        if (now - self._last_idle_cleanup_ts) < self._idle_cleanup_interval:
            return 0
        self._last_idle_cleanup_ts = now
        min_idle = max(self._session_idle_ttl, self._cleanup_min_hold)
        retiring = []
        async with self._lock:
            for phone_key, info in list(self._sessions.items()):
                if info.lifecycle != SessionLifecycleState.AVAILABLE or info.client is None:
                    continue
                idle_for = now - float(info.last_used_ts or 0.0)
                held_for = now - float(info.connection_ts or info.creation_ts or 0.0)
                if idle_for <= min_idle or held_for <= self._cleanup_min_hold:
                    continue
                cleanup_owner = f"__cleanup__:{uuid.uuid4().hex[:8]}"
                info.lifecycle = SessionLifecycleState.RESERVED
                info.owner = cleanup_owner
                info.lease_id = None
                retiring.append((phone_key, cleanup_owner, info.client))
        removed = 0
        for phone_key, cleanup_owner, client in retiring:
            await self._safe_disconnect_client(client)
            async with self._lock:
                info = self._sessions.get(phone_key)
                if info and info.owner == cleanup_owner and info.lifecycle == SessionLifecycleState.RESERVED:
                    info.client = None; info.proxy_url = None; info.owner = None; info.worker_id = None; info.lease_id = None
                    info.client_id = None; info.lifecycle = SessionLifecycleState.DISCONNECTED; info.last_used_ts = time.time()
                    self._active_count = max(0, self._active_count - 1); removed += 1
        # Login reservations are not covered above (AVAILABLE-only): an
        # abandoned OTP/2FA wait would hold its proxy lease forever when the
        # auditor (which sweeps stale auth states) is disabled. Reap login
        # lifecycles idle past the same horizon: disconnect + release proxy.
        stale_login = []
        async with self._lock:
            for phone_key, info in list(self._sessions.items()):
                if info.lifecycle not in (SessionLifecycleState.LOGIN_PENDING, SessionLifecycleState.OTP_WAITING, SessionLifecycleState.TWOFA_WAITING):
                    continue
                if info.client_building:
                    continue
                born = max(float(info.creation_ts or 0.0), float(info.connection_ts or 0.0), float(info.last_used_ts or 0.0))
                if born <= 0 or (now - born) <= min_idle:
                    continue
                stale_login.append((phone_key, info.client, info.proxy_url, info.proxy_id, info.proxy_lease_id))
                self._sessions.pop(phone_key, None)
                if info.client is not None:
                    self._active_count = max(0, self._active_count - 1)
        for phone_key, stale_client, p_url, p_id, p_lease in stale_login:
            if stale_client is not None:
                await self._safe_disconnect_client(stale_client)
            if (p_url or p_id) and self.proxy_lease_manager is not None:
                try:
                    await self.proxy_lease_manager.release_proxy(proxy_url=p_url, proxy_id=p_id, lease_id=p_lease, phone=phone_key)
                except Exception:
                    pass
            removed += 1
            logger.info("LOGIN_RESERVATION_REAPED | phone=%s | idle-expired login released", phone_key)
        return removed

# Backwards-compatible helper
async def safe_acquire_session(session_manager: SessionManager, phone: str, *, module: str = "unknown", worker_id: Optional[str] = None, proxy_provider=None, proxy_provider_name=None, timeout: float = 30.0) -> Optional[SessionLease]:
    async with session_manager.acquire(phone, module=module, worker_id=worker_id, proxy_provider=proxy_provider, proxy_provider_name=proxy_provider_name, timeout=timeout, auto_release=False) as lease:
        return lease