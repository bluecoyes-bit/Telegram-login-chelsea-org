"""Shared runtime for the audit phases.

The runtime wires the *existing* ``SuiteDatabase`` / ``ProxyLeaseManager`` /
``SessionManager`` together so the audit pipeline leases accounts exactly the
same way the scraper does.  It never owns accounts permanently and it always
releases a lease, even when a phase raises.

Both the CLI and the web API build a runtime through :func:`build_runtime`; the
only difference is whether the database handle is passed in (web) or created
here (CLI).
"""

from __future__ import annotations

import asyncio
import logging
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator, Dict, List, Optional

logger = logging.getLogger("AuditRuntime")

AUDIT_MODULE = "audit"


class AuditRuntime:
    """Owns the database, proxy pool and session manager for one audit run."""

    def __init__(self, db: Any = None, *, owns_db: bool = False,
                 start_proxies: bool = True,
                 session_manager: Any = None,
                 proxy_lease_manager: Any = None,
                 proxy_managers: Optional[Dict[str, Any]] = None):
        self.db = db
        self.owns_db = owns_db
        self.start_proxies = start_proxies
        self.proxy_managers: Dict[str, Any] = dict(proxy_managers or {})
        self.proxy_lease_manager: Optional[Any] = proxy_lease_manager
        self.session_manager: Optional[Any] = session_manager
        self._owns_proxy_lease = proxy_lease_manager is None
        self._owns_session_manager = session_manager is None
        self._started = False

    # ── lifecycle ───────────────────────────────────────────────────────
    async def start(self) -> "AuditRuntime":
        if self._started:
            return self
        from resource_manager import (
            ProxyLeaseManager,
            ProxyManager,
            SessionManager,
        )
        from config import CONFIG

        if self.db is None:
            from database import SuiteDatabase
            self.db = SuiteDatabase()
            self.owns_db = True

        if not self.proxy_managers and self.proxy_lease_manager is None:
            self.proxy_managers = {
                "free": ProxyManager(provider_name="free"),
                "custom": ProxyManager(provider_name="custom", db=self.db),
            }
        if self.proxy_lease_manager is None:
            self.proxy_lease_manager = ProxyLeaseManager(
                self.proxy_managers,
                default_provider=CONFIG.get("DEFAULT_PROXY_PROVIDER", "free"),
                free_modules=CONFIG.get("FREE_PROXY_MODULES", {"login", "auditor", "adder", "dmsender"}),
                db=self.db,
            )
            if self.start_proxies:
                try:
                    await self.proxy_lease_manager.start()
                except Exception:
                    logger.warning("ProxyLeaseManager failed to start; continuing direct", exc_info=True)

        if self.session_manager is None:
            self.session_manager = SessionManager(
                db=self.db,
                proxy_manager=self.proxy_managers.get("free"),
                proxy_lease_manager=self.proxy_lease_manager,
                max_active_clients=CONFIG.get("MAX_POOL_ABSOLUTE", 200),
                session_idle_ttl=float(CONFIG.get("SESSION_IDLE_TTL", 600.0)),
            )
        self._started = True
        return self

    async def stop(self) -> None:
        if self._owns_session_manager and self.session_manager is not None:
            try:
                await self.session_manager.disconnect_all()
            except Exception:
                logger.debug("disconnect_all failed", exc_info=True)
        if self._owns_proxy_lease and self.proxy_lease_manager is not None:
            try:
                await self.proxy_lease_manager.stop()
            except Exception:
                logger.debug("proxy lease stop failed", exc_info=True)
        if self._owns_proxy_lease:
            for manager in self.proxy_managers.values():
                try:
                    manager.stop_background_testing()
                except Exception:
                    pass
        self._started = False

    # ── database ────────────────────────────────────────────────────────
    async def all_sessions(self) -> List[Dict[str, Any]]:
        if self.db is None:
            return []
        try:
            return list(await self.db.get_all_suite_sessions())
        except Exception:
            logger.exception("Could not load source accounts")
            return []

    async def get_session_record(self, phone: str) -> Optional[Dict[str, Any]]:
        if self.db is None:
            return None
        return await self.db.get_session_by_phone_async(phone)

    # ── leases ──────────────────────────────────────────────────────────
    async def is_busy(self, phone: str) -> bool:
        """True when another engine (dashboard/scraper) already owns the account."""
        if self.session_manager is None:
            return False
        try:
            return bool(await self.session_manager.is_owned(phone))
        except Exception:
            return False

    @asynccontextmanager
    async def lease(self, phone: str, *, timeout: Optional[float] = None
                    ) -> AsyncIterator[Optional[Any]]:
        """Yield a leased ``SessionLease`` or ``None``.

        ``None`` means the account is unusable right now (terminal, spam park,
        module rest, busy, no proxy).  The caller decides whether that is a
        skip or a ``session_valid=false`` record.
        """
        if self.session_manager is None:
            raise RuntimeError("AuditRuntime.start() must run before lease()")
        from resource_manager import SessionAlreadyOwnedError

        try:
            async with self.session_manager.acquire(
                phone,
                module=AUDIT_MODULE,
                worker_id=f"audit-{id(self) & 0xFFFF:x}",
                timeout=timeout,
                auto_release=True,
            ) as lease:
                yield lease
        except SessionAlreadyOwnedError:
            logger.info("Session %s is busy; audit will retry later", phone)
            yield None


@asynccontextmanager
async def build_runtime(db: Any = None, *, start_proxies: bool = True,
                        session_manager: Any = None,
                        proxy_lease_manager: Any = None
                        ) -> AsyncIterator[AuditRuntime]:
    runtime = AuditRuntime(
        db=db, start_proxies=start_proxies,
        session_manager=session_manager,
        proxy_lease_manager=proxy_lease_manager,
    )
    await runtime.start()
    try:
        yield runtime
    finally:
        await runtime.stop()


def run(coro: Any) -> Any:
    """Small helper so phases can be executed as ``python -m audit.pX``."""
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return asyncio.run(coro)
    raise RuntimeError("run() cannot be called from inside a running event loop")
