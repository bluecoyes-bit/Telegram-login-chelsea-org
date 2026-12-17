"""Phase 8 — operations: one full pass and an optional scheduler.

``run_once`` chains registry -> collect one account -> score -> export ->
entities.  ``AuditScheduler`` repeats that on an interval and is disabled unless
``AUDIT_SCHEDULER_ENABLED=true``; the default remains manual CLI/API runs.

Run::

    python -m audit.ops --once
    python -m audit.ops --daemon
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import sys
import time
from datetime import datetime, timezone
from typing import Any, Dict, Optional

from . import config
from .store import AuditStore, append_jsonl

logger = logging.getLogger("AuditOps")


async def run_once(db: Any = None, *, limit: Optional[int] = 1,
                   phone: Optional[str] = None, spambot: Optional[bool] = None,
                   store: Optional[AuditStore] = None,
                   session_manager: Any = None,
                   proxy_lease_manager: Any = None) -> Dict[str, Any]:
    """Run every phase once and return per-phase stats."""
    from . import p1_registry, p2_collect, p3_score, p4_export, p6_entities
    from .runtime import build_runtime

    store = store or AuditStore(db)
    started = time.time()
    results: Dict[str, Any] = {}

    results["p1"] = (await p1_registry.run_phase(db, store=store))["stats"]

    async with build_runtime(
        db, session_manager=session_manager,
        proxy_lease_manager=proxy_lease_manager,
    ) as runtime:
        results["p2"] = (await p2_collect.run_phase(
            db, store=store, runtime=runtime, limit=limit,
            phone=phone, spambot_enabled=spambot,
        ))["stats"]

    results["p3"] = (await p3_score.run_phase(store=store))["stats"]
    results["p4"] = (await p4_export.run_phase(store=store))["stats"]
    results["p6"] = (await p6_entities.run_phase(store=store))["stats"]

    summary = {
        "started_at": datetime.fromtimestamp(started, tz=timezone.utc).isoformat(),
        "duration_seconds": round(time.time() - started, 2),
        "phases": results,
    }
    append_jsonl(store.path("logs") / "ops.jsonl", summary)
    store.upsert_run({
        "run_id": f"p8-{int(started)}",
        "phase": "p8_ops",
        "status": "done",
        "counts": {key: len(value) if isinstance(value, dict) else 1
                   for key, value in results.items()},
    })
    return summary


class AuditScheduler:
    """Repeating full pass, off unless ``AUDIT_SCHEDULER_ENABLED`` is set."""

    def __init__(self, db: Any, *, session_manager: Any = None,
                 proxy_lease_manager: Any = None,
                 interval_minutes: Optional[int] = None,
                 limit: Optional[int] = 1):
        self.db = db
        self.session_manager = session_manager
        self.proxy_lease_manager = proxy_lease_manager
        self.interval_minutes = int(interval_minutes or config.SCHEDULER_INTERVAL_MIN)
        self.limit = limit
        self._task: Optional[asyncio.Task] = None
        self._stop = asyncio.Event()
        self._lock = asyncio.Lock()

    @property
    def running(self) -> bool:
        return self._task is not None and not self._task.done()

    async def start(self) -> bool:
        if not config.SCHEDULER_ENABLED:
            logger.info("Audit scheduler disabled (AUDIT_SCHEDULER_ENABLED=false)")
            return False
        if self.running:
            return True
        self._stop.clear()
        self._task = asyncio.create_task(self._loop(), name="audit-scheduler")
        logger.info("Audit scheduler started (every %s min)", self.interval_minutes)
        return True

    async def stop(self) -> None:
        self._stop.set()
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except (asyncio.CancelledError, Exception):
                pass
            self._task = None

    async def _loop(self) -> None:
        while not self._stop.is_set():
            async with self._lock:
                try:
                    summary = await run_once(
                        self.db, limit=self.limit,
                        session_manager=self.session_manager,
                        proxy_lease_manager=self.proxy_lease_manager,
                    )
                    logger.info("Audit pass finished: %s", summary["phases"].get("p2"))
                except Exception:
                    logger.exception("Scheduled audit pass failed")
            try:
                await asyncio.wait_for(
                    self._stop.wait(), timeout=self.interval_minutes * 60,
                )
            except asyncio.TimeoutError:
                continue


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Audit phase 8 — ops")
    parser.add_argument("--once", action="store_true", help="run one full pass")
    parser.add_argument("--daemon", action="store_true", help="run on the configured interval")
    parser.add_argument("--limit", type=int, default=1)
    parser.add_argument("--phone", default=None)
    args = parser.parse_args(argv)

    if args.daemon:
        if not config.SCHEDULER_ENABLED:
            print("P8 SKIP — set AUDIT_SCHEDULER_ENABLED=true to run the scheduler")
            return 0
        from .runtime import build_runtime

        async def _daemon() -> None:
            async with build_runtime() as runtime:
                scheduler = AuditScheduler(
                    runtime.db,
                    session_manager=runtime.session_manager,
                    proxy_lease_manager=runtime.proxy_lease_manager,
                    limit=args.limit,
                )
                config.SCHEDULER_ENABLED = True
                await scheduler.start()
                try:
                    await asyncio.Event().wait()
                finally:
                    await scheduler.stop()

        from .runtime import run as run_async
        run_async(_daemon())
        return 0

    from .runtime import run as run_async
    summary = run_async(run_once(limit=args.limit, phone=args.phone))
    p2 = summary["phases"].get("p2", {})
    print(
        f"P8 PASS — {summary['duration_seconds']}s · "
        f"collected {p2.get('collected', 0)} · "
        f"A={summary['phases'].get('p3', {}).get('A', 0)} "
        f"B={summary['phases'].get('p3', {}).get('B', 0)} "
        f"C={summary['phases'].get('p3', {}).get('C', 0)} "
        f"D={summary['phases'].get('p3', {}).get('D', 0)}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
