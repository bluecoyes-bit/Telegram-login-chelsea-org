"""Phase 1 — build the read-only account registry.

Reads ``source_accounts`` (the existing Mongo collection) and writes
``audit_data/sessions.json``.  The registry stores only a *pointer* to the
session (``db:<phone>``); the StringSession secret is never copied.

Account ids are raw phone digits on purpose: the operator wants to see the
real number in CSVs and the UI.  Nothing is hashed or masked.

Run::

    python -m audit.p1_registry
"""

from __future__ import annotations

import argparse
import sys
import time
from typing import Any, Dict, Iterable, List, Optional

from .models import SessionRecord
from .runtime import build_runtime, run
from .store import AuditStore

ELIGIBLE_DB_STATUSES = frozenset({"active", "pending", "2fa_required", "restricted"})
TERMINAL_DB_STATUSES = frozenset({
    "revoked", "banned", "deactivated", "invalid",
    "auth_key_duplicated", "permanently_failed", "quarantined",
})


def normalize_phone(value: Any) -> str:
    """Return the raw phone digits (no masking, no hashing)."""
    return "".join(ch for ch in str(value or "") if ch.isdigit())


def _iso(value: Any) -> str:
    from .telegram import iso
    return iso(value) or ""


def build_registry(records: Iterable[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Convert source-account documents into validated registry rows."""
    rows: Dict[str, Dict[str, Any]] = {}
    for doc in records or []:
        phone = normalize_phone(doc.get("phone"))
        if not phone:
            continue
        status = str(doc.get("status") or "unknown").strip().lower() or "unknown"
        has_session = bool(doc.get("session_string") or doc.get("session"))
        row = {
            "account_id": phone,
            "phone": f"+{phone}",
            "session_ref": f"db:{phone}",
            "status": status,
            "has_session": has_session,
            "dc_id": int(doc.get("dc_id") or 0),
            "proxy_provider": "db" if doc.get("proxy") else "unknown",
            "eligible": bool(
                has_session
                and status in ELIGIBLE_DB_STATUSES
                and status not in TERMINAL_DB_STATUSES
            ),
            "last_checked": _iso(
                doc.get("last_checked_time")
                or doc.get("last_updated")
                or doc.get("timestamp")
            ),
        }
        validated = SessionRecord.model_validate(row).model_dump()
        existing = rows.get(phone)
        # Prefer a usable row when the same phone appears twice.
        if existing is None or (validated["eligible"] and not existing["eligible"]):
            rows[phone] = validated
    return sorted(rows.values(), key=lambda item: item["account_id"])


def summarize(rows: List[Dict[str, Any]]) -> Dict[str, int]:
    return {
        "total": len(rows),
        "eligible": sum(1 for row in rows if row["eligible"]),
        "terminal": sum(1 for row in rows if row["status"] in TERMINAL_DB_STATUSES),
        "without_session": sum(1 for row in rows if not row["has_session"]),
    }


async def collect_registry(db: Any = None) -> List[Dict[str, Any]]:
    if db is not None:
        records = list(await db.get_all_suite_sessions())
        return build_registry(records)
    async with build_runtime(db, start_proxies=False) as runtime:
        records = await runtime.all_sessions()
    return build_registry(records)


async def run_phase(db: Any = None, *, store: Optional[AuditStore] = None
                    ) -> Dict[str, Any]:
    store = store or AuditStore(db)
    rows = await collect_registry(db)
    store.write_sessions(rows)
    stats = summarize(rows)
    store.upsert_run({
        "run_id": f"p1-{int(time.time())}",
        "phase": "p1_registry",
        "status": "done",
        "counts": stats,
    })
    return {"stats": stats, "path": str(store.sessions_path), "rows": rows}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Audit phase 1 — registry")
    parser.add_argument("--json", action="store_true", help="print the registry")
    args = parser.parse_args(argv)
    result = run(run_phase())
    stats = result["stats"]
    print(
        f"P1 PASS — {stats['total']} accounts "
        f"({stats['eligible']} eligible, {stats['terminal']} terminal) "
        f"-> {result['path']}"
    )
    if args.json:
        import json
        print(json.dumps(result["rows"], indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
