"""Phase 5 — dialog + media metadata (no downloads by default).

For one account per run, walk the dialogs that phase 2 sampled and persist
metadata only::

    audit_data/dialogs/<account_id>.jsonl
    audit_data/media/<account_id>.jsonl
    audit_data/checkpoints/p5_<account_id>.json

Binary media is downloaded only when ``AUDIT_MEDIA_DOWNLOAD=true``.  The phase
is resume-safe through the checkpoint file.

Run::

    python -m audit.p5_collect --limit 1
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import sys
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from . import config
from .runtime import AuditRuntime, build_runtime, run
from .store import AuditStore, read_json, read_jsonl, write_json_atomic, write_jsonl_atomic
from .telegram import (
    FATAL_AUTH_ERRORS,
    call_with_flood_retry,
    ensure_connected,
    fetch_dialogs,
    media_kind,
)

logger = logging.getLogger("AuditMedia")

DIALOG_FIELDS = [
    "account_id", "chat_id", "title", "username", "type", "participants_count",
    "creator", "admin", "megagroup", "broadcast", "date",
]
MEDIA_FIELDS = [
    "account_id", "chat_id", "message_id", "kind", "mime_type", "size",
    "file_name", "date",
]


def dialog_metadata(account_id: str, chat: Any, my_id: int) -> Dict[str, Any]:
    """One row of chat metadata; never message content."""
    entity = getattr(chat, "entity", None)
    chat_id = getattr(chat, "id", None)
    if getattr(entity, "bot", False):
        kind = "bot"
    elif bool(getattr(entity, "broadcast", False)):
        kind = "channel"
    elif bool(getattr(entity, "megagroup", False)) or entity is not None:
        kind = "group"
    else:
        kind = "private"
    date = getattr(chat, "date", None)
    return {
        "account_id": account_id,
        "chat_id": chat_id,
        "title": getattr(chat, "title", None) or getattr(entity, "title", None),
        "username": getattr(entity, "username", None),
        "type": kind,
        "participants_count": int(getattr(entity, "participants_count", 0) or 0),
        "creator": bool(getattr(entity, "creator", False)),
        "admin": getattr(entity, "admin_rights", None) is not None,
        "megagroup": bool(getattr(entity, "megagroup", False)),
        "broadcast": bool(getattr(entity, "broadcast", False)),
        "date": date.isoformat() if hasattr(date, "isoformat") else None,
        "is_self": chat_id == my_id,
    }


def media_metadata(account_id: str, chat_id: Any, message: Any) -> Optional[Dict[str, Any]]:
    media = getattr(message, "media", None)
    if media is None:
        return None
    document = getattr(media, "document", None)
    file_info = getattr(message, "file", None)
    date = getattr(message, "date", None)
    return {
        "account_id": account_id,
        "chat_id": chat_id,
        "message_id": getattr(message, "id", None),
        "kind": media_kind(message),
        "mime_type": getattr(document, "mime_type", None),
        "size": int(getattr(document, "size", 0) or 0),
        "file_name": getattr(file_info, "name", None),
        "date": date.isoformat() if hasattr(date, "isoformat") else None,
    }


def _checkpoint_path(store: AuditStore, account_id: str):
    return store.path("checkpoints") / f"p5_{account_id}.json"


def _is_done(store: AuditStore, account_id: str) -> bool:
    payload = read_json(_checkpoint_path(store, account_id), default=None)
    return bool(payload and payload.get("completed"))


async def collect_media(runtime: AuditRuntime, store: AuditStore, row: Dict[str, Any],
                        *, now: Optional[datetime] = None,
                        download: Optional[bool] = None,
                        max_dialogs: Optional[int] = None) -> Dict[str, Any]:
    account_id = str(row.get("account_id") or "")
    scraped_at = (now or datetime.now(timezone.utc)).isoformat()
    should_download = config.MEDIA_DOWNLOAD if download is None else bool(download)
    dialog_cap = int(max_dialogs or config.MAX_DIALOGS)

    if not account_id:
        raise ValueError("registry row has no account_id")
    if not row.get("eligible"):
        return _finish(store, account_id, scraped_at, {"dialogs": 0, "media": 0},
                       status="skipped", reason="not eligible", completed=True)

    dialog_rows: List[Dict[str, Any]] = []
    media_rows: List[Dict[str, Any]] = []
    errors: List[Dict[str, Any]] = []

    async with runtime.lease(account_id) as lease:
        if lease is None:
            return _finish(store, account_id, scraped_at, {"dialogs": 0, "media": 0},
                           status="skipped", reason="session not leasable", completed=False)
        client = lease.client
        try:
            try:
                await ensure_connected(client, timeout=config.CONNECT_TIMEOUT)
            except FATAL_AUTH_ERRORS:
                raise
            except Exception as exc:
                return _finish(store, account_id, scraped_at, {"dialogs": 0, "media": 0},
                               status="skipped", reason=f"connect failed: {type(exc).__name__}: {exc}",
                               completed=False)
            me = await call_with_flood_retry(lambda: client.get_me())
            my_id = int(getattr(me, "id", 0) or 0)
            dialogs = await call_with_flood_retry(lambda: fetch_dialogs(client)) or []

            for chat in dialogs[:dialog_cap]:
                dialog_rows.append(dialog_metadata(account_id, chat, my_id))
                entity = getattr(chat, "entity", None)
                try:
                    batch = await call_with_flood_retry(
                        lambda: client.get_messages(entity, limit=config.MESSAGE_SAMPLE)
                    )
                except Exception as exc:
                    errors.append({"chat_id": getattr(chat, "id", None),
                                   "error": f"{type(exc).__name__}: {exc}"})
                    batch = []
                for message in batch or []:
                    row_meta = media_metadata(account_id, getattr(chat, "id", None), message)
                    if row_meta is None:
                        continue
                    media_rows.append(row_meta)
                    if should_download:
                        await _download(client, message, store, account_id, row_meta)
                low, high = config.DIALOG_INTERVAL
                if high:
                    await asyncio.sleep((low + high) / 2)

            write_jsonl_atomic(store.path("dialogs") / f"{account_id}.jsonl", dialog_rows)
            write_jsonl_atomic(store.path("media") / f"{account_id}.jsonl", media_rows)
            for media_row in media_rows:
                if store.mongo:
                    store.mongo.upsert_media(media_row)
            return _finish(
                store, account_id, scraped_at,
                {"dialogs": len(dialog_rows), "media": len(media_rows),
                 "downloaded": sum(1 for row in media_rows if row.get("downloaded"))},
                status="done", errors=errors,
            )
        except Exception as exc:
            logger.exception("Media scan failed for %s", account_id)
            return _finish(store, account_id, scraped_at,
                           {"dialogs": len(dialog_rows), "media": len(media_rows)},
                           status="error", reason=f"{type(exc).__name__}: {exc}",
                           errors=errors)


async def _download(client: Any, message: Any, store: AuditStore,
                    account_id: str, media_row: Dict[str, Any]) -> None:
    target_dir = store.path("media") / account_id
    target_dir.mkdir(parents=True, exist_ok=True)
    target = target_dir / f"{media_row.get('message_id')}_{media_row.get('kind') or 'file'}"
    try:
        path = await client.download_media(message, file=str(target))
        media_row["downloaded"] = bool(path)
        media_row["path"] = str(path) if path else None
    except Exception as exc:  # pragma: no cover - network dependent
        media_row["downloaded"] = False
        media_row["download_error"] = f"{type(exc).__name__}: {exc}"


def _finish(store: AuditStore, account_id: str, scraped_at: str,
            counts: Dict[str, int], *, status: str, reason: str = "",
            completed: Optional[bool] = None,
            errors: Optional[List[Dict[str, Any]]] = None) -> Dict[str, Any]:
    payload = {
        "account_id": account_id,
        "phase": "p5_media",
        "status": status,
        "completed": (status == "done") if completed is None else bool(completed),
        "counts": counts,
        "reason": reason,
        "errors": errors or [],
        "updated_at": scraped_at,
    }
    write_json_atomic(_checkpoint_path(store, account_id), payload)
    return payload


async def run_phase(db: Any = None, *, limit: Optional[int] = None,
                    phone: Optional[str] = None,
                    phones: Optional[List[str]] = None,
                    force: bool = False,
                    download: Optional[bool] = None,
                    store: Optional[AuditStore] = None,
                    runtime: Optional[AuditRuntime] = None) -> Dict[str, Any]:
    store = store or AuditStore(db)
    rows = store.load_sessions()

    from .p1_registry import normalize_phone

    targets: List[str] = []
    if phone:
        targets.append(normalize_phone(phone))
    if phones:
        targets.extend(normalize_phone(item) for item in phones if str(item or "").strip())
    targets = list(dict.fromkeys(targets))
    if targets:
        wanted = set(targets)
        rows = [row for row in rows if row["account_id"] in wanted]
    if not force and not targets:
        rows = [row for row in rows if not _is_done(store, row["account_id"])]
    if limit is not None:
        cap = int(limit)
    elif targets:
        cap = len(targets)
    else:
        cap = config.MAX_ACCOUNTS_PER_RUN
    rows = rows[:max(0, min(cap, 50))]

    results: List[Dict[str, Any]] = []

    async def execute(active: AuditRuntime) -> None:
        for index, row in enumerate(rows):
            if index:
                low, high = config.ACCOUNT_INTERVAL
                await asyncio.sleep((low + high) / 2)
            results.append(await collect_media(active, store, row, download=download))

    if runtime is not None:
        await execute(runtime)
    else:
        async with build_runtime(db) as owned:
            await execute(owned)

    stats = {
        "accounts": len(results),
        "dialogs": sum(int(item["counts"].get("dialogs", 0)) for item in results),
        "media": sum(int(item["counts"].get("media", 0)) for item in results),
        "downloaded": sum(int(item["counts"].get("downloaded", 0)) for item in results),
        "errors": sum(1 for item in results if item["status"] == "error"),
    }
    store.upsert_run({
        "run_id": f"p5-{int(datetime.now(timezone.utc).timestamp())}",
        "phase": "p5_media",
        "status": "done",
        "counts": stats,
    })
    return {"stats": stats, "results": results}


def verify(store: AuditStore) -> List[str]:
    """Every completed checkpoint must have a matching media file."""
    problems: List[str] = []
    for path in sorted(store.path("checkpoints").glob("p5_*.json")):
        payload = read_json(path, default={}) or {}
        account_id = payload.get("account_id")
        if payload.get("status") != "done":
            continue
        media_file = store.path("media") / f"{account_id}.jsonl"
        if not media_file.exists():
            problems.append(f"{account_id}: missing {media_file.name}")
            continue
        rows = read_jsonl(media_file)
        if len(rows) != int(payload.get("counts", {}).get("media", 0)):
            problems.append(f"{account_id}: media rows differ from checkpoint")
    return problems


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Audit phase 5 — media metadata")
    parser.add_argument("--limit", type=int, default=None)
    parser.add_argument("--phone", default=None)
    parser.add_argument("--force", action="store_true")
    parser.add_argument("--download", action="store_true")
    args = parser.parse_args(argv)
    result = run(run_phase(
        limit=args.limit, phone=args.phone, force=args.force,
        download=True if args.download else None,
    ))
    stats = result["stats"]
    store = AuditStore()
    problems = verify(store)
    if problems:
        print("P5 FAIL")
        for problem in problems:
            print(f"  - {problem}")
        return 1
    print(
        f"P5 PASS — {stats['accounts']} accounts, {stats['dialogs']} dialogs, "
        f"{stats['media']} media rows (downloaded={stats['downloaded']})"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
