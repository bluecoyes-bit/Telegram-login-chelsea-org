"""Phase 6 — canonical entities and cross-account overlap.

Reads the phase-5 dialog metadata plus the phase-2 account records and writes::

    audit_data/entities.json    (users, groups, channels — deduped)
    audit_data/overlap.json     (chats seen in more than one account)

Only metadata is stored: ids, usernames, titles, counts.  No message content.

Run::

    python -m audit.p6_entities
"""

from __future__ import annotations

import argparse
import sys
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from .models import EntityRecord
from .runtime import run
from .store import AuditStore, read_jsonl, write_json_atomic


def _entity_type(dialog_type: Optional[str]) -> str:
    return "channel" if str(dialog_type or "").lower() == "channel" else "group"


def build_entities(registry: List[Dict[str, Any]], raw_rows: List[Dict[str, Any]],
                   dialogs_by_account: Dict[str, List[Dict[str, Any]]]
                   ) -> List[Dict[str, Any]]:
    """Build canonical users + chats, deduped by Telegram id."""
    entities: Dict[str, Dict[str, Any]] = {}

    for raw in raw_rows:
        account_id = str(raw.get("account_id") or "")
        user_id = raw.get("user_id")
        entity_id = f"user:{user_id}" if user_id else f"phone:{account_id}"
        name = " ".join(
            part for part in (raw.get("first_name"), raw.get("last_name")) if part
        ).strip() or None
        entities[entity_id] = EntityRecord.model_validate({
            "entity_id": entity_id,
            "entity_type": "user",
            "user_id": int(user_id) if user_id else None,
            "username": raw.get("username"),
            "name": name,
            "phone": raw.get("phone") or raw.get("account_id"),
            "seen_in": [account_id] if account_id else [],
            "first_seen": raw.get("scraped_at"),
            "last_seen": raw.get("scraped_at"),
            "metadata": {
                "premium": bool(raw.get("premium")),
                "phone_country": raw.get("phone_country"),
                "niche_tags": raw.get("niche_tags", []),
                "spambot_status": raw.get("spambot_status"),
            },
        }).model_dump()

    for account_id, dialogs in (dialogs_by_account or {}).items():
        for dialog in dialogs or []:
            chat_id = dialog.get("chat_id")
            if chat_id is None:
                continue
            if str(dialog.get("type") or "").lower() not in ("group", "channel"):
                continue
            entity_id = f"chat:{chat_id}"
            existing = entities.get(entity_id)
            seen = set(existing["seen_in"]) if existing else set()
            if account_id:
                seen.add(str(account_id))
            record = {
                "entity_id": entity_id,
                "entity_type": _entity_type(dialog.get("type")),
                "chat_id": int(chat_id),
                "username": dialog.get("username"),
                "title": dialog.get("title"),
                "name": dialog.get("title"),
                "seen_in": sorted(seen),
                "first_seen": (existing or {}).get("first_seen") or dialog.get("date"),
                "last_seen": dialog.get("date") or (existing or {}).get("last_seen"),
                "metadata": {
                    "participants_count": int(dialog.get("participants_count") or 0),
                    "creator": bool(dialog.get("creator")),
                    "admin": bool(dialog.get("admin")),
                    "megagroup": bool(dialog.get("megagroup")),
                    "broadcast": bool(dialog.get("broadcast")),
                },
            }
            entities[entity_id] = EntityRecord.model_validate(record).model_dump()

    return [entities[key] for key in sorted(entities)]


def build_overlap(entities: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Chats that appear in two or more audited accounts."""
    rows = []
    for entity in entities:
        if entity["entity_type"] == "user":
            continue
        accounts = entity.get("seen_in") or []
        if len(accounts) < 2:
            continue
        rows.append({
            "entity_id": entity["entity_id"],
            "chat_id": entity.get("chat_id"),
            "title": entity.get("title"),
            "type": entity["entity_type"],
            "accounts": accounts,
            "account_count": len(accounts),
            "participants_count": (entity.get("metadata") or {}).get("participants_count", 0),
        })
    rows.sort(key=lambda row: (-row["account_count"], str(row.get("title") or "")))
    return rows


def load_dialogs(store: AuditStore) -> Dict[str, List[Dict[str, Any]]]:
    rows: Dict[str, List[Dict[str, Any]]] = {}
    for path in sorted(store.path("dialogs").glob("*.jsonl")):
        rows[path.stem] = read_jsonl(path)
    return rows


def summarize(entities: List[Dict[str, Any]], overlap: List[Dict[str, Any]]) -> Dict[str, int]:
    return {
        "entities": len(entities),
        "users": sum(1 for row in entities if row["entity_type"] == "user"),
        "groups": sum(1 for row in entities if row["entity_type"] == "group"),
        "channels": sum(1 for row in entities if row["entity_type"] == "channel"),
        "overlap_chats": len(overlap),
        "shared_accounts": sum(row["account_count"] for row in overlap),
    }


async def run_phase(db: Any = None, *, store: Optional[AuditStore] = None
                    ) -> Dict[str, Any]:
    store = store or AuditStore(db)
    registry = store.load_sessions()
    raw_rows = store.load_raw()
    dialogs = load_dialogs(store)

    entities = build_entities(registry, raw_rows, dialogs)
    overlap = build_overlap(entities)
    store.write_entities(entities)
    write_json_atomic(store.path("overlap.json"), overlap)

    stats = summarize(entities, overlap)
    store.upsert_run({
        "run_id": f"p6-{int(datetime.now(timezone.utc).timestamp())}",
        "phase": "p6_entities",
        "status": "done",
        "counts": stats,
    })
    return {"stats": stats, "entities": entities, "overlap": overlap}


def verify(store: AuditStore) -> List[str]:
    problems: List[str] = []
    entities_path = store.path("entities.json")
    overlap_path = store.path("overlap.json")
    if not entities_path.exists():
        return ["entities.json: missing"]
    if not overlap_path.exists():
        return ["overlap.json: missing"]
    import json
    entities = json.loads(entities_path.read_text(encoding="utf-8"))
    ids = [row.get("entity_id") for row in entities]
    if len(ids) != len(set(ids)):
        problems.append("entities.json: duplicate entity_id")
    if any(not row.get("seen_in") for row in entities):
        problems.append("entities.json: entity without seen_in")
    return problems


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Audit phase 6 — entities/overlap")
    parser.parse_args(argv)
    result = run(run_phase())
    stats = result["stats"]
    store = AuditStore()
    problems = verify(store)
    if problems:
        print("P6 FAIL")
        for problem in problems:
            print(f"  - {problem}")
        return 1
    print(
        f"P6 PASS — {stats['entities']} entities "
        f"({stats['users']} users, {stats['groups']} groups, "
        f"{stats['channels']} channels), {stats['overlap_chats']} shared chats"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
