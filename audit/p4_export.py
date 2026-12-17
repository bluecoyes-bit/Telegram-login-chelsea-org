"""Phase 4 — export the audit result.

Writes four bucket CSVs plus the unscored CSV and a manifest::

    audit_data/bucket_A.csv
    audit_data/bucket_B.csv
    audit_data/bucket_C.csv
    audit_data/bucket_D.csv
    audit_data/bucket_unscored.csv
    audit_data/export_manifest.json

Phones and account details are exported raw — nothing is hashed or masked.

Run::

    python -m audit.p4_export
"""

from __future__ import annotations

import argparse
import csv
import json
import sys
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from .runtime import run
from .store import AuditStore, write_csv_atomic, write_json_atomic

COLUMNS: List[str] = [
    "account_id", "phone", "score", "bucket", "status", "data_completeness",
    "spambot_status", "restricted_until", "user_id", "username",
    "first_name", "last_name", "phone_country", "account_age_days",
    "last_online", "last_online_days", "premium", "has_2fa",
    "has_profile_photo", "bio", "bio_link", "contacts_total",
    "contacts_with_username", "mutual_contacts", "dialogs_total",
    "groups_total", "channels_total", "bots_total", "saved_messages_items",
    "owned_groups", "owned_channels", "admin_in_groups", "admin_in_channels",
    "admin_rights_flags", "largest_group_size", "total_reach",
    "messages_total", "messages_outgoing", "media_total", "media_photo",
    "media_video", "media_doc", "media_voice", "pii_hits", "pii_docs",
    "bot_tokens_present", "username_quality", "niche_tags", "reasons",
    "penalties", "overrides", "collection_errors", "scraped_at",
]

BUCKET_FILES = {
    "A": "bucket_A.csv",
    "B": "bucket_B.csv",
    "C": "bucket_C.csv",
    "D": "bucket_D.csv",
    "unscored": "bucket_unscored.csv",
}


def _flat(value: Any) -> Any:
    if isinstance(value, (list, tuple, dict)):
        return json.dumps(value, ensure_ascii=False, sort_keys=True)
    if isinstance(value, bool):
        return "true" if value else "false"
    if value is None:
        return ""
    return value


def merge_row(registry: Dict[str, Any], raw: Dict[str, Any],
              score: Dict[str, Any]) -> Dict[str, Any]:
    row: Dict[str, Any] = {}
    row.update(registry or {})
    row.update(raw or {})
    row["score"] = score.get("score", 0)
    row["bucket"] = score.get("bucket")
    row["status"] = score.get("status") or "scored"
    row["reasons"] = score.get("reasons", [])
    row["penalties"] = score.get("penalties", [])
    row["overrides"] = score.get("overrides", [])
    row["data_completeness"] = score.get("data_completeness", 0)
    row["bio_link"] = row.get("has_bio_link", False)
    if not row.get("phone"):
        row["phone"] = registry.get("phone") or row.get("account_id")
    return {column: _flat(row.get(column)) for column in COLUMNS}


def build_export(registry: List[Dict[str, Any]], raw_rows: List[Dict[str, Any]],
                 scores: List[Dict[str, Any]]) -> Dict[str, List[Dict[str, Any]]]:
    """Group merged rows by bucket (``unscored`` when ``bucket`` is null)."""
    registry_by_id = {str(row["account_id"]): row for row in registry}
    raw_by_id = {str(row["account_id"]): row for row in raw_rows}
    buckets: Dict[str, List[Dict[str, Any]]] = {key: [] for key in BUCKET_FILES}
    for score in scores:
        account_id = str(score.get("account_id") or "")
        merged = merge_row(
            registry_by_id.get(account_id, {}),
            raw_by_id.get(account_id, {}),
            score,
        )
        key = score.get("bucket") or "unscored"
        buckets.setdefault(key, []).append(merged)
    return buckets


async def run_phase(db: Any = None, *, store: Optional[AuditStore] = None
                    ) -> Dict[str, Any]:
    store = store or AuditStore(db)
    registry = store.load_sessions()
    raw_rows = store.load_raw()
    scores = store.load_scores()
    if not scores:
        from .p3_score import run_phase as run_score
        scores = (await run_score(db, store=store))["rows"]

    buckets = build_export(registry, raw_rows, scores)

    counts: Dict[str, int] = {}
    for key, filename in BUCKET_FILES.items():
        rows = buckets.get(key, [])
        write_csv_atomic(store.path(filename), rows, COLUMNS)
        counts[key] = len(rows)

    completeness = [
        float(row.get("data_completeness") or 0)
        for row in raw_rows
    ]
    manifest = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "schema_version": 1,
        "files": {
            filename: {
                "rows": counts[key],
                "columns": COLUMNS,
            }
            for key, filename in BUCKET_FILES.items()
        },
        "counts": counts,
        "totals": {
            "registry": len(registry),
            "collected": len(raw_rows),
            "scored": sum(1 for row in scores if row.get("bucket")),
            "unscored": sum(1 for row in scores if not row.get("bucket")),
        },
        "data_completeness": {
            "average": round(sum(completeness) / len(completeness), 2) if completeness else 0.0,
            "min": round(min(completeness), 2) if completeness else 0.0,
            "max": round(max(completeness), 2) if completeness else 0.0,
        },
    }
    write_json_atomic(store.path("export_manifest.json"), manifest)
    store.upsert_run({
        "run_id": f"p4-{int(datetime.now(timezone.utc).timestamp())}",
        "phase": "p4_export",
        "status": "done",
        "counts": counts,
    })
    return {"stats": counts, "manifest": manifest, "path": str(store.path("export_manifest.json"))}


def verify(store: AuditStore, expected: Dict[str, int]) -> List[str]:
    """Confirm every CSV exists and has the expected row count."""
    problems: List[str] = []
    for key, filename in BUCKET_FILES.items():
        path = store.path(filename)
        if not path.exists():
            problems.append(f"{filename}: missing")
            continue
        with path.open("r", encoding="utf-8", newline="") as handle:
            rows = sum(1 for _ in csv.DictReader(handle))
        if rows != expected.get(key, 0):
            problems.append(f"{filename}: {rows} rows, expected {expected.get(key, 0)}")
    return problems


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Audit phase 4 — export")
    parser.parse_args(argv)
    result = run(run_phase())
    store = AuditStore()
    problems = verify(store, result["stats"])
    if problems:
        print("P4 FAIL")
        for problem in problems:
            print(f"  - {problem}")
        return 1
    counts = result["stats"]
    print(
        f"P4 PASS — A={counts['A']} B={counts['B']} C={counts['C']} "
        f"D={counts['D']} unscored={counts['unscored']} -> {result['path']}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
