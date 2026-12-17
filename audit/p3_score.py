"""Phase 3 — deterministic account scoring.

No LLM, no randomness, no clock: the score depends only on the phase-2 record.
``now`` is the record's own ``scraped_at`` so replaying the same file always
produces the same score.

Category caps (total 100)::

    HEALTH   25
    AUDIENCE 25
    CONTROL  25
    DATA     15
    ASSET    10

Buckets: A >= 70, B >= 45, C >= 25, D < 25.  An account with no collected
record is exported as *unscored* (``bucket=null``, ``status=needs_rescrape``)
instead of being guessed at.

Run::

    python -m audit.p3_score
"""

from __future__ import annotations

import argparse
import sys
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

from . import config
from .models import ScoreRecord
from .runtime import run
from .store import AuditStore

BUCKET_A = 70
BUCKET_B = 45
BUCKET_C = 25


def _tier(value: Any, thresholds: List[Tuple[float, int]]) -> int:
    """First threshold that ``value`` reaches wins (thresholds high -> low)."""
    try:
        number = float(value or 0)
    except (TypeError, ValueError):
        return 0
    for minimum, points in thresholds:
        if number >= minimum:
            return points
    return 0


def _parse(value: Any) -> Optional[datetime]:
    from .telegram import parse_datetime
    return parse_datetime(value)


def _restriction_active(raw: Dict[str, Any], now: datetime) -> bool:
    if str(raw.get("spambot_status") or "") != "limited":
        return False
    until = raw.get("restricted_until")
    parsed = _parse(until)
    if parsed is None:
        # A human phrase we could not parse still means "restricted now".
        return bool(str(until or "").strip())
    return parsed > now


def _health(raw: Dict[str, Any], now: datetime, reasons: List[str]) -> int:
    points = 0
    if raw.get("session_valid"):
        points += 6
        reasons.append("+6 session valid")
    status = str(raw.get("spambot_status") or "unknown")
    if status == "free":
        points += 8
        reasons.append("+8 spambot free")
    if raw.get("has_2fa"):
        points += 4
        reasons.append("+4 2FA enabled")
    age_points = _tier(raw.get("account_age_days"), [(365, 4), (90, 2)])
    if age_points:
        points += age_points
        reasons.append(f"+{age_points} account age")
    if raw.get("premium"):
        points += 3
        reasons.append("+3 premium")
    return min(points, 25)


def _audience(raw: Dict[str, Any], reasons: List[str]) -> int:
    points = 0
    contacts = _tier(raw.get("contacts_total"), [(100, 8), (20, 5), (1, 2)])
    if contacts:
        points += contacts
        reasons.append(f"+{contacts} contacts")
    dialogs = _tier(raw.get("dialogs_total"), [(50, 6), (10, 3), (1, 1)])
    if dialogs:
        points += dialogs
        reasons.append(f"+{dialogs} dialogs")
    reach = _tier(raw.get("total_reach"), [(1000, 6), (100, 3), (1, 1)])
    if reach:
        points += reach
        reasons.append(f"+{reach} admin reach")
    communities = int(raw.get("groups_total") or 0) + int(raw.get("channels_total") or 0)
    community_points = _tier(communities, [(5, 5), (2, 3), (1, 1)])
    if community_points:
        points += community_points
        reasons.append(f"+{community_points} groups/channels")
    return min(points, 25)


def _control(raw: Dict[str, Any], reasons: List[str]) -> int:
    points = 0
    if int(raw.get("owned_channels") or 0) >= 1:
        points += 8
        reasons.append("+8 owns channel")
    if int(raw.get("owned_groups") or 0) >= 1:
        points += 6
        reasons.append("+6 owns group")
    if int(raw.get("admin_in_channels") or 0) >= 1:
        points += 5
        reasons.append("+5 channel admin")
    if int(raw.get("admin_in_groups") or 0) >= 1:
        points += 4
        reasons.append("+4 group admin")
    if raw.get("bot_tokens_present"):
        points += 2
        reasons.append("+2 BotFather history")
    return min(points, 25)


def _data(raw: Dict[str, Any], reasons: List[str]) -> int:
    points = 0
    messages = _tier(raw.get("messages_total"), [(1000, 5), (100, 3), (1, 1)])
    if messages:
        points += messages
        reasons.append(f"+{messages} message volume")
    media = _tier(raw.get("media_total"), [(50, 3), (10, 2), (1, 1)])
    if media:
        points += media
        reasons.append(f"+{media} media volume")
    saved = _tier(raw.get("saved_messages_items"), [(50, 3), (10, 2), (1, 1)])
    if saved:
        points += saved
        reasons.append(f"+{saved} saved messages")
    if str(raw.get("bio") or "").strip():
        points += 2
        reasons.append("+2 bio")
    if raw.get("has_profile_photo"):
        points += 2
        reasons.append("+2 profile photo")
    return min(points, 15)


def _asset(raw: Dict[str, Any], reasons: List[str]) -> int:
    points = 0
    quality = int(raw.get("username_quality") or 0)
    if quality:
        gained = min(3, quality)
        points += gained
        reasons.append(f"+{gained} username quality")
    if raw.get("premium"):
        points += 2
        reasons.append("+2 premium asset")
    if raw.get("phone_country"):
        points += 1
        reasons.append("+1 phone country")
    if int(raw.get("account_age_days") or 0) >= 365:
        points += 2
        reasons.append("+2 aged asset")
    if int(raw.get("pii_docs") or 0) >= 1:
        points += 2
        reasons.append("+2 saved PII docs")
    return min(points, 10)


def score_account(raw: Dict[str, Any]) -> Dict[str, Any]:
    """Score one collected record.  Pure and deterministic."""
    now = _parse(raw.get("scraped_at")) or datetime(1970, 1, 1, tzinfo=timezone.utc)
    account_id = str(raw.get("account_id") or "")

    reasons: List[str] = []
    penalties: List[str] = []
    overrides: List[str] = []

    categories = {
        "HEALTH": _health(raw, now, reasons),
        "AUDIENCE": _audience(raw, reasons),
        "CONTROL": _control(raw, reasons),
        "DATA": _data(raw, reasons),
        "ASSET": _asset(raw, reasons),
    }
    score = sum(categories.values())

    status = str(raw.get("spambot_status") or "unknown")
    if status == "limited":
        score -= 15
        penalties.append("-15 spambot limited")
    if _restriction_active(raw, now):
        score -= 10
        penalties.append("-10 restriction active")
    if not raw.get("session_valid", True):
        score -= 20
        penalties.append("-20 invalid session")
    last_days = raw.get("last_online_days")
    if last_days is not None and int(last_days) > 90:
        score -= 5
        penalties.append("-5 inactive >90d")
    if float(raw.get("data_completeness") or 0) < config.COMPLETENESS_MIN:
        score -= 6
        penalties.append(f"-6 completeness <{config.COMPLETENESS_MIN}%")

    score = max(0, min(100, int(round(score))))

    if score >= BUCKET_A:
        bucket = "A"
    elif score >= BUCKET_B:
        bucket = "B"
    elif score >= BUCKET_C:
        bucket = "C"
    else:
        bucket = "D"

    # Hard overrides -----------------------------------------------------
    if not raw.get("session_valid", True):
        if bucket != "D":
            overrides.append("invalid session -> D")
        bucket = "D"
        score = min(score, BUCKET_C - 1)
    elif int(raw.get("owned_channels") or 0) >= 1 and bucket in ("C", "D"):
        overrides.append("owns channel -> minimum B")
        bucket = "B"
        score = max(score, BUCKET_B)

    # Keep the best reasons, stable order for replayability.
    reasons = sorted(reasons, key=lambda item: (-int(item.split()[0][1:]), item))[:8]

    record = {
        "account_id": account_id,
        "score": score,
        "bucket": bucket,
        "category_scores": categories,
        "reasons": reasons,
        "penalties": penalties,
        "overrides": overrides,
        "data_completeness": float(raw.get("data_completeness") or 0),
        "status": "scored",
    }
    return ScoreRecord.model_validate(record).model_dump()


def unscored_record(account_id: str) -> Dict[str, Any]:
    """A registry account that has no phase-2 record yet."""
    return ScoreRecord.model_validate({
        "account_id": account_id,
        "score": 0,
        "bucket": None,
        "category_scores": {},
        "reasons": ["not collected yet"],
        "penalties": [],
        "overrides": [],
        "data_completeness": 0.0,
        "status": "needs_rescrape",
    }).model_dump()


def score_all(registry: List[Dict[str, Any]], raw_rows: List[Dict[str, Any]]
              ) -> List[Dict[str, Any]]:
    """Score every collected account and mark the rest unscored."""
    by_id = {str(row["account_id"]): row for row in raw_rows}
    order: List[str] = [str(row["account_id"]) for row in registry]
    for account_id in by_id:
        if account_id not in order:
            order.append(account_id)

    scored: List[Dict[str, Any]] = []
    for account_id in order:
        raw = by_id.get(account_id)
        scored.append(score_account(raw) if raw else unscored_record(account_id))
    scored.sort(key=lambda row: (
        row["bucket"] is None,
        -(row["score"] or 0),
        row["account_id"],
    ))
    return scored


async def run_phase(db: Any = None, *, store: Optional[AuditStore] = None
                    ) -> Dict[str, Any]:
    store = store or AuditStore(db)
    registry = store.load_sessions()
    raw_rows = store.load_raw()
    rows = score_all(registry, raw_rows)
    store.write_scores(rows)

    counts = {
        "total": len(rows),
        "A": sum(1 for row in rows if row["bucket"] == "A"),
        "B": sum(1 for row in rows if row["bucket"] == "B"),
        "C": sum(1 for row in rows if row["bucket"] == "C"),
        "D": sum(1 for row in rows if row["bucket"] == "D"),
        "unscored": sum(1 for row in rows if row["bucket"] is None),
    }
    store.upsert_run({
        "run_id": f"p3-{int(datetime.now(timezone.utc).timestamp())}",
        "phase": "p3_score",
        "status": "done",
        "counts": counts,
    })
    return {"stats": counts, "rows": rows, "path": str(store.scores_path)}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Audit phase 3 — scoring")
    parser.parse_args(argv)
    result = run(run_phase())
    stats = result["stats"]
    print(
        f"P3 PASS — {stats['total']} scored "
        f"(A={stats['A']} B={stats['B']} C={stats['C']} D={stats['D']} "
        f"unscored={stats['unscored']}) -> {result['path']}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
