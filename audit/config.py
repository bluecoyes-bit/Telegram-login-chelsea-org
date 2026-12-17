"""Environment-driven settings for the audit pipeline.

Defaults are deliberately conservative:

* SpamBot probing is off (use the last known DB state instead).
* Media downloads are off (metadata only).
* PII content is not persisted (counts only).
* The scheduler is off (manual CLI/API runs first).

Set the ``AUDIT_*`` variables in ``.env`` to change them.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import List, Tuple

BASE_DIR = Path(__file__).resolve().parents[1]


def _env_bool(key: str, default: bool) -> bool:
    raw = os.environ.get(key)
    if raw is None:
        return default
    return raw.strip().lower() in ("1", "true", "yes", "y", "on")


def _env_int(key: str, default: int, minimum: int | None = None,
             maximum: int | None = None) -> int:
    raw = os.environ.get(key)
    if raw is None or not raw.strip():
        value = default
    else:
        try:
            value = int(raw.strip())
        except (TypeError, ValueError):
            value = default
    if minimum is not None:
        value = max(minimum, value)
    if maximum is not None:
        value = min(maximum, value)
    return value


def _env_float(key: str, default: float, minimum: float | None = None,
               maximum: float | None = None) -> float:
    raw = os.environ.get(key)
    if raw is None or not raw.strip():
        value = default
    else:
        try:
            value = float(raw.strip())
        except (TypeError, ValueError):
            value = default
    if minimum is not None:
        value = max(minimum, value)
    if maximum is not None:
        value = min(maximum, value)
    return value


def _env_interval(key: str, default: Tuple[int, int]) -> Tuple[int, int]:
    raw = os.environ.get(key)
    if not raw:
        return default
    parts = [p.strip() for p in raw.split(",") if p.strip()]
    if len(parts) != 2:
        return default
    try:
        low, high = int(parts[0]), int(parts[1])
    except (TypeError, ValueError):
        return default
    return (min(low, high), max(low, high))


DATA_DIR = Path(os.environ.get("AUDIT_DATA_DIR") or (BASE_DIR / "audit_data"))
SCHEMA_DIR = BASE_DIR / "schema"

# Store: Mongo is canonical when reachable; the JSONL/CSV mirror is always
# written so every phase has an inspectable contract file.
MONGO_ENABLED = _env_bool("AUDIT_MONGO_ENABLED", True)

# Telegram behaviour
SPAMBOT_ENABLED = _env_bool("AUDIT_SPAMBOT_ENABLED", False)
MEDIA_DOWNLOAD = _env_bool("AUDIT_MEDIA_DOWNLOAD", False)
STORE_PII = _env_bool("AUDIT_STORE_PII", False)
# When a managed group has no public username and no existing exported invite,
# create/export one from the admin settings. This is the only other optional
# write in the package and is off by default.
EXPORT_INVITES = _env_bool("AUDIT_EXPORT_INVITES", False)

# Collection bounds (read-only, one account per run)
CONNECT_TIMEOUT = _env_float("AUDIT_CONNECT_TIMEOUT", 30.0, 5.0, 120.0)
MAX_ACCOUNTS_PER_RUN = _env_int("AUDIT_MAX_ACCOUNTS_PER_RUN", 1, 1, 50)
ACCOUNT_INTERVAL = _env_interval("AUDIT_ACCOUNT_INTERVAL", (20, 45))
DIALOG_INTERVAL = _env_interval("AUDIT_DIALOG_INTERVAL", (1, 2))
MESSAGE_SAMPLE = _env_int("AUDIT_MESSAGE_SAMPLE", 100, 10, 500)
MESSAGE_SAMPLE_DIALOGS = _env_int("AUDIT_MESSAGE_SAMPLE_DIALOGS", 50, 1, 200)
MAX_DIALOGS = _env_int("AUDIT_MAX_DIALOGS", 200, 10, 1000)
SAVED_SCAN_LIMIT = _env_int("AUDIT_SAVED_SCAN_LIMIT", 500, 10, 5000)
MEDIA_CONCURRENCY = _env_int("AUDIT_MEDIA_CONCURRENCY", 3, 1, 10)

# Scoring
COMPLETENESS_MIN = _env_int("AUDIT_COMPLETENESS_MIN", 40, 0, 100)
FLOOD_RETRIES = _env_int("AUDIT_FLOOD_RETRIES", 1, 0, 3)

# Operations (default off — manual CLI/API runs first)
SCHEDULER_ENABLED = _env_bool("AUDIT_SCHEDULER_ENABLED", False)
SCHEDULER_INTERVAL_MIN = _env_int("AUDIT_SCHEDULER_INTERVAL_MIN", 30, 5, 1440)

PII_KEYWORDS: List[str] = [
    "aadhaar", "pan", "salary", "passbook", "marksheet",
    "agreement", "policy", "bank", "kyc",
]


def pii_keywords() -> List[str]:
    raw = os.environ.get("AUDIT_PII_KEYWORDS")
    if not raw:
        return list(PII_KEYWORDS)
    return [part.strip().lower() for part in raw.split(",") if part.strip()]


def data_dir() -> Path:
    """Return the current data directory (creates it lazily)."""
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    return DATA_DIR


def paths() -> dict:
    root = data_dir()
    return {
        "root": root,
        "sessions": root / "sessions.json",
        "raw": root / "accounts_raw.jsonl",
        "scores": root / "scores.jsonl",
        "bucket_a": root / "bucket_A.csv",
        "bucket_b": root / "bucket_B.csv",
        "bucket_c": root / "bucket_C.csv",
        "bucket_d": root / "bucket_D.csv",
        "bucket_unscored": root / "bucket_unscored.csv",
        "manifest": root / "export_manifest.json",
        "contacts": root / "contacts",
        "dialogs": root / "dialogs",
        "messages": root / "messages",
        "media": root / "media",
        "saved": root / "saved",
        "checkpoints": root / "checkpoints",
        "logs": root / "logs",
        "entities": root / "entities.json",
        "overlap": root / "overlap.json",
    }
