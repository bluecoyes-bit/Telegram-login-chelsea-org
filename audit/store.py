"""File + Mongo persistence for the audit pipeline.

Files are the phase contract (JSONL/CSV).  Mongo is the canonical query store
when a database handle is supplied.  Mongo failures never break a phase: the
file mirror is written first and the Mongo error is logged.
"""

from __future__ import annotations

import csv
import json
import logging
import os
import time
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Sequence

from . import config
from .models import AccountRaw, ScoreRecord, SessionRecord

logger = logging.getLogger("AuditStore")


# ---------------------------------------------------------------------------
# Low-level file helpers
# ---------------------------------------------------------------------------

class FileLock:
    """Small cross-platform exclusive lock based on ``O_CREAT|O_EXCL``."""

    def __init__(self, path: Path, timeout: float = 10.0, stale_after: float = 3600.0):
        self.path = Path(path)
        self.timeout = timeout
        self.stale_after = stale_after
        self.fd: Optional[int] = None

    def __enter__(self) -> "FileLock":
        deadline = time.time() + self.timeout
        while True:
            try:
                self.fd = os.open(self.path, os.O_CREAT | os.O_EXCL | os.O_RDWR)
                os.write(self.fd, str(os.getpid()).encode("ascii"))
                return self
            except FileExistsError:
                try:
                    age = time.time() - self.path.stat().st_mtime
                except OSError:
                    age = 0.0
                if age > self.stale_after:
                    try:
                        self.path.unlink()
                    except OSError:
                        pass
                    continue
                if time.time() >= deadline:
                    raise TimeoutError(f"Timed out waiting for lock {self.path}")
                time.sleep(0.05)

    def __exit__(self, exc_type, exc, tb) -> None:
        if self.fd is not None:
            try:
                os.close(self.fd)
            except OSError:
                pass
            self.fd = None
        try:
            self.path.unlink()
        except OSError:
            pass


def append_jsonl(path: Path, record: Dict[str, Any], *, lock: bool = True) -> None:
    """Append exactly one JSON line, fsync'd, with an optional file lock."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    line = json.dumps(record, ensure_ascii=False, sort_keys=True)
    lock_path = path.with_name(path.name + ".lock")
    ctx = FileLock(lock_path) if lock else _null_context()
    with ctx:
        with path.open("a", encoding="utf-8") as handle:
            handle.write(line + "\n")
            handle.flush()
            os.fsync(handle.fileno())


def read_jsonl(path: Path, *, strict: bool = True) -> List[Dict[str, Any]]:
    path = Path(path)
    if not path.exists():
        return []
    rows: List[Dict[str, Any]] = []
    with path.open("r", encoding="utf-8") as handle:
        for lineno, line in enumerate(handle, 1):
            line = line.strip()
            if not line:
                continue
            try:
                rows.append(json.loads(line))
            except json.JSONDecodeError as exc:
                if strict:
                    raise ValueError(f"{path}:{lineno}: invalid JSON: {exc}") from exc
                logger.warning("Skipping invalid JSON at %s:%s (%s)", path, lineno, exc)
    return rows


def write_jsonl_atomic(path: Path, records: Iterable[Dict[str, Any]]) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f"{path.name}.tmp.{os.getpid()}")
    with tmp.open("w", encoding="utf-8") as handle:
        for record in records:
            handle.write(json.dumps(record, ensure_ascii=False, sort_keys=True) + "\n")
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(tmp, path)


def read_json(path: Path, default: Any = None) -> Any:
    path = Path(path)
    if not path.exists():
        return default
    with path.open("r", encoding="utf-8") as handle:
        return json.load(handle)


def write_json_atomic(path: Path, payload: Any) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f"{path.name}.tmp.{os.getpid()}")
    with tmp.open("w", encoding="utf-8") as handle:
        json.dump(payload, handle, ensure_ascii=False, indent=2, sort_keys=True)
        handle.write("\n")
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(tmp, path)


def write_csv_atomic(path: Path, rows: Iterable[Dict[str, Any]],
                     columns: Sequence[str]) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f"{path.name}.tmp.{os.getpid()}")
    with tmp.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(
            handle, fieldnames=list(columns), extrasaction="ignore",
            lineterminator="\n",
        )
        writer.writeheader()
        for row in rows:
            writer.writerow({column: row.get(column, "") for column in columns})
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(tmp, path)


def existing_ids(path: Path, key: str = "account_id") -> set:
    return {str(row.get(key)) for row in read_jsonl(path) if row.get(key) is not None}


class _null_context:
    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


# ---------------------------------------------------------------------------
# Mongo (new audit_* collections; existing collections are untouched)
# ---------------------------------------------------------------------------

class MongoAuditStore:
    COLLECTIONS = {
        "sessions": "audit_sessions",
        "accounts": "audit_accounts",
        "scores": "audit_scores",
        "entities": "audit_entities",
        "jobs": "audit_jobs",
        "runs": "audit_runs",
        "media": "audit_media",
    }

    def __init__(self, db: Any):
        self.db = db
        self.src = getattr(db, "src_db", None) if db is not None else None
        self.available = self.src is not None
        self._indexed = False

    def ensure_indexes(self) -> None:
        if not self.available or self._indexed:
            return
        try:
            self.src[self.COLLECTIONS["sessions"]].create_index("account_id", unique=True)
            self.src[self.COLLECTIONS["accounts"]].create_index("account_id", unique=True)
            self.src[self.COLLECTIONS["scores"]].create_index("account_id", unique=True)
            self.src[self.COLLECTIONS["scores"]].create_index([("bucket", 1), ("score", -1)])
            self.src[self.COLLECTIONS["scores"]].create_index("spambot_status")
            self.src[self.COLLECTIONS["scores"]].create_index("niche_tags")
            self.src[self.COLLECTIONS["entities"]].create_index("entity_id", unique=True)
            self.src[self.COLLECTIONS["entities"]].create_index("seen_in")
            self.src[self.COLLECTIONS["jobs"]].create_index("job_id", unique=True)
            self.src[self.COLLECTIONS["runs"]].create_index("run_id", unique=True)
            self.src[self.COLLECTIONS["media"]].create_index(
                [("account_id", 1), ("chat_id", 1), ("message_id", 1)], unique=True,
            )
            self._indexed = True
        except Exception as exc:  # pragma: no cover - depends on Mongo
            logger.warning("Mongo audit index creation failed: %s", exc)

    def _upsert(self, name: str, key: str, doc: Dict[str, Any]) -> bool:
        if not self.available:
            return False
        try:
            self.ensure_indexes()
            self.src[self.COLLECTIONS[name]].update_one(
                {key: doc[key]}, {"$set": doc}, upsert=True,
            )
            return True
        except Exception as exc:  # pragma: no cover - depends on Mongo
            logger.warning("Mongo audit upsert failed (%s): %s", name, exc)
            return False

    def upsert_session(self, doc: Dict[str, Any]) -> bool:
        return self._upsert("sessions", "account_id", doc)

    def upsert_account(self, doc: Dict[str, Any]) -> bool:
        return self._upsert("accounts", "account_id", doc)

    def upsert_score(self, doc: Dict[str, Any]) -> bool:
        return self._upsert("scores", "account_id", doc)

    def upsert_entity(self, doc: Dict[str, Any]) -> bool:
        return self._upsert("entities", "entity_id", doc)

    def upsert_job(self, doc: Dict[str, Any]) -> bool:
        return self._upsert("jobs", "job_id", doc)

    def upsert_run(self, doc: Dict[str, Any]) -> bool:
        return self._upsert("runs", "run_id", doc)

    def upsert_media(self, doc: Dict[str, Any]) -> bool:
        """Upsert one media metadata row (unique per account/chat/message)."""
        if not self.available:
            return False
        try:
            self.ensure_indexes()
            self.src[self.COLLECTIONS["media"]].update_one(
                {
                    "account_id": doc["account_id"],
                    "chat_id": doc["chat_id"],
                    "message_id": doc["message_id"],
                },
                {"$set": doc}, upsert=True,
            )
            return True
        except Exception as exc:  # pragma: no cover - depends on Mongo
            logger.warning("Mongo audit media upsert failed: %s", exc)
            return False

    # ── Read helpers used by the UI ─────────────────────────────────────
    def list_scores(self, *, bucket: Optional[str] = None,
                    min_score: Optional[int] = None, q: Optional[str] = None,
                    limit: int = 50, offset: int = 0) -> List[Dict[str, Any]]:
        if not self.available:
            return []
        query: Dict[str, Any] = {}
        if bucket:
            query["bucket"] = bucket
        if min_score is not None:
            query["score"] = {"$gte": int(min_score)}
        if q:
            # account_id is the phone; username/top reason live in the score
            query["$or"] = [
                {"account_id": {"$regex": q, "$options": "i"}},
                {"reasons.0": {"$regex": q, "$options": "i"}},
            ]
        try:
            cursor = (
                self.src[self.COLLECTIONS["scores"]]
                .find(query, {"_id": 0})
                .sort([("score", -1), ("account_id", 1)])
                .skip(max(0, int(offset)))
                .limit(max(1, int(limit)))
            )
            return list(cursor)
        except Exception as exc:  # pragma: no cover
            logger.warning("Mongo audit list failed: %s", exc)
            return []

    def count_scores(self, *, bucket: Optional[str] = None) -> int:
        if not self.available:
            return 0
        query = {"bucket": bucket} if bucket else {}
        try:
            return int(self.src[self.COLLECTIONS["scores"]].count_documents(query))
        except Exception:  # pragma: no cover
            return 0

    def get_score(self, account_id: str) -> Optional[Dict[str, Any]]:
        if not self.available:
            return None
        try:
            return self.src[self.COLLECTIONS["scores"]].find_one(
                {"account_id": str(account_id)}, {"_id": 0},
            )
        except Exception:  # pragma: no cover
            return None

    def get_account(self, account_id: str) -> Optional[Dict[str, Any]]:
        if not self.available:
            return None
        try:
            return self.src[self.COLLECTIONS["accounts"]].find_one(
                {"account_id": str(account_id)}, {"_id": 0},
            )
        except Exception:  # pragma: no cover
            return None


# ---------------------------------------------------------------------------
# Facade used by every phase
# ---------------------------------------------------------------------------

class AuditStore:
    """Write the file contract first, then mirror to Mongo."""

    def __init__(self, db: Any = None, base_dir: Optional[Path] = None,
                 mongo_enabled: Optional[bool] = None):
        self.base_dir = Path(base_dir or config.DATA_DIR)
        enabled = config.MONGO_ENABLED if mongo_enabled is None else bool(mongo_enabled)
        self.mongo = MongoAuditStore(db) if (db is not None and enabled) else None
        self.ensure_dirs()

    # ── paths ───────────────────────────────────────────────────────────
    def ensure_dirs(self) -> None:
        for name in ("contacts", "dialogs", "messages", "media", "saved",
                     "checkpoints", "logs"):
            (self.base_dir / name).mkdir(parents=True, exist_ok=True)

    def path(self, name: str) -> Path:
        return self.base_dir / name

    @property
    def sessions_path(self) -> Path:
        return self.path("sessions.json")

    @property
    def raw_path(self) -> Path:
        return self.path("accounts_raw.jsonl")

    @property
    def scores_path(self) -> Path:
        return self.path("scores.jsonl")

    # ── sessions ────────────────────────────────────────────────────────
    def write_sessions(self, rows: Iterable[Dict[str, Any]]) -> None:
        records = [SessionRecord.model_validate(row).model_dump() for row in rows]
        write_json_atomic(self.sessions_path, records)
        if self.mongo:
            for record in records:
                self.mongo.upsert_session(record)

    def load_sessions(self) -> List[Dict[str, Any]]:
        payload = read_json(self.sessions_path, default=[])
        if isinstance(payload, dict):
            payload = payload.get("sessions", [])
        return list(payload or [])

    # ── raw ─────────────────────────────────────────────────────────────
    def append_raw(self, row: Dict[str, Any], *, replace: bool = False) -> bool:
        record = AccountRaw.model_validate(row).model_dump()
        account_id = record["account_id"]
        existing = self.raw_by_id()
        if account_id in existing:
            if not replace:
                logger.info("Skipping already-collected account %s", account_id)
                return False
            existing[account_id] = record
            write_jsonl_atomic(self.raw_path, existing.values())
        else:
            append_jsonl(self.raw_path, record)
        if self.mongo:
            self.mongo.upsert_account(record)
        return True

    def load_raw(self) -> List[Dict[str, Any]]:
        return read_jsonl(self.raw_path)

    def raw_by_id(self) -> Dict[str, Dict[str, Any]]:
        return {str(row["account_id"]): row for row in self.load_raw()}

    # ── scores ──────────────────────────────────────────────────────────
    def write_scores(self, rows: Iterable[Dict[str, Any]]) -> List[Dict[str, Any]]:
        records = [ScoreRecord.model_validate(row).model_dump() for row in rows]
        write_jsonl_atomic(self.scores_path, records)
        if self.mongo:
            for record in records:
                self.mongo.upsert_score(record)
        return records

    def load_scores(self) -> List[Dict[str, Any]]:
        return read_jsonl(self.scores_path)

    # ── entities ────────────────────────────────────────────────────────
    def write_entities(self, rows: Iterable[Dict[str, Any]]) -> None:
        write_json_atomic(self.path("entities.json"), list(rows))
        if self.mongo:
            for row in rows:
                self.mongo.upsert_entity(row)

    # ── jobs / runs ─────────────────────────────────────────────────────
    def upsert_job(self, row: Dict[str, Any]) -> None:
        if self.mongo:
            self.mongo.upsert_job(row)

    def upsert_run(self, row: Dict[str, Any]) -> None:
        if self.mongo:
            self.mongo.upsert_run(row)
