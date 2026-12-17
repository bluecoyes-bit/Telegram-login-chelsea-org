"""Audit web API — mounted into the existing FastAPI app.

Routes (all behind the console ``WEB_API_TOKEN``)::

    GET  /api/audit/summary
    GET  /api/audit/accounts?bucket=A&q=...&min_score=...&limit=50&offset=0
    GET  /api/audit/accounts/{account_id}
    POST /api/audit/run            {phase: p1|p2|p3|p4|p5|p6|all, limit, phone, replace, spambot}
    GET  /api/audit/status
    GET  /api/audit/export/{bucket}    (A, B, C, D, unscored)
    GET  /api/audit/export/manifest

Mongo ``audit_*`` collections are canonical; the ``audit_data`` files are the
fallback and the export surface.  Nothing here touches the existing
collections or the running engines.
"""

from __future__ import annotations

import asyncio
import json
import logging
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, Body, Depends, HTTPException, Query
from fastapi.responses import FileResponse, JSONResponse

from . import config
from .store import AuditStore

logger = logging.getLogger("AuditAPI")

UI_FIELDS: List[str] = [
    "account_id", "phone", "username", "first_name", "last_name", "user_id",
    "spambot_status", "restricted_until", "last_online", "last_online_days",
    "premium", "has_2fa", "has_profile_photo", "bio", "has_bio_link",
    "phone_country", "account_age_days", "account_age_source",
    "contacts_total", "contacts_with_username", "mutual_contacts",
    "dialogs_total", "groups_total", "channels_total", "bots_total",
    "owned_groups", "owned_channels", "admin_in_groups", "admin_in_channels",
    "admin_rights_flags", "largest_group_size", "total_reach",
    "messages_total", "messages_outgoing", "messages_sample_size",
    "messages_total_partial", "media_total", "media_photo", "media_video",
    "media_doc", "media_voice", "saved_messages_items", "pii_hits", "pii_docs",
    "bot_tokens_present", "number_owned_by_operator", "username_quality",
    "niche_tags", "scraped_at", "session_valid", "data_completeness",
]

PHASES = ("p1", "p2", "p3", "p4", "p5", "p6")


# ---------------------------------------------------------------------------
# Job state (one audit run at a time)
# ---------------------------------------------------------------------------

class AuditJobs:
    def __init__(self) -> None:
        self.current: Optional[Dict[str, Any]] = None
        self.history: List[Dict[str, Any]] = []
        self.lock = asyncio.Lock()

    def snapshot(self) -> Dict[str, Any]:
        if self.current is None:
            return {"status": "idle", "job_id": None}
        return dict(self.current)

    def _start(self, phases: List[str], params: Dict[str, Any]) -> Dict[str, Any]:
        job = {
            "job_id": f"audit-{uuid.uuid4().hex[:10]}",
            "status": "running",
            "phases": phases,
            "params": params,
            "started_at": datetime.now(timezone.utc).isoformat(),
            "finished_at": None,
            "results": {},
            "error": None,
            "progress": {
                "phase": None,
                "total": 0,
                "scanned": 0,
                "passed": 0,
                "failed": 0,
                "percent": 0,
            },
        }
        self.current = job
        return job

    def _progress(self, job: Dict[str, Any], **values: Any) -> None:
        if self.current is job:
            current = dict(job.get("progress") or {})
            current.update(values)
            total = int(current.get("total") or 0)
            scanned = int(current.get("scanned") or 0)
            current["percent"] = round(100 * scanned / total, 1) if total else 0
            job["progress"] = current

    def _finish(self, job: Dict[str, Any], error: Optional[str] = None) -> None:
        job["status"] = "error" if error else "done"
        job["error"] = error
        job["finished_at"] = datetime.now(timezone.utc).isoformat()
        self.history = ([job] + self.history)[:20]
        self.current = None


JOBS = AuditJobs()


def _merge(score: Dict[str, Any], account: Dict[str, Any]) -> Dict[str, Any]:
    row: Dict[str, Any] = {}
    for field in UI_FIELDS:
        if field in account:
            row[field] = account[field]
        elif field in score:
            row[field] = score[field]
    row["account_id"] = score.get("account_id") or account.get("account_id")
    row["score"] = score.get("score", 0)
    row["bucket"] = score.get("bucket")
    row["status"] = score.get("status") or "scored"
    row["reasons"] = score.get("reasons", [])
    row["penalties"] = score.get("penalties", [])
    row["overrides"] = score.get("overrides", [])
    row["category_scores"] = score.get("category_scores", {})
    # Fresh account data wins over a stale score snapshot. Without this, a
    # collection run leaves completeness stuck at the old (often 0%) value.
    try:
        fresh_completeness = float(account.get("data_completeness") or 0)
    except (TypeError, ValueError, OverflowError):
        fresh_completeness = 0.0
    row["data_completeness"] = fresh_completeness or float(score.get("data_completeness") or 0)

    def _positive(value: Any) -> bool:
        try:
            return int(value or 0) > 0
        except (TypeError, ValueError, OverflowError):
            return False

    # Explicit access checks. Owners (creator=True) are counted separately from
    # admins in phase 2, so an account can be an owner, an admin, both or neither.
    row["is_admin_of_group"] = _positive(row.get("admin_in_groups"))
    row["is_owner_of_group"] = _positive(row.get("owned_groups"))
    row["is_admin_of_channel"] = _positive(row.get("admin_in_channels"))
    row["is_owner_of_channel"] = _positive(row.get("owned_channels"))
    return row


def _split_filter(raw: Optional[str]) -> List[str]:
    """Parse a comma-separated multi-select filter into a lowercase list."""
    if not raw:
        return []
    return [part.strip().lower() for part in str(raw).split(",") if part.strip()]



class AuditReader:
    """Read scores/accounts from Mongo when available, else from the files."""

    def __init__(self, store: AuditStore):
        self.store = store
        self._registry_cache: Optional[Dict[str, Dict[str, Any]]] = None
        self._raw_cache: Optional[Dict[str, Dict[str, Any]]] = None

    def _mongo(self) -> Any:
        return self.store.mongo

    def _registry(self) -> Dict[str, Dict[str, Any]]:
        if self._registry_cache is None:
            self._registry_cache = {
                str(row.get("account_id")): row for row in self.store.load_sessions()
            }
        return self._registry_cache

    def _raw(self) -> Dict[str, Dict[str, Any]]:
        if self._raw_cache is None:
            self._raw_cache = self.store.raw_by_id()
        return self._raw_cache

    def scores(self) -> List[Dict[str, Any]]:
        mongo = self._mongo()
        if mongo is not None and mongo.available:
            rows = mongo.list_scores(limit=100000)
            if rows:
                return rows
        return self.store.load_scores()

    def account(self, account_id: str) -> Optional[Dict[str, Any]]:
        key = str(account_id)
        mongo = self._mongo()
        if mongo is not None and mongo.available:
            row = mongo.get_account(key)
            if row:
                return row
        registry = self._registry().get(key) or {}
        raw = self._raw().get(key)
        if raw and registry:
            # The validated raw row always carries every field; keep registry
            # values where the raw value is null (e.g. phone from source_accounts).
            merged = dict(registry)
            merged.update({name: value for name, value in raw.items() if value is not None})
            return merged
        return raw or registry or None

    def _account_fast(self, account_id: str) -> Optional[Dict[str, Any]]:
        """Raw + registry merged from the file mirror, without per-row Mongo I/O."""
        key = str(account_id)
        registry = self._registry().get(key) or {}
        raw = self._raw().get(key)
        if raw and registry:
            merged = dict(registry)
            merged.update({name: value for name, value in raw.items() if value is not None})
            return merged
        return raw or registry or None

    def query(self, *, bucket: Optional[str], q: Optional[str],
              min_score: Optional[int], status: Optional[str],
              spambot: Optional[str] = None, access: Optional[str] = None,
              limit: int, offset: int) -> Dict[str, Any]:
        rows = self.scores()
        needle = (q or "").strip().lower()
        buckets = set(_split_filter(bucket))
        statuses = set(_split_filter(status))
        spambots = set(_split_filter(spambot))
        access_mode = (access or "").strip().lower()

        def flags(account: Dict[str, Any]) -> tuple:
            def _positive(value: Any) -> bool:
                try:
                    return int(value or 0) > 0
                except (TypeError, ValueError, OverflowError):
                    return False
            return (
                _positive(account.get("admin_in_groups")),
                _positive(account.get("owned_groups")),
            )

        def match(score: Dict[str, Any]) -> bool:
            account: Optional[Dict[str, Any]] = None
            if buckets:
                actual = score.get("bucket")
                if actual is None:
                    if "unscored" not in buckets:
                        return False
                elif str(actual).lower() not in buckets:
                    return False
            if statuses and str(score.get("status") or "").lower() not in statuses:
                return False
            if min_score is not None and int(score.get("score") or 0) < min_score:
                return False
            if spambots:
                account = self._account_fast(str(score.get("account_id") or "")) or {}
                actual = str(account.get("spambot_status") or "unknown").lower()
                if actual not in spambots:
                    return False
            if access_mode and access_mode != "any":
                if account is None:
                    account = self._account_fast(str(score.get("account_id") or "")) or {}
                is_admin, is_owner = flags(account)
                if access_mode == "admin" and not is_admin:
                    return False
                if access_mode == "owner" and not is_owner:
                    return False
                if access_mode == "either" and not (is_admin or is_owner):
                    return False
                if access_mode == "both" and not (is_admin and is_owner):
                    return False
                if access_mode == "neither" and (is_admin or is_owner):
                    return False
            if needle:
                if account is None:
                    account = self._account_fast(str(score.get("account_id") or "")) or {}
                haystack = " ".join(str(value or "") for value in (
                    score.get("account_id"), account.get("username"),
                    account.get("first_name"), account.get("last_name"),
                    account.get("phone"), " ".join(score.get("reasons") or []),
                )).lower()
                if needle not in haystack:
                    return False
            return True

        filtered = [score for score in rows if match(score)]
        filtered.sort(key=lambda row: (
            row.get("bucket") is None,
            -(int(row.get("score") or 0)),
            str(row.get("account_id")),
        ))
        window = filtered[offset:offset + limit]
        items = [
            _merge(score, self._account_fast(str(score.get("account_id"))) or {})
            for score in window
        ]
        return {"items": items, "total": len(filtered)}


def _summary(reader: AuditReader) -> Dict[str, Any]:
    rows = reader.scores()
    counts = {"A": 0, "B": 0, "C": 0, "D": 0, "unscored": 0}
    spambot = {"free": 0, "limited": 0, "unknown": 0}
    access = {"admin": 0, "owner": 0, "either": 0, "both": 0, "neither": 0}
    completeness: List[float] = []
    for row in rows:
        bucket = row.get("bucket")
        counts[bucket if bucket in ("A", "B", "C", "D") else "unscored"] += 1
        account = reader._account_fast(str(row.get("account_id") or "")) or {}
        status = str(account.get("spambot_status") or "unknown")
        spambot[status if status in spambot else "unknown"] += 1

        def _positive(value: Any) -> bool:
            try:
                return int(value or 0) > 0
            except (TypeError, ValueError, OverflowError):
                return False

        is_admin = _positive(account.get("admin_in_groups"))
        is_owner = _positive(account.get("owned_groups"))
        if is_admin:
            access["admin"] += 1
        if is_owner:
            access["owner"] += 1
        if is_admin and is_owner:
            access["both"] += 1
        if is_admin or is_owner:
            access["either"] += 1
        else:
            access["neither"] += 1
        try:
            fresh = float(account.get("data_completeness") or 0)
        except (TypeError, ValueError, OverflowError):
            fresh = 0.0
        completeness.append(fresh or float(row.get("data_completeness") or 0))
    counts["total"] = len(rows)
    return {
        "counts": counts,
        "spambot": spambot,
        "access": access,
        "data_completeness_avg": round(sum(completeness) / len(completeness), 2) if completeness else 0.0,
        "sessions": len(reader.store.load_sessions()),
        "collected": len(reader.store.load_raw()),
        "job": JOBS.snapshot(),
        "flags": {
            "spambot_enabled": config.SPAMBOT_ENABLED,
            "media_download": config.MEDIA_DOWNLOAD,
            "store_pii": config.STORE_PII,
        },
    }


# ---------------------------------------------------------------------------
# Phase runner
# ---------------------------------------------------------------------------

async def _execute(job: Dict[str, Any], db: Any, store: AuditStore,
                   session_manager: Any, proxy_lease_manager: Any,
                   phases: List[str], params: Dict[str, Any]) -> None:
    from . import p1_registry, p2_collect, p3_score, p4_export, p5_collect, p6_entities
    from .runtime import build_runtime

    try:
        if "p1" in phases:
            job["results"]["p1"] = (await p1_registry.run_phase(
                db, store=store,
            ))["stats"]
        if "p2" in phases:
            async with build_runtime(
                db,
                session_manager=session_manager,
                proxy_lease_manager=proxy_lease_manager,
            ) as runtime:
                def on_progress(info: Dict[str, Any]) -> None:
                    JOBS._progress(
                        job,
                        phase="p2",
                        total=int(info.get("total") or 0),
                        scanned=int(info.get("scanned") or 0),
                        passed=int(info.get("passed") or 0),
                        failed=int(info.get("failed") or 0),
                    )

                job["results"]["p2"] = (await p2_collect.run_phase(
                    db, store=store, runtime=runtime,
                    limit=params.get("limit"),
                    phone=params.get("phone"),
                    phones=params.get("phones"),
                    replace=bool(params.get("replace")),
                    spambot_enabled=params.get("spambot"),
                    export_invites=params.get("export_invites"),
                    full=bool(params.get("full")),
                    progress_cb=on_progress,
                ))["stats"]
            # Collection changes the underlying data; refresh scores so the
            # audit table shows new completeness/score instead of stale rows.
            if params.get("full") and "p3" not in phases:
                job["results"]["p3"] = (await p3_score.run_phase(store=store))["stats"]
        if "p3" in phases:
            job["results"]["p3"] = (await p3_score.run_phase(store=store))["stats"]
        if "p4" in phases:
            job["results"]["p4"] = (await p4_export.run_phase(store=store))["stats"]
        if "p5" in phases:
            async with build_runtime(
                db,
                session_manager=session_manager,
                proxy_lease_manager=proxy_lease_manager,
            ) as runtime:
                job["results"]["p5"] = (await p5_collect.run_phase(
                    db, store=store, runtime=runtime,
                    limit=params.get("limit"),
                    phone=params.get("phone"),
                    phones=params.get("phones"),
                ))["stats"]
        if "p6" in phases:
            job["results"]["p6"] = (await p6_entities.run_phase(store=store))["stats"]
        JOBS._finish(job)
    except Exception as exc:  # pragma: no cover - depends on runtime
        logger.exception("Audit job %s failed", job["job_id"])
        JOBS._finish(job, error=f"{type(exc).__name__}: {exc}")


def _normalize_phases(raw: Any) -> List[str]:
    value = str(raw or "all").strip().lower()
    if value in ("", "all"):
        return list(PHASES)
    phases = [part.strip() for part in value.split(",") if part.strip()]
    unknown = [part for part in phases if part not in PHASES]
    if unknown:
        raise HTTPException(status_code=400, detail=f"unknown phase(s): {', '.join(unknown)}")
    return [phase for phase in PHASES if phase in phases]


# ---------------------------------------------------------------------------
# Router
# ---------------------------------------------------------------------------

def build_router(db: Any, session_manager: Any = None,
                 proxy_lease_manager: Any = None) -> APIRouter:
    from web_console import ensure_api_token

    router = APIRouter(dependencies=[Depends(ensure_api_token)])

    def store() -> AuditStore:
        return AuditStore(db)

    def reader() -> AuditReader:
        return AuditReader(store())

    @router.get("/api/audit/summary")
    async def audit_summary() -> Dict[str, Any]:
        return _summary(reader())

    @router.get("/api/audit/accounts")
    async def audit_accounts(
        bucket: Optional[str] = Query(default=None),
        q: Optional[str] = Query(default=None),
        min_score: Optional[int] = Query(default=None),
        status: Optional[str] = Query(default=None),
        spambot: Optional[str] = Query(default=None),
        access: Optional[str] = Query(default=None),
        limit: int = Query(default=50, ge=1, le=500),
        offset: int = Query(default=0, ge=0),
    ) -> Dict[str, Any]:
        if bucket:
            allowed = {"a", "b", "c", "d", "unscored"}
            unknown = [item for item in _split_filter(bucket) if item not in allowed]
            if unknown:
                raise HTTPException(
                    status_code=400,
                    detail="bucket must be A, B, C, D or unscored (comma-separated allowed)",
                )
        if spambot:
            allowed = {"free", "limited", "unknown"}
            unknown = [item for item in _split_filter(spambot) if item not in allowed]
            if unknown:
                raise HTTPException(
                    status_code=400,
                    detail="spambot must be free, limited or unknown (comma-separated allowed)",
                )
        if access:
            allowed = {"any", "admin", "owner", "either", "both", "neither"}
            modes = _split_filter(access)
            unknown = [mode for mode in modes if mode not in allowed]
            if unknown or len(modes) != 1:
                raise HTTPException(
                    status_code=400,
                    detail="access must be exactly one of any, admin, owner, either, both or neither",
                )
            access = modes[0]
        return reader().query(
            bucket=bucket,
            q=q, min_score=min_score, status=status,
            spambot=spambot, access=access,
            limit=limit, offset=offset,
        )

    @router.get("/api/audit/accounts/{account_id}")
    async def audit_account(account_id: str) -> Dict[str, Any]:
        audit_reader = reader()
        score = next(
            (row for row in audit_reader.scores() if str(row.get("account_id")) == str(account_id)),
            None,
        )
        account = audit_reader.account(account_id)
        if score is None and account is None:
            raise HTTPException(status_code=404, detail="account not found")
        if account is not None:
            account = dict(account)
            for name, source in (
                ("is_admin_of_group", "admin_in_groups"),
                ("is_owner_of_group", "owned_groups"),
                ("is_admin_of_channel", "admin_in_channels"),
                ("is_owner_of_channel", "owned_channels"),
            ):
                try:
                    account[name] = int(account.get(source) or 0) > 0
                except (TypeError, ValueError, OverflowError):
                    account[name] = False
        return {"score": score, "account": account}

    @router.post("/api/audit/run")
    async def audit_run(payload: Dict[str, Any] = Body(default=None)) -> JSONResponse:
        payload = payload or {}
        phases = _normalize_phases(payload.get("phase"))
        if JOBS.current is not None:
            return JSONResponse(
                status_code=409,
                content={"detail": "an audit run is already in progress", "job": JOBS.snapshot()},
            )
        audit_store = store()
        phones = payload.get("phones")
        if phones is not None and not isinstance(phones, list):
            phones = [phones]
        job = JOBS._start(phases, {
            "limit": payload.get("limit"),
            "phone": payload.get("phone"),
            "phones": [str(item) for item in phones] if phones else None,
            "replace": bool(payload.get("replace")),
            "spambot": payload.get("spambot"),
            "export_invites": payload.get("export_invites"),
            "full": bool(payload.get("full")),
        })
        asyncio.create_task(_execute(
            job, db, audit_store, session_manager, proxy_lease_manager,
            phases, job["params"],
        ))
        return JSONResponse(status_code=202, content={"job_id": job["job_id"], "status": "running"})

    @router.get("/api/audit/status")
    async def audit_status() -> Dict[str, Any]:
        return {"job": JOBS.snapshot(), "history": JOBS.history[:5]}

    @router.get("/api/audit/export/manifest")
    async def audit_manifest() -> Any:
        path = store().path("export_manifest.json")
        if not path.exists():
            raise HTTPException(status_code=404, detail="no export yet; run phase 4")
        return JSONResponse(content=json.loads(path.read_text(encoding="utf-8")))

    @router.get("/api/audit/export/{bucket}")
    async def audit_export(bucket: str) -> FileResponse:
        name = bucket.lower()
        mapping = {
            "a": "bucket_A.csv", "b": "bucket_B.csv",
            "c": "bucket_C.csv", "d": "bucket_D.csv",
            "unscored": "bucket_unscored.csv",
        }
        if name not in mapping:
            raise HTTPException(status_code=400, detail="bucket must be A, B, C, D or unscored")
        path = store().path(mapping[name])
        if not path.exists():
            raise HTTPException(status_code=404, detail="export not generated yet")
        return FileResponse(
            path, media_type="text/csv",
            filename=mapping[name],
        )

    return router


def install_audit(app: Any, db: Any, session_manager: Any = None,
                  proxy_lease_manager: Any = None) -> None:
    """Attach the audit router to the existing FastAPI app."""
    router = build_router(db, session_manager, proxy_lease_manager)
    app.include_router(router)
    logger.info("Audit API mounted at /api/audit")
