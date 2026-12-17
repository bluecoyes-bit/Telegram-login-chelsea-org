"""Phase 2 — collect one account, read-only.

One account per run by default.  The phase is resume-safe: an account already
present in ``accounts_raw.jsonl`` is skipped unless ``--replace`` is passed.

Hard rules:

* Never send to users, join chats, import contacts or change account state.
  Optional Telegram writes are off by default: SpamBot ``/start`` gated by
  ``AUDIT_SPAMBOT_ENABLED`` and invite export gated by
  ``AUDIT_EXPORT_INVITES``. The dashboard scanner uses read-only mode.
* FloodWait is retried according to ``AUDIT_FLOOD_RETRIES`` (default once),
  then recorded; inner swallows are avoided so no event is silently lost.
* A dead/revoked session writes ``session_valid=false`` and is never retried in
  a loop.

Run::

    python -m audit.p2_collect --limit 1
    python -m audit.p2_collect --phone 919999999999 --replace
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import re
import sys
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Set

from . import config
from .models import TRACKED_FIELDS, compute_completeness
from .runtime import AuditRuntime, build_runtime, run
from .store import AuditStore
from .telegram import (
    FATAL_AUTH_ERRORS,
    call_with_flood_retry,
    collect_managed_chat_links,
    derive_account_age,
    ensure_connected,
    fetch_2fa,
    fetch_authorizations,
    fetch_contacts,
    fetch_dialogs,
    fetch_messages_summary,
    fetch_pii,
    fetch_saved_total,
    fetch_self,
    has_link,
    last_online_info,
    phone_country,
    probe_spambot,
    status_name,
    summarize_dialogs,
    username_quality,
)

logger = logging.getLogger("AuditCollect")

NICHE_KEYWORDS: Dict[str, tuple] = {
    "crypto": ("crypto", "bitcoin", "btc", "trading", "forex", "nft"),
    "finance": ("bank", "loan", "finance", "invest", "mutual fund", "insurance"),
    "marketing": ("marketing", "seo", "ads", "promotion", "growth"),
    "ecommerce": ("shop", "store", "sale", "deal", "cart", "order"),
    "tech": ("developer", "python", "api", "software", "cloud", "devops"),
    "support": ("support", "helpdesk", "customer care", "service"),
    "news": ("news", "daily", "update", "breaking"),
    "travel": ("travel", "tour", "ticket", "hotel", "flight"),
    "adult": ("adult", "dating", "escort", "xxx", "18+"),
}


# ---------------------------------------------------------------------------
# Pure helpers (unit-tested without Telegram)
# ---------------------------------------------------------------------------

def finalize_record(raw: Dict[str, Any], observed: Set[str]) -> Dict[str, Any]:
    """Attach exact completeness + missing fields, then validate the contract."""
    from .models import AccountRaw

    missing = [field for field in TRACKED_FIELDS if field not in observed]
    raw["missing_fields"] = missing
    raw["data_completeness"] = compute_completeness(missing)
    return AccountRaw.model_validate(raw).model_dump()


def empty_record(account_id: str, scraped_at: str, *,
                 session_valid: bool = False, status: str = "unknown",
                 reason: str = "") -> Dict[str, Any]:
    """A record for an account we could not open (terminal or busy)."""
    raw = {
        "account_id": account_id,
        "scraped_at": scraped_at,
        "session_valid": session_valid,
        "status": status,
        "collection_errors": [{"stage": "lease", "error": reason}] if reason else [],
    }
    return finalize_record(raw, set())


def detect_niches(texts: List[str]) -> List[str]:
    """Deterministic niche tags from bio + dialog titles.

    Whole-word matching keeps ``deals`` from matching the ``deal`` ecommerce
    keyword while still allowing multi-word keywords.
    """
    blob = " ".join(str(text or "") for text in texts).lower()
    if not blob.strip():
        return []
    tags = []
    for tag, words in NICHE_KEYWORDS.items():
        for word in words:
            pattern = rf"(?<![a-z0-9]){re.escape(word)}(?![a-z0-9])"
            if re.search(pattern, blob):
                tags.append(tag)
                break
    return sorted(tags)


def build_record(account_id: str, scraped_at: str, record: Dict[str, Any],
                 me: Any, full: Any, observed: Set[str], *,
                 contacts: Optional[Dict[str, int]] = None,
                 dialogs: Optional[Dict[str, Any]] = None,
                 saved_total: Optional[int] = None,
                 auth: Optional[Dict[str, int]] = None,
                 twofa: Optional[bool] = None,
                 spambot: Optional[Dict[str, Any]] = None,
                 messages: Optional[Dict[str, Any]] = None,
                 pii: Optional[Dict[str, int]] = None,
                 managed: Optional[Dict[str, List[Dict[str, Any]]]] = None,
                 dialog_titles: Optional[List[str]] = None,
                 extra_errors: Optional[List[Dict[str, Any]]] = None) -> Dict[str, Any]:
    """Merge every observed fact into one ``AccountRaw`` dict.

    Pure on purpose: tests call it with plain objects and never touch Telegram.
    """
    now = datetime.fromisoformat(scraped_at)
    user_id = int(getattr(me, "id", 0) or 0)
    bio = getattr(full, "about", None) or getattr(me, "about", None)

    last_online, last_days = last_online_info(getattr(me, "status", None), now)
    age_days, age_source = derive_account_age(record, user_id, now)

    raw: Dict[str, Any] = {
        "account_id": account_id,
        "scraped_at": scraped_at,
        "session_valid": True,
        "user_id": user_id,
        "username": getattr(me, "username", None),
        "first_name": getattr(me, "first_name", None),
        "last_name": getattr(me, "last_name", None),
        "phone": getattr(me, "phone", None) or record.get("phone"),
        "phone_country": phone_country(getattr(me, "phone", None) or record.get("phone")),
        "account_age_days": age_days,
        "account_age_source": age_source,
        "premium": bool(getattr(me, "premium", False)),
        "has_2fa": twofa,
        "has_profile_photo": bool(getattr(me, "photo", None)),
        "bio": bio,
        "has_bio_link": has_link(bio),
        "last_online": last_online,
        "last_online_days": last_days,
        "status": status_name(getattr(me, "status", None)),
        "dc_id": int(getattr(me, "dc_id", 0) or record.get("dc_id") or 0),
        "username_quality": username_quality(getattr(me, "username", None)),
        "number_owned_by_operator": bool(record.get("session_string") or record.get("session")),
        "spambot_status": (spambot or {}).get("spambot_status", "unknown"),
        "restricted_until": (spambot or {}).get("restricted_until"),
        "collection_errors": list(extra_errors or []),
    }
    observed.update({
        "user_id", "username", "first_name", "last_name", "phone",
        "phone_country", "account_age_days", "premium", "has_profile_photo",
        "bio", "has_bio_link", "last_online", "status", "dc_id",
        "username_quality", "number_owned_by_operator",
    })
    if twofa is not None:
        observed.add("has_2fa")
    if spambot is not None:
        observed.update({"spambot_status", "restricted_until"})

    if contacts is not None:
        raw.update(contacts)
        observed.update(contacts.keys())
    if dialogs is not None:
        raw.update({key: dialogs[key] for key in dialogs if key in TRACKED_FIELDS})
        observed.update(key for key in dialogs if key in TRACKED_FIELDS)
    if saved_total is not None:
        raw["saved_messages_items"] = int(saved_total)
        observed.add("saved_messages_items")
    if auth is not None:
        raw["active_sessions_count"] = int(auth.get("active_sessions_count", 0))
        observed.add("active_sessions_count")
    if messages is not None:
        raw.update({key: messages[key] for key in messages if key in TRACKED_FIELDS})
        observed.update(key for key in messages if key in TRACKED_FIELDS)
        raw["messages_sampled"] = bool(messages.get("messages_sampled", True))
        raw["messages_sample_size"] = int(messages.get("messages_sample_size", 0))
        raw["dialogs_sampled"] = int(messages.get("dialogs_sampled", 0))
        raw["messages_total_partial"] = bool(messages.get("messages_total_partial", False))
    if pii is not None:
        raw.update(pii)
        observed.update(pii.keys())
    if managed is not None:
        for key in (
            "owned_group_links", "admin_group_links",
            "owned_channel_links", "admin_channel_links",
        ):
            raw[key] = list(managed.get(key) or [])

    titles = [str(title) for title in (dialog_titles or []) if title]
    raw["niche_tags"] = detect_niches([bio or ""] + titles)
    return finalize_record(raw, observed)


# ---------------------------------------------------------------------------
# Telegram collection
# ---------------------------------------------------------------------------

async def collect_account(runtime: AuditRuntime, store: AuditStore, row: Dict[str, Any],
                          *, replace: bool = False,
                          spambot_enabled: Optional[bool] = None,
                          export_invites: Optional[bool] = None,
                          now: Optional[datetime] = None) -> Optional[Dict[str, Any]]:
    """Collect exactly one account and persist it.

    Returns ``None`` when the account is temporarily busy (owned by the
    dashboard or another engine).  A busy account is *not* invalid, so no raw
    row is written and the next run will retry it.
    """
    phone = str(row.get("account_id") or "")
    scraped_at = (now or datetime.now(timezone.utc)).isoformat()
    enabled = config.SPAMBOT_ENABLED if spambot_enabled is None else bool(spambot_enabled)
    invite_exports = export_invites

    if not phone:
        raise ValueError("registry row has no account_id")
    if not row.get("eligible"):
        result = empty_record(
            phone, scraped_at, session_valid=False,
            status=str(row.get("status") or "unknown"),
            reason="not eligible in registry",
        )
        store.append_raw(result, replace=replace)
        return result

    if await runtime.is_busy(phone):
        logger.info("Session %s is busy (dashboard/scraper); skipping this run", phone)
        return None

    record = await runtime.get_session_record(phone) or {}
    db_spam_until = record.get("spam_until")

    observed: Set[str] = set()
    errors: List[Dict[str, Any]] = []
    flood_waits: List[int] = []

    def note_flood(seconds: int) -> None:
        flood_waits.append(int(seconds))
        logger.warning("FloodWait %ss on %s", seconds, phone)

    async def guarded(label: str, factory):
        try:
            return await call_with_flood_retry(factory, on_flood=note_flood)
        except FATAL_AUTH_ERRORS as exc:
            raise
        except Exception as exc:  # pragma: no cover - network dependent
            logger.warning("%s failed for %s: %s", label, phone, exc)
            errors.append({"stage": label, "error": f"{type(exc).__name__}: {exc}"})
            return None

    async with runtime.lease(phone) as lease:
        if lease is None:
            logger.info("Session %s not leasable right now; will retry next run", phone)
            return None

        client = lease.client
        try:
            try:
                await ensure_connected(client, timeout=config.CONNECT_TIMEOUT)
            except FATAL_AUTH_ERRORS:
                raise
            except Exception as exc:
                # Network/proxy hiccup, not a dead session: skip and retry later.
                logger.warning("Could not connect %s (%s); skipping this run", phone, exc)
                errors.append({"stage": "connect", "error": f"{type(exc).__name__}: {exc}"})
                return None

            self_pair = await guarded("get_me", lambda: fetch_self(client))
            if not self_pair:
                detail = errors[-1]["error"] if errors else "get_me returned no user"
                raise RuntimeError(f"get_me failed: {detail}")
            me, full = self_pair

            contacts = await guarded("contacts", lambda: fetch_contacts(client))
            dialogs_raw = await guarded("dialogs", lambda: fetch_dialogs(client)) or []
            my_id = int(getattr(me, "id", 0) or 0)
            dialogs = summarize_dialogs(dialogs_raw, my_id) if dialogs_raw else None
            managed = None
            if dialogs_raw:
                managed = await guarded(
                    "managed_links",
                    lambda: collect_managed_chat_links(
                        client, dialogs_raw, my_id, export_invites=invite_exports,
                    ),
                )
            saved_total = await guarded("saved", lambda: fetch_saved_total(client))
            auth = await guarded("authorizations", lambda: fetch_authorizations(client))
            twofa = await guarded("2fa", lambda: fetch_2fa(client))
            spambot = await guarded(
                "spambot",
                lambda: probe_spambot(client, enabled=enabled, db_spam_until=db_spam_until),
            )
            messages = None
            if dialogs_raw:
                messages = await guarded(
                    "messages",
                    lambda: fetch_messages_summary(
                        client, dialogs_raw, my_id,
                        sample=config.MESSAGE_SAMPLE,
                        max_dialogs=config.MESSAGE_SAMPLE_DIALOGS,
                    ),
                )
            pii = await guarded("pii", lambda: fetch_pii(client))

            if managed is None:
                # Keep previously collected links when the managed-chat pass
                # failed, instead of silently blanking them.
                previous = next(
                    (row for row in store.load_raw()
                     if str(row.get("account_id")) == phone),
                    None,
                )
                if previous:
                    managed = {
                        key: list(previous.get(key) or [])
                        for key in (
                            "owned_group_links", "admin_group_links",
                            "owned_channel_links", "admin_channel_links",
                        )
                    }

            result = build_record(
                phone, scraped_at, record, me, full, observed,
                contacts=contacts, dialogs=dialogs, saved_total=saved_total,
                auth=auth, twofa=twofa, spambot=spambot, messages=messages,
                pii=pii, managed=managed,
                dialog_titles=[
                    getattr(chat, "title", None) or getattr(chat, "name", None)
                    for chat in dialogs_raw
                ],
                extra_errors=errors,
            )
            result["flood_wait_events"] = flood_waits
            store.append_raw(result, replace=replace)
            return result

        except FATAL_AUTH_ERRORS as exc:
            logger.warning("Fatal auth error for %s: %s", phone, exc)
            result = empty_record(
                phone, scraped_at, session_valid=False,
                status="invalid", reason=f"{type(exc).__name__}: {exc}",
            )
            result["flood_wait_events"] = flood_waits
            store.append_raw(result, replace=replace)
            return result
        except Exception as exc:
            logger.exception("Collection failed for %s", phone)
            # A transient network/proxy failure must not wipe a previously good
            # row.  Keep it and let the next run retry.
            existing = next(
                (row for row in store.load_raw()
                 if str(row.get("account_id")) == phone and row.get("session_valid")),
                None,
            )
            if existing is not None:
                logger.warning(
                    "Keeping previous valid row for %s after transient failure: %s",
                    phone, exc,
                )
                return None
            result = empty_record(
                phone, scraped_at, session_valid=False,
                status=str(row.get("status") or "unknown"),
                reason=f"{type(exc).__name__}: {exc}",
            )
            # Keep the per-call failures (the real cause) alongside the summary.
            result["collection_errors"] = list(errors) + list(result["collection_errors"])
            result["flood_wait_events"] = flood_waits
            store.append_raw(result, replace=replace)
            return result


# ---------------------------------------------------------------------------
# Phase entry point
# ---------------------------------------------------------------------------

async def run_phase(db: Any = None, *, limit: Optional[int] = None,
                    phone: Optional[str] = None,
                    phones: Optional[List[str]] = None,
                    replace: bool = False,
                    spambot_enabled: Optional[bool] = None,
                    export_invites: Optional[bool] = None,
                    store: Optional[AuditStore] = None,
                    runtime: Optional[AuditRuntime] = None,
                    full: bool = False,
                    progress_cb: Optional[Any] = None) -> Dict[str, Any]:
    store = store or AuditStore(db)
    rows = store.load_sessions()
    if not rows:
        from .p1_registry import run_phase as run_registry
        await run_registry(db, store=store)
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

    explicit = bool(targets)
    done = set() if (replace or explicit) else {
        str(row["account_id"]) for row in store.load_raw()
    }
    eligible_rows = [row for row in rows if row.get("eligible")]
    ineligible = len(rows) - len(eligible_rows)
    candidates = [
        row for row in eligible_rows if replace or explicit or row["account_id"] not in done
    ]
    if full:
        cap = len(candidates)
    elif limit is not None:
        cap = int(limit)
    elif explicit:
        cap = len(targets)
    else:
        cap = config.MAX_ACCOUNTS_PER_RUN
    candidates = candidates[:max(0, cap if full else min(cap, 50))]

    collected: List[Dict[str, Any]] = []
    skipped = 0

    def report_progress(scanned: int) -> None:
        if progress_cb is None:
            return
        try:
            progress_cb({
                "total": len(candidates),
                "scanned": scanned,
                "passed": sum(1 for row in collected if row["session_valid"]),
                "failed": skipped + sum(1 for row in collected if not row["session_valid"]),
            })
        except Exception:  # progress reporting must never break collection
            logger.debug("Progress callback failed", exc_info=True)

    report_progress(0)

    async def execute(active: AuditRuntime) -> None:
        nonlocal skipped
        # Parallel collection with bounded concurrency (4) so the scan
        # finishes in a fraction of the sequential time.
        semaphore = asyncio.Semaphore(4)

        async def run_one(index: int, row: Dict[str, Any]) -> None:
            nonlocal skipped
            async with semaphore:
                # small stagger to avoid hammering the gateway at once
                if index:
                    await asyncio.sleep(min(0.5 * (index % 4), 2.0))
                result = await collect_account(
                    active, store, row, replace=replace or explicit,
                    spambot_enabled=spambot_enabled, export_invites=export_invites,
                )
                if result is None:
                    skipped += 1
                else:
                    collected.append(result)
                report_progress(index + 1)

        await asyncio.gather(*(run_one(i, row) for i, row in enumerate(candidates)))

    if runtime is not None:
        await execute(runtime)
    else:
        async with build_runtime(db) as owned:
            await execute(owned)

    stats = {
        "requested": len(targets),
        "candidates": len(candidates),
        "collected": len(collected),
        "skipped": skipped,
        "ineligible": ineligible,
        "valid": sum(1 for row in collected if row["session_valid"]),
        "invalid": sum(1 for row in collected if not row["session_valid"]),
    }
    store.upsert_run({
        "run_id": f"p2-{int(datetime.now(timezone.utc).timestamp())}",
        "phase": "p2_collect",
        "status": "done",
        "counts": stats,
    })
    return {"stats": stats, "rows": collected, "path": str(store.raw_path)}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Audit phase 2 — collect one account")
    parser.add_argument("--limit", type=int, default=None)
    parser.add_argument("--phone", default=None)
    parser.add_argument("--replace", action="store_true")
    parser.add_argument("--spambot", action="store_true", help="enable live SpamBot probe")
    args = parser.parse_args(argv)
    result = run(run_phase(
        limit=args.limit, phone=args.phone, replace=args.replace,
        spambot_enabled=True if args.spambot else None,
    ))
    stats = result["stats"]
    print(
        f"P2 PASS — {stats['collected']}/{stats['candidates']} collected "
        f"({stats['valid']} valid, {stats['invalid']} invalid, "
        f"{stats['skipped']} skipped) -> {result['path']}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
