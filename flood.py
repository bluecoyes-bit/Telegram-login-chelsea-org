#!/usr/bin/env python3
"""
Flood control & PeerFlood ladder for account lifecycle.

PEER_STAGES = [(hit_count_in_7d, rest_hours)]
  1st PeerFlood: 24h rest
  2nd PeerFlood: 72h rest
  3rd PeerFlood: permanent quarantine (stage 3)

SuiteDatabase's flood API (get_flood/set_flood/quarantine/park_module_rest)
is synchronous; FakeDBs in tests may be async. _call() handles both.
"""

import inspect
import re
import time
import asyncio
import logging
from datetime import datetime, timezone
from typing import Optional, Dict, Any, Tuple

logger = logging.getLogger("FloodControl")

# (peer_flood_count_in_7d, rest_hours) — None = permanent quarantine
PEER_STAGES = [
    (1, 24),
    (2, 72),
    (3, None),
]


async def _call(fn, *args, **kwargs):
    """Call a DB method whether it is sync (SuiteDatabase) or async (fakes)."""
    if inspect.iscoroutinefunction(fn):
        return await fn(*args, **kwargs)
    return await asyncio.to_thread(fn, *args, **kwargs)


async def on_peer_flood(db, phone: str) -> int:
    """
    Record a PeerFlood and park the account.
    Returns the new stage (1, 2, or 3).
    """
    clean_phone = phone.lstrip("+")
    f = await _call(db.get_flood, clean_phone) or {}
    now = time.time()

    # 30-day window (field name kept for compatibility): weekly repeat
    # offenders must keep escalating 24h -> 72h -> quarantine instead of
    # resetting to stage 1 every week and looping forever.
    if f.get("last_at") and now - f["last_at"] > 30 * 86400:
        f["peer_count_7d"] = 0

    f["peer_count_7d"] = f.get("peer_count_7d", 0) + 1
    f["last_at"] = now
    stage = f["peer_count_7d"]
    f["stage"] = min(stage, 3)

    # Exact stage lookup (stage 2 must get 72h, not stage 1's 24h).
    hours = dict(PEER_STAGES).get(f["stage"])

    if hours is None:
        # Stage 3: permanent quarantine
        await _call(db.quarantine, clean_phone, "peer_flood_stage3")
        logger.warning(f"Account {clean_phone} quarantined (PeerFlood stage 3)")
    else:
        f["until"] = now + hours * 3600
        # Park both modules. Prefer the async wrapper when present.
        park = getattr(db, "park_module_rest_async", None) or db.park_module_rest
        await _call(park, clean_phone, "dmsender", "peer_flood", hours)
        await _call(park, clean_phone, "adder", "peer_flood", hours)
        logger.warning(f"Account {clean_phone} parked for {hours}h (PeerFlood stage {stage})")

    await _call(db.set_flood, clean_phone, f)
    return f["stage"]


_MONTHS = {
    name: i + 1 for i, name in enumerate(
        ["january", "february", "march", "april", "may", "june",
         "july", "august", "september", "october", "november", "december"]
    )
}
_MONTHS.update({
    name[:3]: i + 1 for i, name in enumerate(
        ["january", "february", "march", "april", "may", "june",
         "july", "august", "september", "october", "november", "december"]
    )
})
_MONTHS["sept"] = 9


def _parse_spambot_until(text: str) -> Optional[float]:
    """Extract a limit-expiry epoch from SpamBot reply text, if stated."""
    m = re.search(r"until\s+(\d{4})-(\d{1,2})-(\d{1,2})", text, re.I)
    if m:
        try:
            y, mo, d = (int(x) for x in m.groups())
            return datetime(y, mo, d, tzinfo=timezone.utc).timestamp()
        except ValueError:
            pass
    m = re.search(r"until\s+(?:the\s+)?(\d{1,2})\s+([a-z]+)\s+(\d{4})", text, re.I)
    if m and m.group(2).lower() in _MONTHS:
        try:
            return datetime(int(m.group(3)), _MONTHS[m.group(2).lower()], int(m.group(1)),
                            tzinfo=timezone.utc).timestamp()
        except ValueError:
            pass
    # US format: "until December 17, 2026" / "until Dec 17 2026"
    m = re.search(r"until\s+([a-z]+)\s+(\d{1,2}),?\s+(\d{4})", text, re.I)
    if m and m.group(1).lower() in _MONTHS:
        try:
            return datetime(int(m.group(3)), _MONTHS[m.group(1).lower()], int(m.group(2)),
                            tzinfo=timezone.utc).timestamp()
        except ValueError:
            pass
    return None


async def spambot_status(client) -> Tuple[str, Optional[float]]:
    """
    Ask @SpamBot for status. This is the ONLY reliable way to know whether
    an account is still spam-limited: get_me()/authorized says nothing
    about PeerFlood limits.

    Returns ('clean'|'limited'|'unknown', until_epoch_or_None).
    """
    try:
        await client.send_message("SpamBot", "/start")
        await asyncio.sleep(3)
        msgs = await client.get_messages("SpamBot", limit=1)
        if not msgs:
            return "unknown", None
        text = str(getattr(msgs[0], "message", "") or "").lower()
        if not text:
            return "unknown", None
        until = _parse_spambot_until(text)
        logger.info(f"SpamBot reply: {text[:400]!r}")
        clean_phrases = (
            "good news", "no limits", "not limited", "isn't limited",
            "is not limited", "no restrictions", "not restricted",
            "no limits currently", "account is free", "free to use",
        )
        if any(p in text for p in clean_phrases):
            logger.info(f"SpamBot parsed status=clean until={until}")
            return "clean", None
        if "limited" in text or "mutual contacts" in text or "restrict" in text:
            logger.info(f"SpamBot parsed status=limited until={until}")
            return "limited", until
        logger.info(f"SpamBot parsed status=unknown until={until}")
        return "unknown", until
    except Exception as e:
        logger.debug(f"SpamBot check failed: {e}")
        return "unknown", None


async def spambot_check(client) -> str:
    """Ask @SpamBot for status. Returns: 'clean' | 'limited' | 'unknown'"""
    status, _until = await spambot_status(client)
    return status


async def handle_peer_flood(db, client, phone: str) -> int:
    """
    Full PeerFlood handling: ladder park (24h/72h/quarantine) + SpamBot
    refinement. If SpamBot states a later limit-expiry than the ladder,
    the rest is extended to that time — the account then stays out of
    every pool until Telegram itself lifts the limit. Returns stage.
    """
    clean_phone = phone.lstrip("+")
    stage = await on_peer_flood(db, clean_phone)
    if stage >= 3 or client is None:
        return stage
    try:
        status, until = await spambot_status(client)
    except Exception:
        return stage
    if status == "limited" and until and until > time.time():
        f = await _call(db.get_flood, clean_phone) or {}
        current_until = float(f.get("until") or 0)
        if until > current_until:
            hours = max(1.0, (until - time.time()) / 3600.0)
            park = getattr(db, "park_module_rest_async", None) or db.park_module_rest
            await _call(park, clean_phone, "dmsender", "peer_flood_spambot", hours)
            await _call(park, clean_phone, "adder", "peer_flood_spambot", hours)
            f["until"] = until
            f["spambot_limited"] = True
            await _call(db.set_flood, clean_phone, f)
            logger.warning(
                f"Account {clean_phone} SpamBot limit until {until:.0f} "
                f"({hours:.1f}h) — rest extended beyond ladder stage {stage}"
            )
    elif status == "clean":
        logger.info(f"Account {clean_phone} SpamBot reports clean (ladder stage {stage} rest stands)")
    return stage


async def note_still_limited(db, phone: str, spambot_until: Optional[float]) -> int:
    """
    Re-entry probe found the account STILL limited. Escalate like a fresh
    flood (count++, stage up) and park until max(SpamBot date, ladder
    duration for the new stage). Without this, still-limited accounts
    looped forever on flat +24h extensions at stage 1.
    Returns the new stage.
    """
    clean_phone = phone.lstrip("+")
    f = await _call(db.get_flood, clean_phone) or {}
    now = time.time()
    if f.get("last_at") and now - f["last_at"] > 30 * 86400:
        f["peer_count_7d"] = 0
    f["peer_count_7d"] = int(f.get("peer_count_7d", 0) or 0) + 1
    f["last_at"] = now
    stage = min(3, f["peer_count_7d"])
    f["stage"] = stage
    hours = dict(PEER_STAGES).get(stage)
    ladder_until = (now + hours * 3600) if hours else 0
    until = max(float(spambot_until or 0), float(ladder_until or 0), now + 3600)
    f["until"] = until
    f["spambot_limited"] = True
    if hours is None:
        await _call(db.quarantine, clean_phone, "peer_flood_stage3")
        logger.warning(f"Account {clean_phone} quarantined (still limited at stage 3 probe)")
    else:
        park_hours = max(1.0, (until - now) / 3600.0)
        park = getattr(db, "park_module_rest_async", None) or db.park_module_rest
        await _call(park, clean_phone, "dmsender", "peer_flood_spambot", park_hours)
        await _call(park, clean_phone, "adder", "peer_flood_spambot", park_hours)
        logger.warning(f"Account {clean_phone} still limited at re-entry probe -> stage {stage}, parked {park_hours:.1f}h")
    await _call(db.set_flood, clean_phone, f)
    return stage


async def appeal_if_stage2(db, client, phone: str) -> bool:
    """
    Attempt appeal at stage 2 only, once per 7 days, and only when SpamBot returns 'limited'.
    Returns True if appeal clicked.
    """
    clean_phone = phone.lstrip("+")
    f = await _call(db.get_flood, clean_phone) or {}
    if f.get("stage", 0) != 2:
        return False

    last_appeal = f.get("last_appeal_at", 0)
    if time.time() - last_appeal < 7 * 86400:
        return False

    status = await spambot_check(client)
    if status != "limited":
        return False

    try:
        msg = (await client.get_messages("SpamBot", limit=1))[0]
        if msg.buttons:
            # Click the first inline button (usually "I didn't do this" or similar)
            await msg.click(0)
            f["last_appeal_at"] = time.time()
            await _call(db.set_flood, clean_phone, f)
            logger.info(f"Appeal submitted for {phone} (stage 2)")
            return True
    except Exception as e:
        logger.warning(f"Appeal failed for {phone}: {e}")

    return False
