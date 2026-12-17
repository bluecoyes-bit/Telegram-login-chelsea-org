"""Read-only Telethon helpers used by phase 2 and phase 5.

Every helper accepts an already-leased client from ``SessionManager``.  No
helper joins, sends to users, imports contacts or mutates account state.  The
single optional exception is ``probe_spambot`` which sends ``/start`` to
SpamBot and is gated by ``AUDIT_SPAMBOT_ENABLED``.
"""

from __future__ import annotations

import asyncio
import logging
import re
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple

from telethon.errors import (
    AuthKeyDuplicatedError,
    AuthKeyUnregisteredError,
    FloodWaitError,
    SessionRevokedError,
    UserDeactivatedBanError,
    UserDeactivatedError,
)
from telethon.tl.functions.account import GetAuthorizationsRequest, GetPasswordRequest
from telethon.tl.functions.channels import GetFullChannelRequest
from telethon.tl.functions.contacts import GetContactsRequest
from telethon.tl.functions.messages import ExportChatInviteRequest, GetFullChatRequest
from telethon.tl.functions.users import GetFullUserRequest
from telethon.tl.types import (
    Chat,
    DocumentAttributeAudio,
    DocumentAttributeVideo,
    MessageMediaDocument,
    MessageMediaPhoto,
    UserStatusLastMonth,
    UserStatusLastWeek,
    UserStatusOffline,
    UserStatusOnline,
    UserStatusRecently,
)

from . import config
from .spambot import classify_spambot_reply, parse_restricted_until

logger = logging.getLogger("AuditTelegram")

FATAL_AUTH_ERRORS = (
    UserDeactivatedError,
    UserDeactivatedBanError,
    SessionRevokedError,
    AuthKeyUnregisteredError,
    AuthKeyDuplicatedError,
)

# Longest prefix first so +1 does not shadow +91/+971.
PHONE_COUNTRY_PREFIXES: Tuple[Tuple[str, str], ...] = tuple(sorted({
    "91": "IN", "1": "US", "44": "GB", "971": "AE", "92": "PK", "880": "BD",
    "977": "NP", "94": "LK", "62": "ID", "60": "MY", "65": "SG", "66": "TH",
    "84": "VN", "63": "PH", "7": "RU", "90": "TR", "49": "DE", "33": "FR",
    "39": "IT", "34": "ES", "55": "BR", "52": "MX", "27": "ZA", "234": "NG",
    "254": "KE", "20": "EG", "966": "SA", "974": "QA", "965": "KW", "968": "OM",
    "973": "BH", "962": "JO", "961": "LB", "964": "IQ", "98": "IR", "93": "AF",
}.items(), key=lambda item: len(item[0]), reverse=True))

# Rough, deterministic Telegram signup milestones keyed by user id upper bound.
_ID_MILESTONES: Tuple[Tuple[int, datetime], ...] = (
    (10_000_000, datetime(2013, 8, 1, tzinfo=timezone.utc)),
    (50_000_000, datetime(2014, 6, 1, tzinfo=timezone.utc)),
    (100_000_000, datetime(2015, 6, 1, tzinfo=timezone.utc)),
    (200_000_000, datetime(2016, 6, 1, tzinfo=timezone.utc)),
    (400_000_000, datetime(2017, 6, 1, tzinfo=timezone.utc)),
    (600_000_000, datetime(2018, 6, 1, tzinfo=timezone.utc)),
    (800_000_000, datetime(2019, 6, 1, tzinfo=timezone.utc)),
    (1_000_000_000, datetime(2020, 6, 1, tzinfo=timezone.utc)),
    (1_500_000_000, datetime(2021, 6, 1, tzinfo=timezone.utc)),
    (2_000_000_000, datetime(2022, 6, 1, tzinfo=timezone.utc)),
    (2_500_000_000, datetime(2023, 6, 1, tzinfo=timezone.utc)),
    (3_000_000_000, datetime(2024, 6, 1, tzinfo=timezone.utc)),
    (4_000_000_000, datetime(2025, 6, 1, tzinfo=timezone.utc)),
)

_URL_RE = re.compile(r"https?://|www\.", re.IGNORECASE)


# ---------------------------------------------------------------------------
# Generic helpers
# ---------------------------------------------------------------------------

def is_fatal_auth_error(exc: BaseException) -> bool:
    return isinstance(exc, FATAL_AUTH_ERRORS)


async def call_with_flood_retry(
    factory: Callable[[], Any],
    *,
    retries: Optional[int] = None,
    on_flood: Optional[Callable[[int], None]] = None,
) -> Any:
    """Call an awaitable factory, sleeping the exact FloodWait then retrying."""
    attempts = config.FLOOD_RETRIES if retries is None else max(0, int(retries))
    for attempt in range(attempts + 1):
        try:
            return await factory()
        except FloodWaitError as exc:
            seconds = int(getattr(exc, "seconds", 0) or 0)
            if on_flood is not None:
                on_flood(seconds)
            if attempt >= attempts:
                raise
            await asyncio.sleep(seconds)


def parse_datetime(value: Any) -> Optional[datetime]:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    if isinstance(value, (int, float)):
        try:
            return datetime.fromtimestamp(float(value), tz=timezone.utc)
        except (OverflowError, OSError, ValueError):
            return None
    text = str(value).strip()
    if not text:
        return None
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def iso(value: Any) -> Optional[str]:
    parsed = parse_datetime(value)
    return parsed.isoformat() if parsed else None


def phone_country(phone: Optional[str]) -> Optional[str]:
    digits = "".join(ch for ch in str(phone or "") if ch.isdigit())
    if not digits:
        return None
    for prefix, country in PHONE_COUNTRY_PREFIXES:
        if digits.startswith(prefix):
            return country
    return None


def username_quality(username: Optional[str]) -> int:
    value = (username or "").strip().lstrip("@")
    if not value:
        return 0
    if len(value) <= 5 and not any(ch.isdigit() for ch in value):
        return 3
    if len(value) <= 8:
        return 2
    if len(value) <= 12:
        return 1
    return 0


def has_link(text: Optional[str]) -> bool:
    return bool(text and _URL_RE.search(text))


def estimate_account_age(user_id: int, now: datetime) -> Tuple[int, str]:
    """Approximate signup age from the sequential Telegram user id."""
    milestone = _ID_MILESTONES[-1][1]
    for upper, date in _ID_MILESTONES:
        if int(user_id or 0) <= upper:
            milestone = date
            break
    return max(0, (now - milestone).days), "user_id_estimate"


def derive_account_age(record: Dict[str, Any], user_id: int,
                       now: datetime) -> Tuple[int, str]:
    for key in ("authenticated_at", "timestamp", "last_updated"):
        parsed = parse_datetime((record or {}).get(key))
        if parsed:
            return max(0, (now - parsed).days), "authenticated_at"
    return estimate_account_age(user_id, now)


def last_online_info(status: Any, now: datetime) -> Tuple[Optional[str], Optional[int]]:
    """Return ``(iso_string, age_days)`` for the account's own status."""
    if isinstance(status, UserStatusOnline):
        return now.isoformat(), 0
    if isinstance(status, UserStatusOffline):
        was_online = parse_datetime(getattr(status, "was_online", None))
        if was_online:
            return was_online.isoformat(), max(0, (now - was_online).days)
        return None, None
    if isinstance(status, UserStatusRecently):
        return None, 1
    if isinstance(status, UserStatusLastWeek):
        return None, 7
    if isinstance(status, UserStatusLastMonth):
        return None, 30
    return None, None


def status_name(status: Any) -> Optional[str]:
    if isinstance(status, UserStatusOnline):
        return "online"
    if isinstance(status, UserStatusOffline):
        return "offline"
    if isinstance(status, UserStatusRecently):
        return "recently"
    if isinstance(status, UserStatusLastWeek):
        return "last_week"
    if isinstance(status, UserStatusLastMonth):
        return "last_month"
    return "unknown" if status is not None else None


def media_kind(message: Any) -> str:
    media = getattr(message, "media", None)
    if isinstance(media, MessageMediaPhoto):
        return "photo"
    if isinstance(media, MessageMediaDocument) or getattr(media, "document", None) is not None:
        document = getattr(media, "document", None)
        attributes = list(getattr(document, "attributes", []) or [])
        if any(isinstance(attr, DocumentAttributeVideo) for attr in attributes):
            return "video"
        if any(
            isinstance(attr, DocumentAttributeAudio) and getattr(attr, "voice", False)
            for attr in attributes
        ):
            return "voice"
        return "doc"
    return "other"


def admin_rights_flags(entity: Any) -> List[str]:
    rights = getattr(entity, "admin_rights", None)
    if rights is None:
        return []
    try:
        raw = rights.to_dict()
    except Exception:
        return []
    return sorted(
        key for key, value in raw.items()
        if isinstance(value, bool) and value and key not in ("_", "CONSTRUCTOR_ID")
    )


# ---------------------------------------------------------------------------
# Read-only probes
# ---------------------------------------------------------------------------

async def ensure_connected(client: Any, timeout: float = 30.0) -> None:
    """Connect a freshly leased client (SessionManager does not connect it)."""
    if getattr(client, "is_connected", lambda: True)():
        return
    await asyncio.wait_for(client.connect(), timeout=timeout)


async def fetch_self(client: Any) -> Tuple[Any, Any]:
    me = await client.get_me()
    if me is None:
        raise RuntimeError("get_me returned no user")
    full = None
    try:
        result = await client(GetFullUserRequest(me))
        full = getattr(result, "full_user", result)
    except Exception:
        logger.debug("GetFullUser failed; continuing with User only", exc_info=True)
    return me, full


async def fetch_2fa(client: Any) -> Optional[bool]:
    result = await client(GetPasswordRequest())
    value = getattr(result, "has_password", None)
    return bool(value) if value is not None else None


async def fetch_contacts(client: Any) -> Dict[str, int]:
    result = await client(GetContactsRequest(hash=0))
    users = list(getattr(result, "users", []) or [])
    return {
        "contacts_total": len(users),
        "contacts_with_username": sum(1 for user in users if getattr(user, "username", None)),
        "mutual_contacts": sum(1 for user in users if getattr(user, "mutual_contact", False)),
    }


async def fetch_dialogs(client: Any) -> List[Any]:
    """Fetch every dialog (both folders), deduped by id.

    Raises ``ConnectionError`` when the client dropped mid-fetch, so a partial
    or empty result is never mistaken for a real account with no dialogs.
    """
    collected: List[Any] = []
    failures = 0
    for folder in (0, 1):
        try:
            collected.extend(await client.get_dialogs(limit=None, folder=folder))
        except Exception:
            failures += 1
            logger.debug("get_dialogs folder=%s failed", folder, exc_info=True)
    if not collected:
        try:
            collected = list(await client.get_dialogs(limit=None))
        except Exception:
            failures += 1
            logger.debug("get_dialogs fallback failed", exc_info=True)
    if failures and not getattr(client, "is_connected", lambda: True)():
        raise ConnectionError("client disconnected while fetching dialogs")
    seen = set()
    rows = []
    for chat in collected:
        chat_id = getattr(chat, "id", None)
        if chat_id is None or chat_id in seen:
            continue
        seen.add(chat_id)
        rows.append(chat)
    return rows


def _is_stale_or_inaccessible(entity: Any) -> bool:
    """Exclude dialogs that cannot prove current owner/admin access."""
    if entity is None:
        return True
    if type(entity).__name__.endswith("Forbidden"):
        return True
    if getattr(entity, "left", False):
        return True
    if getattr(entity, "deactivated", False):
        return True
    if getattr(entity, "migrated_to", None) is not None:
        return True
    return False


def _participant_count(entity: Any) -> Tuple[int, bool]:
    """Telegram may return participants_count=None; do not silently invent a count."""
    raw = getattr(entity, "participants_count", None)
    if raw is None:
        return 0, False
    try:
        return int(raw or 0), True
    except (TypeError, ValueError, OverflowError):
        return 0, False


def summarize_dialogs(dialogs: Iterable[Any], my_id: int) -> Dict[str, Any]:
    dialogs = list(dialogs)
    groups = channels = bots = 0
    owned_groups = owned_channels = 0
    admin_groups = admin_channels = 0
    largest_group = 0
    reach = 0
    flags: set = set()
    botfather = False

    for chat in dialogs:
        entity = getattr(chat, "entity", None)
        chat_id = getattr(chat, "id", None)
        if chat_id == my_id or chat_id == 777000:
            continue
        if getattr(entity, "bot", False):
            bots += 1
            username = str(getattr(entity, "username", "") or "").lower()
            if username == "botfather" or chat_id == 93372553:
                botfather = True
            continue

        is_basic_group = isinstance(entity, Chat)
        is_megagroup = bool(getattr(entity, "megagroup", False))
        is_broadcast = bool(getattr(entity, "broadcast", False))
        is_group = is_basic_group or is_megagroup
        is_channel = is_broadcast
        if not (is_group or is_channel):
            continue

        participants, _ = _participant_count(entity)
        creator = bool(getattr(entity, "creator", False))
        rights = getattr(entity, "admin_rights", None)
        is_admin = rights is not None and not creator
        flags.update(admin_rights_flags(entity))
        stale = _is_stale_or_inaccessible(entity)

        if is_group:
            groups += 1
            largest_group = max(largest_group, participants)
            if creator and not stale:
                owned_groups += 1
                reach += participants
            elif is_admin and not stale:
                admin_groups += 1
                reach += participants
        if is_channel:
            channels += 1
            if creator and not stale:
                owned_channels += 1
                reach += participants
            elif is_admin and not stale:
                admin_channels += 1
                reach += participants

    return {
        "dialogs_total": len(dialogs),
        "groups_total": groups,
        "channels_total": channels,
        "bots_total": bots,
        "owned_groups": owned_groups,
        "owned_channels": owned_channels,
        "admin_in_groups": admin_groups,
        "admin_in_channels": admin_channels,
        "admin_rights_flags": sorted(flags),
        "largest_group_size": largest_group,
        "total_reach": reach,
        "bot_tokens_present": botfather,
    }


async def collect_managed_chat_links(
    client: Any,
    dialogs: Iterable[Any],
    my_id: int,
    *,
    export_invites: Optional[bool] = None,
    max_resolve: int = 100,
) -> Dict[str, List[Dict[str, Any]]]:
    """Return links for every group/channel the account owns or administers.

    Link priority:

    1. public ``@username`` -> ``https://t.me/<username>``
    2. the already-exported invite from the admin settings
       (``GetFullChannel`` / ``GetFullChat``, read-only)
    3. a fresh export (``ExportChatInvite``) when ``export_invites=True`` or
       ``AUDIT_EXPORT_INVITES`` is enabled. The dashboard scanner passes
       ``export_invites=False`` so it remains read-only.

    Owned/admin entries are omitted for stale/inaccessible dialogs (left,
    deactivated, migrated-to, forbidden). ``participants_known`` tells callers
    whether Telegram returned a real member count; ``None`` is not silently 0.
    """
    enabled = config.EXPORT_INVITES if export_invites is None else bool(export_invites)
    result: Dict[str, List[Dict[str, Any]]] = {
        "owned_group_links": [],
        "admin_group_links": [],
        "owned_channel_links": [],
        "admin_channel_links": [],
    }
    resolved = 0

    for chat in dialogs:
        entity = getattr(chat, "entity", None)
        chat_id = getattr(chat, "id", None)
        if chat_id is None or chat_id == my_id or chat_id == 777000:
            continue
        if getattr(entity, "bot", False):
            continue

        is_basic_group = isinstance(entity, Chat)
        is_megagroup = bool(getattr(entity, "megagroup", False))
        is_broadcast = bool(getattr(entity, "broadcast", False))
        is_group = is_basic_group or is_megagroup
        is_channel = is_broadcast
        if not (is_group or is_channel):
            continue

        creator = bool(getattr(entity, "creator", False))
        rights = getattr(entity, "admin_rights", None)
        is_admin = rights is not None and not creator
        if not (creator or is_admin):
            continue
        if _is_stale_or_inaccessible(entity):
            continue

        username = str(getattr(entity, "username", "") or "").strip() or None
        participants, participants_known = _participant_count(entity)
        entry: Dict[str, Any] = {
            "chat_id": chat_id,
            # Marked Telegram id (-chat for basic groups, -100... for channels).
            "chat_id_marked": chat_id,
            "entity_id": getattr(entity, "id", None),
            "title": (
                getattr(entity, "title", None)
                or getattr(chat, "title", None)
                or getattr(chat, "name", None)
                or getattr(entity, "first_name", None)
            ),
            "username": username,
            "link": f"https://t.me/{username}" if username else None,
            "link_source": "username" if username else None,
            "participants": participants,
            "participants_known": participants_known,
        }

        need_full = (not entry["link"] or not participants_known) and resolved < max_resolve
        if need_full:
            resolved += 1
            try:
                if is_channel or is_megagroup:
                    full = await call_with_flood_retry(
                        lambda: client(GetFullChannelRequest(channel=entity))
                    )
                else:
                    # messages.getFullChat expects the raw Chat.id, not marked Dialog.id.
                    full = await call_with_flood_retry(
                        lambda: client(GetFullChatRequest(chat_id=int(getattr(entity, "id", chat_id))))
                    )
                full_chat = getattr(full, "full_chat", full)
                link = getattr(getattr(full_chat, "exported_invite", None), "link", None)
                if link and not entry["link"]:
                    entry["link"] = str(link)
                    entry["link_source"] = "exported_invite"
                elif link and entry.get("link_source") != "username":
                    entry["link"] = str(link)
                    entry["link_source"] = "exported_invite"
                full_count = getattr(full_chat, "participants_count", None)
                if full_count is None:
                    parts = getattr(getattr(full_chat, "participants", None), "participants", None)
                    if isinstance(parts, list):
                        full_count = len(parts)
                if full_count is not None:
                    entry["participants"] = int(full_count or 0)
                    entry["participants_known"] = True
            except FATAL_AUTH_ERRORS:
                raise
            except FloodWaitError:
                raise
            except Exception:
                logger.debug("full chat failed for %s", chat_id, exc_info=True)

        if not entry["link"] and enabled and resolved < max_resolve:
            resolved += 1
            try:
                invite = await call_with_flood_retry(
                    lambda: client(ExportChatInviteRequest(peer=entity))
                )
                link = getattr(invite, "link", None)
                if link:
                    entry["link"] = str(link)
                    entry["link_source"] = "export"
            except FATAL_AUTH_ERRORS:
                raise
            except FloodWaitError:
                raise
            except Exception:
                logger.debug("export invite failed for %s", chat_id, exc_info=True)

        if is_group:
            key = "owned_group_links" if creator else "admin_group_links"
        else:
            key = "owned_channel_links" if creator else "admin_channel_links"
        result[key].append(entry)

    for rows in result.values():
        rows.sort(key=lambda item: (
            -int(item.get("participants") or 0),
            str(item.get("title") or ""),
        ))
    return result


async def fetch_saved_total(client: Any) -> Optional[int]:
    result = await client.get_messages("me", 0)
    total = getattr(result, "total", None)
    if total is None:
        try:
            return len(result or [])
        except TypeError:
            return None
    return int(total)


async def fetch_authorizations(client: Any) -> Dict[str, int]:
    result = await client(GetAuthorizationsRequest())
    rows = list(getattr(result, "authorizations", []) or [])
    return {
        "active_sessions_count": len(rows),
        "other_sessions_count": sum(1 for row in rows if not getattr(row, "current", False)),
    }


async def fetch_messages_summary(
    client: Any,
    dialogs: List[Any],
    my_id: int,
    *,
    sample: int = 100,
    max_dialogs: int = 50,
    pause: bool = True,
) -> Dict[str, Any]:
    """Bounded message/media summary.

    ``messages_total`` is exact for the sampled dialogs and marked partial when
    the account has more dialogs than ``max_dialogs``.  Media and outgoing
    counts come from a bounded sample, never a full history crawl.
    """
    ordered = sorted(
        dialogs,
        key=lambda chat: getattr(chat, "date", None) or datetime.min.replace(tzinfo=timezone.utc),
        reverse=True,
    )
    sampled = 0
    messages_total = 0
    outgoing = 0
    media = {"photo": 0, "video": 0, "doc": 0, "voice": 0}
    messages_seen = 0

    for chat in ordered:
        if getattr(chat, "id", None) == my_id or getattr(chat, "id", None) == 777000:
            continue
        if sampled >= max_dialogs:
            break
        entity = getattr(chat, "entity", None)
        try:
            total_list = await client.get_messages(entity, 0)
            messages_total += int(getattr(total_list, "total", 0) or 0)
        except Exception:
            logger.debug("message total failed for %s", getattr(chat, "id", "?"), exc_info=True)
        sampled += 1

        if messages_seen < sample * max_dialogs:
            try:
                batch = await client.get_messages(entity, limit=sample)
            except Exception:
                batch = []
            for message in batch or []:
                messages_seen += 1
                if getattr(message, "out", False):
                    outgoing += 1
                kind = media_kind(message)
                if kind in media:
                    media[kind] += 1

        if pause:
            low, high = config.DIALOG_INTERVAL
            await asyncio.sleep((low + high) / 2)

    media_total = sum(media.values())
    return {
        "messages_total": messages_total,
        "messages_outgoing": outgoing,
        "messages_sampled": True,
        "messages_sample_size": messages_seen,
        "dialogs_sampled": sampled,
        "messages_total_partial": len(dialogs) > sampled,
        "media_total": media_total,
        "media_photo": media["photo"],
        "media_video": media["video"],
        "media_doc": media["doc"],
        "media_voice": media["voice"],
    }


async def fetch_pii(client: Any, keywords: Optional[List[str]] = None,
                    limit: Optional[int] = None) -> Dict[str, int]:
    """Count PII keyword hits in Saved Messages (content is never stored here)."""
    words = keywords if keywords is not None else config.pii_keywords()
    max_items = int(limit or config.SAVED_SCAN_LIMIT)
    hits = 0
    doc_ids: set = set()
    for word in words:
        try:
            batch = await client.get_messages("me", limit=max_items, search=word)
        except Exception:
            logger.debug("Saved Messages search failed for %r", word, exc_info=True)
            continue
        for message in batch or []:
            message_id = getattr(message, "id", None)
            if message_id is not None:
                doc_ids.add(message_id)
            hits += 1
    return {"pii_hits": hits, "pii_docs": len(doc_ids)}


async def probe_spambot(client: Any, *, enabled: bool,
                        db_spam_until: Any = None) -> Dict[str, Optional[str]]:
    """Return ``spambot_status`` and ``restricted_until``.

    With ``enabled=False`` the last known DB park is used and no message is
    sent.  With ``enabled=True`` the only write in this package happens:
    ``/start`` to @SpamBot.
    """
    until = iso(db_spam_until)
    if not enabled:
        active = bool(until) and _is_future(until)
        return {
            "spambot_status": "limited" if active else "unknown",
            "restricted_until": until,
        }

    await client.send_message("SpamBot", "/start")
    await asyncio.sleep(4)
    reply = ""
    try:
        async for message in client.iter_messages("SpamBot", limit=5):
            if getattr(message, "out", False):
                continue
            reply = (getattr(message, "message", None) or "").strip()
            if reply:
                break
    except Exception:
        return {"spambot_status": "unknown", "restricted_until": None}
    return {
        "spambot_status": classify_spambot_reply(reply),
        "restricted_until": parse_restricted_until(reply),
    }


def _is_future(value: Any) -> bool:
    parsed = parse_datetime(value)
    if not parsed:
        return True  # unparseable restriction phrase -> treat as active
    return parsed > datetime.now(timezone.utc)
