#!/usr/bin/env python3
"""
Filename: adder.py
Batched invites, preflight, wall handling, daily caps, PeerFlood ladder.
"""

import os
import sys
import time
import asyncio
import random
import logging
import hashlib
from collections import deque
from contextlib import asynccontextmanager
from typing import List, Dict, Optional, Any, Tuple, AsyncIterator, Set
from datetime import datetime, timedelta

from telethon import TelegramClient
from telethon.tl.functions.channels import (
    InviteToChannelRequest, JoinChannelRequest, GetFullChannelRequest,
    ToggleJoinRequestRequest,
)
from telethon.tl.functions.messages import (
    ImportChatInviteRequest, CheckChatInviteRequest, GetFullChatRequest,
    ExportChatInviteRequest,
)
from telethon.tl.functions.contacts import (
    AddContactRequest, DeleteContactsRequest, ImportContactsRequest,
)
from telethon.tl.types import (
    InputPeerChannel, InputPeerUser, InputUser, InputPhoneContact,
    InputUserSelf,
)
from telethon.errors import (
    UserPrivacyRestrictedError, UserAlreadyParticipantError,
    FloodWaitError, PeerFloodError, UserIdInvalidError, MessageNotModifiedError,
    UserNotMutualContactError,
    AuthKeyUnregisteredError, SessionRevokedError,
    UserDeactivatedError, UserDeactivatedBanError,
    UsersTooMuchError, ChatWriteForbiddenError,
    ChatAdminInviteRequiredError, ChatAdminRequiredError,
    ChannelsTooMuchError,
)
from telethon.errors.rpcbaseerrors import RPCError as TelethonRPCError

try:
    from telethon.errors import UserBannedInChannelError
except ImportError:
    UserBannedInChannelError = None
try:
    from telethon.errors import ChatMemberAddFailedError
except ImportError:
    ChatMemberAddFailedError = None
try:
    from telethon.errors import ChannelPrivateError
except ImportError:
    ChannelPrivateError = None
try:
    from telethon.errors import FloodPremiumWaitError
except ImportError:
    FloodPremiumWaitError = None


def _invite_error_blob(exc: BaseException) -> str:
    return f"{type(exc).__name__} {exc}".upper()


def _is_chat_member_add_failed(exc: BaseException) -> bool:
    """Telegram 400 CHAT_MEMBER_ADD_FAILED is a per-member skip, not a campaign crash.

    Telethon's class name is ChatMemberAddFailedError; the RPC text is
    CHAT_MEMBER_ADD_FAILED. Matching only the type name used to miss it,
    re-raise, and kill every worker via asyncio.gather.
    """
    blob = _invite_error_blob(exc)
    return (
        "CHAT_MEMBER_ADD_FAILED" in blob
        or "CHATMEMBERADDFAILED" in blob
        or (ChatMemberAddFailedError is not None and isinstance(exc, ChatMemberAddFailedError))
    )


def _batch_letter(index: int) -> str:
    n = max(0, int(index)) + 1
    out = ""
    while n:
        n, rem = divmod(n - 1, 26)
        out = chr(65 + rem) + out
    return out or "A"


def _is_user_banned_in_channel(exc: BaseException) -> bool:
    blob = _invite_error_blob(exc)
    return (
        "USER_BANNED_IN_CHANNEL" in blob
        or (UserBannedInChannelError is not None and isinstance(exc, UserBannedInChannelError))
    )


def _is_dead_session_exception(exc: BaseException) -> bool:
    """True when Telegram auth is gone. Not PeerFlood, not a chat ban, not a blip."""
    blob = f"{type(exc).__name__} {exc}".lower()
    if "unauthorized/dead" in blob or "session unauthorized" in blob:
        return True
    try:
        return classify_exception(exc).is_quarantinable
    except Exception:
        return False


def _is_target_chat_stop(exc: BaseException) -> bool:
    """This account cannot write/add in THIS chat. Session is not dead."""
    if ChannelPrivateError is not None and isinstance(exc, ChannelPrivateError):
        return True
    if _is_user_banned_in_channel(exc):
        return True
    blob = _invite_error_blob(exc)
    compact = blob.replace("_", "").replace(" ", "")
    return any(token in compact for token in (
        "CHANNELPRIVATE", "CHATWRITEFORBIDDEN", "CHATADMINREQUIRED",
    ))


def _is_session_disconnect_error(exc: BaseException) -> bool:
    blob = _invite_error_blob(exc)
    compact = blob.replace("_", " ")
    return any(token in compact for token in (
        "DISCONNECTED", "CONNECTIONRESET", "CONNECTION RESET",
        "WINERROR 64", "NETWORK NAME IS NO LONGER AVAILABLE",
        "CANNOT SEND REQUESTS WHILE DISCONNECTED",
    ))


def _is_add_restriction_error(exc: BaseException) -> bool:
    """PeerFlood or chat-ban: retry once, then 24h rest for this account."""
    if isinstance(exc, PeerFloodError):
        return True
    blob = _invite_error_blob(exc)
    if "PEER_FLOOD" in blob or "PEERFLOOD" in blob:
        return True
    return _is_user_banned_in_channel(exc)


class ContactUnresolvedError(ValueError):
    """This member has no usable identity on THIS adder session. Not an account fault."""


def scraper_username(member: Optional[dict]) -> str:
    """Public scraper @username only. Empty means no @handle (user_id may still exist)."""
    uname = str((member or {}).get("username", "") or "").strip().lstrip("@").strip()
    if not uname or uname.lower() in ("none", "null"):
        return ""
    # Telegram @handles must contain a letter. All-digit values are user_ids
    # or phones dumped into the username field — not resolvable via get_input_entity.
    if not any(c.isalpha() for c in uname):
        return ""
    return uname


def _member_phone(member: Optional[dict]) -> str:
    """Real phone digits for ImportContacts. Never treat user_id as a phone."""
    for key in ("phone", "phone_number", "mobile"):
        raw = str((member or {}).get(key) or "").strip()
        digits = "".join(c for c in raw if c.isdigit())
        if 10 <= len(digits) <= 15:
            return digits
    raw = str((member or {}).get("username") or "").strip().lstrip("@")
    if raw and not any(c.isalpha() for c in raw):
        digits = "".join(c for c in raw if c.isdigit())
        if 10 <= len(digits) <= 15:
            return digits
    return ""


def _is_contact_id_invalid(exc: BaseException) -> bool:
    blob = _invite_error_blob(exc)
    compact = blob.replace("_", "").replace(" ", "")
    return (
        "CONTACTIDINVALID" in compact
        or "PROVIDED CONTACT ID IS INVALID" in blob
    )


def _as_input_user(entity: Any) -> Optional[InputUser]:
    if entity is None:
        return None
    if isinstance(entity, InputUser):
        return entity
    if isinstance(entity, InputPeerUser):
        return InputUser(int(entity.user_id), int(entity.access_hash))
    user_id = getattr(entity, "user_id", None)
    if user_id is None:
        user_id = getattr(entity, "id", None)
    access_hash = getattr(entity, "access_hash", None)
    if user_id is None or access_hash is None:
        return None
    try:
        return InputUser(int(user_id), int(access_hash))
    except (TypeError, ValueError):
        return None


def _member_contact_name(member: Optional[dict]) -> str:
    uname = scraper_username(member)
    if uname:
        return uname[:64]
    uid = str((member or {}).get("user_id", "") or "").strip()
    return (uid or "user")[:64]


def plan_adder_accounts(
    member_count: int,
    available_accounts: int,
    members_per_account: int = 30,
) -> int:
    """Use ceil(members/30) accounts — never more than are available."""
    if member_count <= 0 or available_accounts <= 0:
        return 0
    per = max(1, int(members_per_account))
    needed = (int(member_count) + per - 1) // per
    return min(int(available_accounts), max(1, needed))


# ────────────────────────────────────────────────────────────────
# BATCHED ADD & PREFLIGHT HELPERS
# ────────────────────────────────────────────────────────────────
BURST = 4
BURST_PAUSE = (40, 90)
DEEP_PAUSE_EVERY = 10
DEEP_PAUSE = (240, 480)
MAX_INVITE_PER_CALL = 10


async def preflight_group(client, peer) -> Dict[str, Any]:
    """Preflight check for a group before any account starts.
    Returns: {can_add, member_count, invite_link, is_channel, full_chat}
    """
    try:
        if isinstance(peer, InputPeerChannel):
            full = await client(GetFullChannelRequest(peer))
            chat = full.full_chat
            is_channel = True
        else:
            full = await client(GetFullChatRequest(peer))
            chat = full.full_chat
            is_channel = False

        member_count = getattr(chat, "participants_count", 0)
        join_request = getattr(chat, "join_request", False)
        can_add = not join_request

        return {
            "can_add": can_add,
            "member_count": member_count,
            "invite_link": "",
            "is_channel": is_channel,
            "full_chat": chat,
        }
    except Exception as e:
        logger.error(f"Preflight failed for {peer}: {e}")
        return {"can_add": False, "member_count": 0, "invite_link": "", "is_channel": False, "full_chat": None, "error": str(e)}


async def add_batch(client, peer, users: List[Dict[str, Any]], base_cid: int) -> set:
    """
    Batch invite up to MAX_INVITE_PER_CALL users via ImportContacts + InviteToChannel.
    users: list of dicts with phone, first_name, last_name
    base_cid: monotonic client_id base (int(time.time()) % 2**31)
    Returns: set of Telegram user_ids actually added
    """
    if not users:
        return set()

    contacts = [
        InputPhoneContact(
            client_id=base_cid + i,
            phone=u.get("phone", ""),
            first_name=u.get("first_name", "") or "Friend",
            last_name=u.get("last_name", "") or "",
        )
        for i, u in enumerate(users)
    ]

    res = await client(ImportContactsRequest(contacts))

    uid_by_cid = {ic.client_id: ic.user_id for ic in res.imported}
    hash_by_uid = {u.id: u.access_hash for u in res.users if u.access_hash}

    inputs = []
    cids = []
    for i, u in enumerate(users):
        cid = base_cid + i
        uid = uid_by_cid.get(cid)
        if uid and uid in hash_by_uid:
            inputs.append(InputUser(uid, hash_by_uid[uid]))
            cids.append(cid)

    if not inputs:
        # Clean up any imported contacts
        if res.users:
            await client(DeleteContactsRequest(
                id=[InputUser(u.id, u.access_hash) for u in res.users if u.access_hash]
            ))
        return set()

    try:
        upd = await client(InviteToChannelRequest(peer, inputs))
    except Exception:
        # Clean up on failure
        await client(DeleteContactsRequest(
            id=[InputUser(u.id, u.access_hash) for u in res.users if u.access_hash]
        ))
        raise

    added = set()
    try:
        # InviteToChannelRequest returns messages.InvitedUsers, whose
        # .updates is itself an Updates object (NOT a list) — the actual
        # update list is upd.updates.updates. Iterating upd.updates
        # directly raises TypeError: 'Updates' object is not iterable.
        upd_list = getattr(getattr(upd, "updates", None), "updates", None)
        if upd_list is None:
            upd_list = getattr(upd, "updates", []) or []
        for x in upd_list:
            act = getattr(x, "action", None)
            # MessageActionChatAddUser carries .users (list of Telegram user ids)
            if hasattr(act, "users"):
                added.update(int(getattr(u, "id", u)) for u in act.users)
    except Exception:
        added = set()
    if not added:
        # No parseable add actions: everyone invited except the invitees
        # Telegram explicitly reports as missing.
        missing_ids = {
            int(getattr(m, "user_id", 0) or 0)
            for m in (getattr(upd, "missing_invitees", None) or [])
        }
        added = {inp.user_id for inp in inputs} - missing_ids

    # Delete imported contacts
    await client(DeleteContactsRequest(
        id=[InputUser(u.id, u.access_hash) for u in res.users if u.access_hash]
    ))

    return added


async def handle_wall_hit(client, peer, is_channel: bool, group_meta: Dict, db,
                          source_group: str = "") -> str:
    """Handle 200-member wall: export invite link, toggle approval mode, queue next-day link job."""
    peer_id = getattr(peer, "channel_id", None) or getattr(peer, "chat_id", None)
    try:
        link_obj = await client(ExportChatInviteRequest(peer))
        invite_link = getattr(link_obj, "link", "") or ""
    except Exception as e:
        logger.error(f"Failed to export invite link: {e}")
        invite_link = ""

    # If admin, try to enable approval mode (lower friction than link)
    try:
        if is_channel:
            await client(ToggleJoinRequestRequest(peer, enabled=True))
    except Exception:
        pass

    group_meta["wall_hit_at"] = time.time()
    group_meta["invite_link"] = invite_link
    group_meta["can_add"] = False

    # Queue next-day link job (context = source_group handle for link_targets)
    try:
        if peer_id:
            due_day = (datetime.utcnow() + timedelta(days=1)).strftime("%Y-%m-%d")
            await asyncio.to_thread(db.queue_link_job, peer_id, invite_link, due_day, source_group)
            logger.info(f"LINK_JOB_QUEUED | group={peer_id} | due={due_day} | link={invite_link[:50]}...")
    except Exception as e:
        logger.error(f"LINK_JOB_QUEUE_FAILED | {e}")

    # Persist group meta
    if peer_id:
        await asyncio.to_thread(db.upsert_group_meta, peer_id, group_meta)

    return invite_link


def variant_text(base_text: str, fp_seed: str, idx: int) -> str:
    """Deterministic text variant per account+target."""
    suffixes = ["", " 🙂", "\n\n—", " 👍", "\n\nDM for details", " ✨"]
    n = int(hashlib.sha256(f"{fp_seed}:{idx}".encode()).hexdigest(), 16)
    return base_text + suffixes[n % len(suffixes)]


def make_client_id(base: int, index: int) -> int:
    """Monotonic client_id per account: (timestamp % 2**31) + batch_index."""
    return (base + index) & 0x7FFFFFFF


# ────────────────────────────────────────────────────────────────
# BATCHED WORKER (replaces single-invite loop)
# ────────────────────────────────────────────────────────────────
async def run_batched_adder_worker(
    worker_account: Dict,
    members_queue: asyncio.Queue,
    db,
    adder_state,
    direct_fall: bool,
    target_peer,
    group_meta: Dict,
    fp_seed: str,
    update_callback,
    rest_callback=None,
) -> Tuple[int, bool]:
    """
    Batched adder worker: processes queue in batches of up to MAX_INVITE_PER_CALL.
    Returns (added_count, needs_replace).
    """
    added_here = 0
    needs_replace = False
    client = worker_account["client"]
    clean_phone = worker_account["clean_phone"]
    fp_seed = fp_seed or ""
    base_cid_base = int(time.time()) & 0x7FFFFFFF
    batch_index = 0
    ops_since_deep_pause = 0

    # Compute day_key once per run (never recompute mid-run)
    day_key = datetime.utcnow().strftime("%Y-%m-%d")

    async def _requeue_remaining(batch_members, batch_uids, added_ids):
        """Put back original member dicts that were not actually added."""
        for m, uid_s in zip(batch_members, batch_uids):
            try:
                done = int(uid_s) in added_ids
            except (TypeError, ValueError):
                done = False
            if not done:
                await members_queue.put(m)

    # Check job lock - one job type per account per day
    if not await asyncio.to_thread(db.take_job_lock, clean_phone, "add", day_key):
        logger.warning(f"ADDER_JOB_LOCK_DENIED | {clean_phone} | already locked for today")
        await update_callback(f"⏸️ {clean_phone}: Already running another job today")
        return 0, False

    # Check daily cap at start
    if not await asyncio.to_thread(db.check_daily_cap, clean_phone, day_key, "adds"):
        logger.warning(f"ADDER_DAILY_CAP_EXCEEDED | {clean_phone}")
        await update_callback(f"⏸️ {clean_phone}: Daily add cap reached")
        return 0, True

    try:
        while True:
            # Check daily cap periodically
            if added_here > 0 and added_here % 10 == 0:
                if not await asyncio.to_thread(db.check_daily_cap, clean_phone, day_key, "adds"):
                    logger.warning(f"ADDER_DAILY_CAP_EXCEEDED mid-run | {clean_phone}")
                    break

            # Collect batch
            batch = []
            batch_uids = []
            batch_members = []
            for _ in range(MAX_INVITE_PER_CALL):
                try:
                    member = members_queue.get_nowait()
                except asyncio.QueueEmpty:
                    break

                phone = _member_phone(member)
                if not phone:
                    logger.warning(f"ADDER_SKIP_NO_PHONE | {clean_phone} | {member.get('user_id')}")
                    await asyncio.to_thread(
                        db.log_addition_state, str(member.get("user_id", "")), 
                        scraper_username(member), "invalid_identity"
                    )
                    continue

                batch.append({
                    "phone": phone,
                    "first_name": (member.get("first_name") or "Friend")[:32],
                    "last_name": (member.get("last_name") or "")[:32],
                })
                batch_uids.append(str(member.get("user_id", "")))
                batch_members.append(member)

            if not batch:
                break

            # Process batch
            base_cid = make_client_id(base_cid_base, batch_index)
            batch_index += 1

            added_ids = set()
            try:
                added_ids = await add_batch(client, target_peer, batch, base_cid)
                added = len(added_ids)
                added_here += added

                # Log successes — ONLY users actually added in this batch
                for uid, m in zip(batch_uids, batch_members):
                    try:
                        ok = int(uid) in added_ids
                    except (TypeError, ValueError):
                        ok = False
                    if ok:
                        await asyncio.to_thread(
                            db.log_addition_state, uid, scraper_username(m), "success_added")

                # Enforce daily cap: increment, then re-check and stop at cap
                if added:
                    await asyncio.to_thread(db.increment_ops, clean_phone, day_key, added)
                    if not await asyncio.to_thread(db.check_daily_cap, clean_phone, day_key, "adds"):
                        logger.warning(f"ADDER_DAILY_CAP_HIT | {clean_phone} | added={added_here}")
                        break

                if adder_state:
                    adder_state.completed += added
                    # Note: api_delay not available in batched mode

                # Member-count alone is not a wall (large supergroups are
                # addable by members/admins depending on Telegram's own
                # rules). The real wall signal is UsersTooMuchError from
                # InviteToChannelRequest, handled below.
                group_meta["member_count"] = group_meta.get("member_count", 0) + added

                # Pacing
                ops_since_deep_pause += 1
                if ops_since_deep_pause >= DEEP_PAUSE_EVERY:
                    sleep_time = random.uniform(*DEEP_PAUSE)
                    logger.info(f"ADDER_DEEP_PAUSE | {clean_phone} | {sleep_time:.0f}s")
                    if adder_state:
                        adder_state.total_delay_sum += sleep_time
                    await asyncio.sleep(sleep_time)
                    ops_since_deep_pause = 0
                else:
                    sleep_time = random.uniform(*BURST_PAUSE)
                    if adder_state:
                        adder_state.total_delay_sum += sleep_time
                    await asyncio.sleep(sleep_time)

            except UsersTooMuchError:
                # Wall hit
                await handle_wall_hit(client, target_peer, group_meta.get("is_channel", True), group_meta, db)
                logger.warning(f"ADDER_WALL_HIT_EXC | group={target_peer}")
                # Requeue unprocessed batch members
                await _requeue_remaining(batch_members, batch_uids, added_ids)
                # Account returns to pool for next group
                break

            except FloodWaitError as fl_err:
                seconds = int(getattr(fl_err, "seconds", 0) or 0)
                # Requeue unprocessed batch members
                await _requeue_remaining(batch_members, batch_uids, added_ids)
                if 0 < seconds <= CONFIG.get("ADDER_SHORT_FLOOD_WAIT", 30):
                    wait = seconds + random.uniform(1, 5)
                    logger.warning(f"ADDER_FLOOD_WAIT | {clean_phone} | sleep={wait:.0f}s")
                    if adder_state:
                        adder_state.total_delay_sum += wait
                    await asyncio.sleep(wait)
                    continue
                needs_replace = True
                if rest_callback is not None:
                    await rest_callback(clean_phone, f"FloodWait({seconds}s)")
                else:
                    logger.warning(f"ADDER_FLOOD_WAIT_PARK | {clean_phone} | no rest callback wired")
                break

            except ADDER_ACCOUNT_STOP_ERRORS as fl_err:
                # PeerFloodError, ChannelsTooMuchError
                logger.warning(f"ADDER_PEER_FLOOD_STOP | {clean_phone} | err={type(fl_err).__name__}: {fl_err}")
                await _requeue_remaining(batch_members, batch_uids, added_ids)
                stage = await on_peer_flood(db, clean_phone)
                if stage >= 2:
                    await spambot_check(client)
                    await appeal_if_stage2(db, client, clean_phone)
                needs_replace = True
                break

            except ADDER_PAIR_STOP_ERRORS as fl_err:
                # UserBannedInChannel, ChatWriteForbidden - drop group for this account only
                await _requeue_remaining(batch_members, batch_uids, added_ids)
                if _is_user_banned_in_channel(fl_err):
                    logger.warning(f"ADDER_USER_BANNED_IN_CHANNEL | {clean_phone} | dropping group")
                else:
                    logger.warning(f"ADDER_CHAT_WRITE_FORBIDDEN | {clean_phone} | dropping group")
                # Account stays eligible, just stop this group
                break

            except (ChatAdminInviteRequiredError, ChatAdminRequiredError) as e:
                # Preflight should have caught this, but handle anyway
                logger.error(f"ADDER_INVITE_FORBIDDEN | {clean_phone} | {type(e).__name__}")
                await _requeue_remaining(batch_members, batch_uids, added_ids)
                needs_replace = True
                break

            except Exception as e:
                logger.error(f"ADDER_BATCH_ERROR | {clean_phone} | {type(e).__name__}: {e}")
                await _requeue_remaining(batch_members, batch_uids, added_ids)
                if "CONTACT_ID_INVALID" in str(e).upper():
                    raise
                needs_replace = True
                break

    except asyncio.CancelledError:
        raise
    except Exception as e:
        logger.error(f"ADDER_WORKER_CRASH | {clean_phone} | {type(e).__name__}: {e}")
        needs_replace = True

    return added_here, needs_replace


async def run_simple_adder_worker(
    worker_account: Dict,
    members_queue: asyncio.Queue,
    db,
    adder_state,
    target_peer,
    group_meta: Dict,
    update_callback,
    rest_callback=None,
) -> Tuple[int, bool]:
    """Simple single-invite worker (username-first, like the classic
    tsadder/usradder process) inside the scalable Bot-master wrapper.

    Per member: resolve @username -> one InviteToChannelRequest -> ignore
    the response body -> log outcome -> human pacing. Username-only: no
    phonebook/ImportContacts path in regular mode. PeerFlood goes through
    the flood.py ladder (24h/72h/quarantine) refined by @SpamBot, and a
    previously-flooded account is re-probed via SpamBot before its first
    invite so a still-limited account never wastes a flood cycle.
    Returns (added, needs_replace).
    """
    added_here = 0
    needs_replace = False
    client = worker_account["client"]
    clean_phone = worker_account["clean_phone"]
    day_key = datetime.utcnow().strftime("%Y-%m-%d")
    cfg = globals().get("CONFIG") or {}
    human_interval = tuple(cfg.get("ADDER_HUMAN_ADD_INTERVAL", (25, 45)))
    short_flood = max(1, int(cfg.get("ADDER_SHORT_FLOOD_WAIT", 30)))

    async def _sleep(seconds: float) -> None:
        if adder_state:
            adder_state.total_delay_sum += seconds
        if seconds > 0:
            await asyncio.sleep(seconds)

    # Job lock + daily cap, same rules as the batched worker.
    if not await asyncio.to_thread(db.take_job_lock, clean_phone, "add", day_key):
        logger.warning(f"ADDER_JOB_LOCK_DENIED | {clean_phone} | already locked for today")
        return 0, False
    if not await asyncio.to_thread(db.check_daily_cap, clean_phone, day_key, "adds"):
        logger.warning(f"ADDER_DAILY_CAP_EXCEEDED | {clean_phone}")
        return 0, True

    # ── Spam re-entry probe ──
    # get_me() proves authorization, NOT freedom from PeerFlood limits.
    # If this account has a flood record (stage>0), ask @SpamBot before
    # the first invite: still limited -> extend the rest to SpamBot's
    # stated expiry and skip the account this run (no wasted flood);
    # clean -> clear the until marker and proceed.
    async def _db_call(fn, *a):
        import inspect as _inspect
        if _inspect.iscoroutinefunction(fn):
            return await fn(*a)
        return await asyncio.to_thread(fn, *a)

    try:
        _get_flood = getattr(db, "get_flood", None)
        if callable(_get_flood):
            _fdoc = await _db_call(_get_flood, clean_phone) or {}
            if int(_fdoc.get("stage", 0) or 0) > 0:
                _status, _until = await spambot_status(client)
                if _status == "limited":
                    # Escalate the ladder (stage up) and park until the
                    # later of SpamBot's date and the new stage duration.
                    try:
                        _new_stage = await note_still_limited(db, clean_phone, _until)
                    except Exception as _ns_exc:
                        logger.warning(f"ADDER_SPAM_STILL_LIMITED_LADDER_FAILED | {clean_phone} | {type(_ns_exc).__name__}: {_ns_exc}")
                        _new_stage = int(_fdoc.get("stage", 0) or 0)
                        if rest_callback is not None:
                            await rest_callback(clean_phone, "PeerFloodError")
                    logger.warning(
                        f"ADDER_SPAM_STILL_LIMITED | {clean_phone} | stage={_new_stage} "
                        f"| spambot_until={_until} | skipping account (no invite attempted)")
                    return 0, True
                if _status == "clean":
                    _set_flood = getattr(db, "set_flood", None)
                    if callable(_set_flood):
                        _fdoc = dict(_fdoc)
                        _fdoc.pop("until", None)
                        _fdoc.pop("spambot_limited", None)
                        _fdoc["last_spam_ok_at"] = time.time()
                        await _db_call(_set_flood, clean_phone, _fdoc)
                    logger.info(f"ADDER_SPAM_CLEARED | {clean_phone} | SpamBot reports clean")
    except Exception as _probe_exc:
        logger.debug(f"ADDER_SPAM_PROBE_SKIP | {clean_phone} | {type(_probe_exc).__name__}: {_probe_exc}")

    pending_retry = None
    while True:
        if pending_retry is not None:
            member = pending_retry
            pending_retry = None
        else:
            try:
                member = members_queue.get_nowait()
            except asyncio.QueueEmpty:
                break

        uname = scraper_username(member)
        uid = str(member.get("user_id", "") or "").strip()

        try:
            if uname:
                target_user = await client.get_input_entity(uname)
            else:
                # Username-only regular mode: no ImportContacts fallback.
                logger.warning(f"ADDER_SKIP_NO_USERNAME | {clean_phone} | {uid}")
                await asyncio.to_thread(db.log_addition_state, uid, uname, "invalid_identity")
                continue

            # Single invite; response body intentionally not parsed.
            await client(InviteToChannelRequest(target_peer, [target_user]))

            added_here += 1
            await asyncio.to_thread(db.log_addition_state, uid, uname, "success_added")
            await asyncio.to_thread(db.increment_ops, clean_phone, day_key, 1)
            if adder_state:
                adder_state.completed += 1
            logger.info(
                "ADDER_MEMBER_ADDED | account=%s | username=%s | total=%s",
                clean_phone, uname or uid, added_here,
            )

            if not await asyncio.to_thread(db.check_daily_cap, clean_phone, day_key, "adds"):
                logger.warning(f"ADDER_DAILY_CAP_HIT | {clean_phone} | added={added_here}")
                break

            group_meta["member_count"] = group_meta.get("member_count", 0) + 1

            await _sleep(random.uniform(*human_interval))

        except UsersTooMuchError:
            await handle_wall_hit(client, target_peer, group_meta.get("is_channel", True), group_meta, db, group_meta.get("source_group", ""))
            logger.warning(f"ADDER_WALL_HIT | group={target_peer} | err=UsersTooMuchError | link={group_meta.get('invite_link', '')[:50]}...")
            await members_queue.put(member)
            break
        except UserPrivacyRestrictedError:
            await asyncio.to_thread(db.log_addition_state, uid, uname, "privacy_restricted")
            await _sleep(random.uniform(3, 6))
        except UserAlreadyParticipantError:
            await asyncio.to_thread(db.log_addition_state, uid, uname, "already_member")
            await _sleep(random.uniform(1.5, 3.5))
        except FloodWaitError as fl_err:
            seconds = int(getattr(fl_err, "seconds", 0) or 0)
            if 0 < seconds <= short_flood:
                pending_retry = member
                logger.warning(f"ADDER_FLOOD_WAIT | {clean_phone} | sleep={seconds}s then retry same member")
                await _sleep(seconds + random.uniform(1, 5))
                continue
            logger.warning(f"ADDER_FLOOD_STOP | {clean_phone} | err=FloodWaitError({seconds}s) | member requeued, account rested")
            await members_queue.put(member)
            needs_replace = True
            if rest_callback is not None:
                await rest_callback(clean_phone, f"FloodWait({seconds}s)")
            break
        except PeerFloodError as fl_err:
            logger.warning(f"ADDER_PEER_FLOOD_STOP | {clean_phone} | err=PeerFloodError: {fl_err} | member requeued, flood ladder applied")
            await members_queue.put(member)
            needs_replace = True
            try:
                await handle_peer_flood(db, client, clean_phone)
            except Exception as _hf_exc:
                logger.warning(f"ADDER_PEER_FLOOD_LADDER_FAILED | {clean_phone} | {type(_hf_exc).__name__}: {_hf_exc} | falling back to 24h rest")
                if rest_callback is not None:
                    await rest_callback(clean_phone, "PeerFloodError")
            break
        except ChannelsTooMuchError as fl_err:
            logger.warning(f"ADDER_CHANNELS_TOO_MUCH_STOP | {clean_phone} | err=ChannelsTooMuchError: {fl_err} | member requeued, account rested 24h")
            await members_queue.put(member)
            needs_replace = True
            if rest_callback is not None:
                await rest_callback(clean_phone, "ChannelsTooMuchError")
            break
        except (UserIdInvalidError, ValueError):
            await asyncio.to_thread(db.log_addition_state, uid, uname, "invalid_identity")
            continue
        except UserNotMutualContactError:
            await asyncio.to_thread(db.log_addition_state, uid, uname, "not_mutual_contact")
            await _sleep(random.uniform(1.5, 3.5))
        except TelethonRPCError as rpc_err:
            if _is_chat_member_add_failed(rpc_err):
                await asyncio.to_thread(db.log_addition_state, uid, uname, "add_failed")
                logger.info(f"ADDER_MEMBER_SKIP | CHAT_MEMBER_ADD_FAILED | identity={uname or uid}")
                continue
            if _is_target_chat_stop(rpc_err):
                logger.warning(f"ADDER_ACCOUNT_SKIP_CHAT | {clean_phone} | err={type(rpc_err).__name__} | parked this target")
                await members_queue.put(member)
                break
            if _is_add_restriction_error(rpc_err):
                logger.warning(f"ADDER_PEER_FLOOD_STOP | {clean_phone} | err={type(rpc_err).__name__} | member requeued, account rested 24h")
                await members_queue.put(member)
                needs_replace = True
                if rest_callback is not None:
                    await rest_callback(clean_phone, type(rpc_err).__name__)
                break
            await asyncio.to_thread(db.log_addition_state, uid, uname, "rpc_skip")
            logger.info(f"ADDER_MEMBER_SKIP | rpc={type(rpc_err).__name__} | identity={uname or uid}")
            continue
        except Exception as crash:
            if _is_add_restriction_error(crash):
                logger.warning(f"ADDER_PEER_FLOOD_STOP | {clean_phone} | err={type(crash).__name__} | member requeued, account rested 24h")
                await members_queue.put(member)
                needs_replace = True
                if rest_callback is not None:
                    await rest_callback(clean_phone, type(crash).__name__)
                break
            if _is_target_chat_stop(crash):
                logger.warning(f"ADDER_ACCOUNT_SKIP_CHAT | {clean_phone} | err={type(crash).__name__} | parked this target")
                await members_queue.put(member)
                break
            if _is_session_disconnect_error(crash):
                logger.warning(f"ADDER_SESSION_DISCONNECT | {clean_phone} | err={type(crash).__name__}: {crash} | member requeued")
                await members_queue.put(member)
                needs_replace = True
                break
            logger.warning(f"ADDER_MEMBER_ERROR | {clean_phone} | err={type(crash).__name__}: {crash} | member requeued")
            await members_queue.put(member)
            needs_replace = True
            break

    return added_here, needs_replace


# ────────────────────────────────────────────────────────────────
# ERROR TAXONOMY (per implementation prompt)
# ────────────────────────────────────────────────────────────────
# Only PeerFloodError and ChannelsTooMuchError park the ACCOUNT
# UserBannedInChannelError / ChatWriteForbiddenError park only the PAIR
ADDER_ACCOUNT_STOP_ERRORS = (PeerFloodError, ChannelsTooMuchError)
ADDER_PAIR_STOP_ERRORS = ()
if UserBannedInChannelError is not None:
    ADDER_PAIR_STOP_ERRORS = (UserBannedInChannelError,)
if ChatWriteForbiddenError is not None:
    ADDER_PAIR_STOP_ERRORS = ADDER_PAIR_STOP_ERRORS + (ChatWriteForbiddenError,)

from flood import on_peer_flood, handle_peer_flood, note_still_limited, spambot_check, spambot_status, appeal_if_stage2
from resource_manager import (
    ProxyManager,
    ProxyLeaseManager,
    AccountLeaseManager,
    AccountState,
    TERMINAL_DB_STATUSES,
    ELIGIBLE_DB_STATUSES,
    SessionManager,
    SessionAlreadyOwnedError,
    SessionLifecycleState,
    SessionLease,
    notify_auditor_stop,
    notify_auditor_resume,
)

from config import CONFIG
from database import SuiteDatabase, is_spam_park_active, is_module_rest_active
from exception_classifier import ErrorCategory, classify_exception
from scraper import MemberScraper

logger = logging.getLogger("SuiteAdder")

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")


# ==========================================
# 🛠️ PATCH 1: The Tracker & Variables
# ==========================================
class AdderState:
    def __init__(self, total_target, max_workers):
        self.start_time = time.time()
        self.is_running = True
        
        # Queue metrics
        self.completed = 0
        self.skipped = 0
        self.filtered_no_username = 0
        self.total_target = total_target
        
        # Infra metrics
        self.active_workers = 0
        self.max_workers = max_workers
        self.failures = 0
        self.parked = 0
        
        # Performance metrics
        self.total_delay_sum = 0.0 # Track total delay to calculate average
        self.status_msg = "Running" # Can change to "Completed", "Paused", etc.
        self.resting: List[str] = []  # phones in 24h add-rest, shown as unavailable
        self.accounts_planned = max_workers
        
    def stop(self, status: str = "Completed"):
        self.is_running = False
        self.status_msg = status


# ==========================================
# 🛠️ PATCH 2: The UI Message Generator Function
# ==========================================
def generate_status_ui(state: AdderState) -> str:
    # 1. Calculate Runtime
    elapsed_seconds = max(1, int(time.time() - state.start_time))
    runtime_str = str(timedelta(seconds=elapsed_seconds))
    
    # 2. Queue Math
    remaining = max(0, int(state.total_target) - int(state.completed) - int(state.skipped))
    completion_pct = 0.0
    if state.total_target > 0:
        completion_pct = min(
            100.0,
            (state.completed + state.skipped) / state.total_target * 100,
        )
    filtered_no_username = int(getattr(state, "filtered_no_username", 0) or 0)

    parked = int(getattr(state, "parked", 0) or 0)
    failures = int(state.failures or 0)
    max_workers = max(1, int(state.max_workers or 1))
    if failures > max_workers:
        health = "Critical"
    elif failures > 0 or (parked > 0 and state.completed == 0):
        health = "Warning"
    else:
        health = "Excellent"

    if not state.is_running:
        worker_health_pct = 100 if failures == 0 else max(
            0, int(100 * (1 - failures / max_workers))
        )
    else:
        worker_health_pct = int(100 * state.active_workers / max_workers) 

    # 4. Performance Math (Throughput & Delay)
    elapsed_minutes = elapsed_seconds / 60
    throughput = round(state.completed / elapsed_minutes, 1) if elapsed_minutes > 0 else 0
    
    avg_delay = round(state.total_delay_sum / state.completed, 1) if state.completed > 0 else 0.0

    # 5. ETA Math
    eta_str = "Calculating..."
    if throughput > 0:
        eta_minutes = remaining / throughput
        eta_td = timedelta(minutes=eta_minutes)
        hours, remainder = divmod(eta_td.seconds, 3600)
        minutes, _ = divmod(remainder, 60)
        eta_str = f"{hours:02}h {minutes:02}m"
        if eta_td.days > 0:
            eta_str = f"{eta_td.days}d " + eta_str

    resting_list = list(getattr(state, "resting", None) or [])
    parked_24h = len(resting_list)
    planned = int(getattr(state, "accounts_planned", 0) or state.max_workers or 0)
    if resting_list:
        rest_lines = "\n".join(f"⏸️ {row}" for row in resting_list[-8:])
        resting_block = f"\n{rest_lines}\n────────────────────────────────"
    else:
        resting_block = ""

    # 6. Formatting the Exact UI Structure
    ui = f"""⚙️ Adder Status:
📊 Live Tracking: {state.completed} members added.
👥 Accounts live: {state.active_workers} / {planned}
⏸️ 24h parked: {parked_24h}

🚀 ENTERPRISE MEMBER ADDER

────────────────────────────────
⚡ SYSTEM STATUS

⏱️ Runtime            {runtime_str}
🟢 Status            {state.status_msg}
🛡️ Health           {health}
────────────────────────────────

🎯 QUEUE MANAGEMENT

✅ Completed           {state.completed}
⏭️ Skipped              {state.skipped}
🚫 No username          {filtered_no_username}
⏳ Remaining            {remaining}

📈 Completion           {completion_pct:.1f}%
────────────────────────────────

🏗️ INFRASTRUCTURE

👥 Worker Pool          {state.active_workers} / {planned}
🟢 Worker Health        {worker_health_pct}%
⚠️ Failures             {state.failures}
🅿️ Parked (this target) {parked}
⏸️ 24h parked accounts  {parked_24h}
────────────────────────────────{resting_block}

🚀 PERFORMANCE

⚡ Throughput           {throughput} members/min
⏱️ Average Delay        {avg_delay} sec
🕒 Est. Finish     {eta_str}
────────────────────────────────
🔄 Updated just now"""

    return ui


# ==========================================
# 🛠️ PATCH 3: The Background Monitor Task
# ==========================================
async def status_updater_loop(client, chat_id, message_id, state: AdderState):
    """
    Yeh independent background task hai.
    Main script freeze ho ya block ho, yeh UI refresh karta rahega.
    """
    while state.is_running:
        try:
            new_text = generate_status_ui(state)
            
            # Send the edit request (Update interval: 10 seconds to avoid flood waits)
            await client.edit_message(
                chat_id, message_id, new_text, parse_mode=None,
            )
            
        except MessageNotModifiedError:
            # Telegram throws this if the message hasn't changed. Ignore it safely.
            pass
        except Exception as e:
            logger.warning("ADDER_STATUS_EDIT_FAILED | %s", e)
            
        await asyncio.sleep(10) # ⏳ Wait 10 seconds before next refresh

    # Final UI update immediately after the adder loop finishes
    try:
        final_text = generate_status_ui(state)
        # Update 'Updated just now' to exact completion time
        final_text = final_text.replace("Updated just now", f"Completed at {datetime.now().strftime('%H:%M:%S')}")
        await client.edit_message(chat_id, message_id, final_text, parse_mode=None)
    except Exception:
        pass


class EnterpriseMemberAdder:
    
    def __init__(self, db: SuiteDatabase, proxy_manager: Optional[ProxyManager] = None,
                 proxy_lease_manager=None, session_manager=None, account_lease_manager=None):
        self.db = db
        self.proxy_manager = proxy_manager
        self.proxy_lease_manager = proxy_lease_manager  # 🔥 NEW: Lease manager integration
        self.session_manager = session_manager
        self.account_lease_manager = account_lease_manager
        self.scraper_helper = MemberScraper(db, session_manager=session_manager, account_lease_manager=account_lease_manager)
        self.is_running = False
        self.adder_state: Optional[AdderState] = None # Added for state tracking

        # Telemetry metrics trace trackers
        self.total_added = 0
        self.accounts_down = 0
        self.accounts_acquired = 0
        self.session_contention = 0  # lease contention — NOT real downtime
        self.privacy_skips = 0
        self.flood_drops = 0
        self.chat_parks = 0
        self.total_skipped = 0
        self._batch_index = 0
        self.batch_reports: List[Dict[str, Any]] = []
        self._direct_fall = False

    # ──────────────────────────────────────────────
    # 🔥 ROBUST CLIENT CLEANUP (prevents ghost tasks & Future exception spam)
    # NOTE: intentionally unused — SessionManager owns client teardown; this
    # helper is kept only for emergency manual debugging.
    # ──────────────────────────────────────────────
    @staticmethod
    async def _force_cleanup_client(client: Optional[TelegramClient]) -> None:
        if not client:
            return
        try:
            sender = getattr(client, '_sender', None)
            if sender:
                sender._connecting = False
                
                # 🔥 CRITICAL FIX 1: Cancel MTProtoSender loops
                for loop_name in ['_recv_loop', '_send_loop', '_ping_loop']:
                    task = getattr(sender, loop_name, None)
                    if task and not task.done():
                        task.cancel()
                        try:
                            await task  # Explicitly retrieve exception to silence event loop
                        except (asyncio.CancelledError, Exception):
                            pass
                
                # 🔥 CRITICAL FIX 2: Cancel Connection loops (stops "Task was destroyed" spam)
                connection = getattr(sender, '_connection', None)
                if connection:
                    for loop_name in ['_recv_loop', '_send_loop', '_ping_loop']:
                        task = getattr(connection, loop_name, None)
                        if task and not task.done():
                            task.cancel()
                            try:
                                await task
                            except (asyncio.CancelledError, Exception):
                                pass
                
                # 🔥 CRITICAL FIX 3: Force close raw transport/socket
                transport = getattr(sender, '_transport', None)
                if transport:
                    try:
                        await asyncio.wait_for(transport.close(), timeout=1.0)
                    except Exception:
                        pass
            
            if client.is_connected():
                await asyncio.wait_for(client.disconnect(), timeout=2.0)
        except Exception:
            pass

    async def execute_adding_pipeline(
        self,
        target_group_link: str,
        update_callback,
        adder_state: Optional[AdderState] = None,
        requested_workers: Optional[int] = None,
        direct_fall: bool = False,
    ) -> str:
        """Public entry point: guarantees is_running is reset no matter how the
        run ends (completion, halt, cancellation, or unexpected crash) —
        otherwise the auditor's auto-pause would stay engaged forever.
        The background auditor/recovery is resumed once the adder finishes."""
        try:
            return await self._execute_adding_pipeline_impl(
                target_group_link, update_callback, adder_state, requested_workers,
                direct_fall=direct_fall,
            )
        finally:
            self.is_running = False
            mark_task = getattr(self, "_no_username_mark_task", None)
            if mark_task is not None:
                self._no_username_mark_task = None
                try:
                    await mark_task
                except Exception:
                    pass
            try:
                notify_auditor_resume()
            except Exception:
                pass

    async def _abort_empty_or_unreadable_pool(
        self, fetch_exc: Optional[BaseException] = None,
    ) -> str:
        total = 0
        try:
            count_fn = getattr(self.db, "count_scraped_data", None)
            if callable(count_fn):
                total = int(await count_fn() or 0)
        except Exception:
            total = 0
        if fetch_exc is not None:
            return (
                f"⚠️ **Operation Aborted:** Scraped members DB se read fail "
                f"(`{type(fetch_exc).__name__}`). Collection me `{total}` records hain — "
                f"`/scrape` ki zaroorat nahi. `/addmembers` dubara chalao."
            )
        if total > 0:
            return (
                f"⚠️ **Operation Aborted:** `{total}` scraped members already processed "
                f"(added / already in group / no usable username). "
                f"Naye unused members ke liye `/scrape`."
            )
        return (
            "⚠️ **Operation Aborted:** Scraped members database empty ya already processed hai! "
            "Pehle `/scrape` commands run karein."
        )

    async def _execute_adding_pipeline_impl(
        self,
        target_group_link: str,
        update_callback,
        adder_state: Optional[AdderState] = None,
        requested_workers: Optional[int] = None,
        direct_fall: bool = False,
    ) -> str:

        self.is_running = True
        self.adder_state = adder_state
        self._direct_fall = bool(direct_fall)
        self.total_added = 0
        self.accounts_down = 0
        self.session_contention = 0
        self.privacy_skips = 0
        self.flood_drops = 0
        self.chat_parks = 0
        self.total_skipped = 0
        self.accounts_acquired = 0
        self._batch_index = 0
        self.batch_reports = []
        self._stop_new_batches = False
        self._first_invite_chat_bans = 0
        self._no_username_mark_task = None
        self._skip_next_launch_delay = False
        # The adder owns the pool while running: fully stop the auditor.
        notify_auditor_stop()

        scraped_pool = None
        active_accounts = None
        if self._direct_fall:
            disc = getattr(self.session_manager, "disconnect_all", None)
            if callable(disc):
                try:
                    result = disc()
                    if asyncio.iscoroutine(result):
                        await result
                except Exception as disc_exc:
                    logger.warning("DIRECTFALL_OFFLINE_FAILED | %s", disc_exc)
            offline_bounds = tuple(CONFIG.get("DIRECTFALL_OFFLINE_WAIT", (10, 30)))
            offline_wait = random.uniform(*offline_bounds)
            logger.info(
                "DIRECTFALL_QUIET | all sessions disconnected | wait=%.0fs | auditor stopped",
                offline_wait,
            )
            if self.adder_state is None:
                try:
                    await update_callback(
                        f"Direct-fall: all accounts offline. "
                        f"Quiet window {int(offline_wait)}s."
                    )
                except Exception:
                    pass
            prefetch = asyncio.gather(
                self.db.fetch_unprocessed_scraped_pool(),
                self.db.get_active_target_sessions(),
            )
            deadline = time.monotonic() + offline_wait
            while self.is_running and time.monotonic() < deadline:
                await asyncio.sleep(min(1.0, max(0.0, deadline - time.monotonic())))
            if not self.is_running:
                prefetch.cancel()
                try:
                    await prefetch
                except (asyncio.CancelledError, Exception):
                    pass
                return "🛑 **Member Adder Halted** before workers started."
            try:
                scraped_pool, active_accounts = await prefetch
            except Exception as fetch_exc:
                self.is_running = False
                logger.error("ADDER_POOL_FETCH_FAILED | direct_fall | %s", fetch_exc)
                return await self._abort_empty_or_unreadable_pool(fetch_exc)

        # Wait for the proxy pool to stabilize after stopping the auditor. The
        # auditor's cancelled workers release their proxy leases into cooldown
        # (3-5 min), so without this wait the adder starts with 0 usable
        # proxies and every worker spins on acquisition retries.
        # Direct-fall does not use the proxy pool.
        if not self._direct_fall and self.proxy_lease_manager is not None:
            try:
                _proxy_wait_start = time.time()
                _proxy_wait_limit = float(CONFIG.get("ADDER_PROXY_STABILIZE_WAIT", 120.0))
                _last_usable = -1
                while self.is_running and time.time() - _proxy_wait_start < _proxy_wait_limit:
                    usable = self.proxy_lease_manager.usable_available_count()
                    if usable > 0:
                        break
                    if usable != _last_usable:
                        logger.info(
                            f"ADDER_PROXY_WAIT | usable={usable} | waiting for proxy pool "
                            f"to stabilize (max {int(_proxy_wait_limit)}s)..."
                        )
                        _last_usable = usable
                    await asyncio.sleep(5.0)
            except Exception as wait_exc:
                logger.debug(f"ADDER_PROXY_WAIT_ERROR | {wait_exc}")

        if not self.is_running:
            return "🛑 **Member Adder Halted** before workers started."

        if scraped_pool is None:
            try:
                scraped_pool = await self.db.fetch_unprocessed_scraped_pool()
            except Exception as fetch_exc:
                self.is_running = False
                logger.error("ADDER_POOL_FETCH_FAILED | %s", fetch_exc)
                return await self._abort_empty_or_unreadable_pool(fetch_exc)
        if not scraped_pool:
            self.is_running = False
            return await self._abort_empty_or_unreadable_pool(None)

        if active_accounts is None:
            active_accounts = await self.db.get_active_target_sessions()
        if not active_accounts:
            self.is_running = False
            return "❌ **Operation Failed:** Source DB (`source_accounts`) me active sessions nahi mile. Pehle `/reload_accounts`, `/login`, ya `/refresh_accounts` run karein."
        active_accounts = [
            a for a in active_accounts
            if not is_module_rest_active(a, "adder")
        ]
        _job_locked = getattr(self.db, "job_locked", None)
        if callable(_job_locked):
            _day_key = datetime.utcnow().strftime("%Y-%m-%d")
            active_accounts = [
                a for a in active_accounts
                if _job_locked(a, _day_key) in (None, "add")
            ]
        if not active_accounts:
            self.is_running = False
            return "❌ **Operation Failed:** Koi adder-free account nahi mila (sab 24h adder rest pe hain)."
        unique_accounts = []
        seen_phones: Set[str] = set()
        for acc in active_accounts:
            key = str(acc.get("phone", "") or "").strip().replace(" ", "").replace("+", "")
            if not key or key in seen_phones:
                continue
            seen_phones.add(key)
            unique_accounts.append(acc)
        active_accounts = unique_accounts

        is_private, resolved_token = self.scraper_helper.resolve_group_link(target_group_link)
        public_ref = (
            resolved_token
            if str(resolved_token).startswith("@")
            else f"@{resolved_token}"
        )
        logger.info(
            "ADDER_LINK_RESOLVED | raw=%s | private=%s | token=%s",
            target_group_link, is_private, resolved_token,
        )

        if self._direct_fall:
            DIRECTFALL_CAP = max(1, int(CONFIG.get("DIRECTFALL_MAX_LIVE", 100)))
            BATCH_SIZE = 1
            MAX_CONCURRENT_BATCHES = DIRECTFALL_CAP
            MEMBERS_PER_ACCOUNT = 10**9
            LIVE_CAP = DIRECTFALL_CAP
            ACCOUNT_LAUNCH_DELAY = tuple(CONFIG.get("DIRECTFALL_ACCOUNT_LAUNCH_DELAY", (10, 30)))
            HUMAN_ADD_INTERVAL = tuple(CONFIG.get("DIRECTFALL_MEMBER_INTERVAL", (60, 120)))
            ERROR_RETRY_INTERVAL = tuple(CONFIG.get("DIRECTFALL_ERROR_RETRY", (180, 300)))
            JOIN_SETTLE_DELAY = tuple(CONFIG.get("DIRECTFALL_JOIN_SETTLE", (0, 0)))
            BURST_ADD_LIMIT = 10**9
            BURST_COOLDOWN_TIME = (0.0, 0.0)
        else:
            BATCH_SIZE = max(1, int(CONFIG.get("ADDER_BATCH_SIZE", 10)))
            MAX_CONCURRENT_BATCHES = max(1, min(2, int(CONFIG.get("ADDER_MAX_CONCURRENT_BATCHES", 2))))
            MEMBERS_PER_ACCOUNT = max(1, int(CONFIG.get("ADDER_MEMBERS_PER_ACCOUNT", 30)))
            LIVE_CAP = BATCH_SIZE * MAX_CONCURRENT_BATCHES
            ACCOUNT_LAUNCH_DELAY = tuple(CONFIG.get("ADDER_ACCOUNT_LAUNCH_DELAY", (8, 15)))
            HUMAN_ADD_INTERVAL = tuple(CONFIG.get("ADDER_HUMAN_ADD_INTERVAL", (25, 45)))
            ERROR_RETRY_INTERVAL = HUMAN_ADD_INTERVAL
            BURST_ADD_LIMIT = int(CONFIG.get("ADDER_BURST_ADD_LIMIT", 6))
            BURST_COOLDOWN_TIME = tuple(CONFIG.get("ADDER_BURST_COOLDOWN_TIME", (30, 50)))
            JOIN_SETTLE_DELAY = tuple(CONFIG.get("ADDER_JOIN_SETTLE_DELAY", (8, 18)))
        SHORT_FLOOD_WAIT = max(1, int(CONFIG.get("ADDER_SHORT_FLOOD_WAIT", 30)))
        CONTACT_PHASE_DELAY = tuple(CONFIG.get("ADDER_CONTACT_PHASE_DELAY", (3, 7)))
        CONTACT_IMPORT_ATTEMPTS = max(1, int(CONFIG.get("ADDER_CONTACT_IMPORT_ATTEMPTS", 3)))
        PROGRESS_UPDATE_INTERVAL = int(CONFIG.get("ADDER_PROGRESS_UPDATE_INTERVAL", 10))
        LEASE_RETRY_DELAY = tuple(CONFIG.get("ADDER_LEASE_RETRY_DELAY", (15, 30)))
        NO_PROXY_RETRY_DELAY = tuple(CONFIG.get("ADDER_NO_PROXY_RETRY_DELAY", (30, 60)))
        self._batch_index = 0
        self.batch_reports = []

        members_queue = asyncio.Queue()
        skipped_no_username = 0
        invalid_rows: List[Tuple[str, str]] = []

        async def _enqueue_rows(rows) -> None:
            nonlocal skipped_no_username
            for member in rows:
                uname = scraper_username(member)
                uid = str(member.get("user_id", "") or "").strip()
                if uname:
                    members_queue.put_nowait(member)
                    continue
                # Regular mode is username-only (no phonebook/ImportContacts
                # path — that pattern triggers spam detection and wastes
                # slot time on numbers not registered on Telegram).
                # Direct-fall keeps its phone path in the batched worker.
                if self._direct_fall and _member_phone(member):
                    members_queue.put_nowait(member)
                    continue
                skipped_no_username += 1
                invalid_rows.append((
                    uid,
                    str(member.get("username", "") or ""),
                ))

        if self._direct_fall:
            await _enqueue_rows(scraped_pool)
        else:
            PAGE_SIZE = 500
            offset = 0
            while True:
                page = await self.db.fetch_unprocessed_scraped_pool_paginated(offset, PAGE_SIZE)
                if not page:
                    break
                await _enqueue_rows(page)
                offset += PAGE_SIZE
                if len(page) < PAGE_SIZE:
                    break

        mark_task = None
        if invalid_rows:
            self.total_skipped += skipped_no_username
            logger.info(
                "ADDER_QUEUE_FILTERED | no_username=%s | queued_usernames=%s",
                skipped_no_username, members_queue.qsize(),
            )

            def _mark_no_username_rows() -> None:
                bulk = getattr(self.db, "log_addition_states_bulk", None)
                rows = [
                    (uid, raw_name, "invalid_identity")
                    for uid, raw_name in invalid_rows
                ]
                if callable(bulk):
                    bulk(rows)
                    return
                for uid, raw_name in invalid_rows:
                    self.db.log_addition_state(uid, raw_name, "invalid_identity")

            mark_task = asyncio.create_task(asyncio.to_thread(_mark_no_username_rows))
            self._no_username_mark_task = mark_task

        def _dashboard_no_username_count() -> int:
            db_count = 0
            count_fn = getattr(self.db, "count_addition_outcomes", None)
            if callable(count_fn):
                try:
                    db_count = int(count_fn("invalid_identity") or 0)
                except Exception:
                    db_count = 0
            return max(int(skipped_no_username), db_count)

        n_queued = members_queue.qsize()
        if n_queued <= 0 and skipped_no_username > 0:
            if self.adder_state:
                self.adder_state.total_target = 0
                self.adder_state.filtered_no_username = _dashboard_no_username_count()
            self.is_running = False
            logger.info(
                "ADDER_QUEUE_EMPTY | no_username=%s | accounts_not_connected=1",
                skipped_no_username,
            )
            return (
                "⚠️ **Operation Aborted:** Scraped pool me public username nahi mila. "
                "no_username members skip ho chuke hain; accounts connect nahi kiye."
            )
        n_members = n_queued if n_queued > 0 else len(scraped_pool)
        if self._direct_fall:
            accounts_needed = len(active_accounts)
            if requested_workers is not None and requested_workers > 0:
                accounts_needed = min(accounts_needed, requested_workers)
            # Do not connect idle accounts for a tiny username queue.
            if n_queued > 0:
                accounts_needed = min(accounts_needed, n_queued)
            MAX_LIVE_ACCOUNTS = max(0, min(LIVE_CAP, accounts_needed))
            _adder_available_proxies = 0
            _adder_configured_limit = LIVE_CAP
        else:
            # No planned-accounts cap: every eligible account enters the
            # pool. Waves keep dispatching until the member queue is empty
            # or every account has been tried (rested/failed/blocked).
            # Only concurrency (MAX_LIVE_ACCOUNTS below) is capped.
            # An explicit dashboard "workers" request still caps the pool.
            accounts_needed = len(active_accounts)
            if requested_workers is not None and requested_workers > 0:
                accounts_needed = min(accounts_needed, requested_workers)

            _pipeline_cap = LIVE_CAP
            _adder_configured_limit = min(
                int(CONFIG.get("ADDER_MAX_WORKER_SESSIONS", 90)),
                _pipeline_cap,
                LIVE_CAP,
            )
            if requested_workers is not None and requested_workers > 0:
                _adder_configured_limit = min(_adder_configured_limit, requested_workers)
            _adder_available_proxies = 0
            if self.proxy_lease_manager is not None:
                try:
                    _adder_available_proxies = max(
                        0, self.proxy_lease_manager.usable_available_count()
                    )
                except Exception:
                    _adder_available_proxies = 0
            if accounts_needed <= 0:
                MAX_LIVE_ACCOUNTS = 0
            elif _adder_available_proxies > 0:
                MAX_LIVE_ACCOUNTS = max(
                    1,
                    min(accounts_needed, _adder_configured_limit, _adder_available_proxies),
                )
            else:
                MAX_LIVE_ACCOUNTS = max(1, min(accounts_needed, _adder_configured_limit))

        work_accounts = list(active_accounts[:accounts_needed])
        if self._direct_fall:
            # MAX_LIVE is concurrent adding workers only. Leftover adder-free
            # accounts refill dead and PeerFlood holes; total used is not capped.
            remaining_q: deque = deque(active_accounts)
            spare_accounts: deque = deque()
        else:
            remaining_q = deque(work_accounts)
            spare_accounts = deque(active_accounts[accounts_needed:])
        batches_required = (
            (accounts_needed + BATCH_SIZE - 1) // BATCH_SIZE if accounts_needed else 0
        )
        logger.info(
            "ADDER_POOL_SIZING | members=%s | per_account=%s | accounts_needed=%s/%s | "
            "unused_spares=%s | batches_required=%s | usable_proxies=%s | "
            "batch_size=%s | concurrent_batches=%s | live_cap=%s | "
            "configured_limit=%s requested=%s -> max_live=%s",
            n_members, MEMBERS_PER_ACCOUNT, accounts_needed, len(active_accounts),
            len(spare_accounts), batches_required, _adder_available_proxies,
            BATCH_SIZE, MAX_CONCURRENT_BATCHES, LIVE_CAP,
            _adder_configured_limit, requested_workers, MAX_LIVE_ACCOUNTS,
        )

        if self.adder_state:
            self.adder_state.total_target = n_queued or n_members
            self.adder_state.max_workers = MAX_LIVE_ACCOUNTS
            self.adder_state.accounts_planned = accounts_needed
            self.adder_state.active_workers = 0
            self.adder_state.filtered_no_username = _dashboard_no_username_count()
            if not getattr(self.adder_state, "resting", None):
                self.adder_state.resting = []

        async def _emit(_text: str) -> None:
            # Dashboard owns Telegram UI. Extra bot messages flood edit_message
            # and hide added/skipped counts.
            if self.adder_state is not None:
                return
            try:
                await update_callback(_text)
            except Exception:
                pass

        async def _phase_delay() -> None:
            if self._direct_fall:
                return
            sleep_time = random.uniform(*CONTACT_PHASE_DELAY)
            if self.adder_state:
                self.adder_state.total_delay_sum += sleep_time
            if sleep_time > 0:
                await asyncio.sleep(sleep_time)

        async def _join_and_resolve(client) -> Tuple[Any, bool]:
            target_entity = None
            already_in = False
            join_exc = None
            try:
                if is_private:
                    invite_info = await client(CheckChatInviteRequest(resolved_token))
                    if type(invite_info).__name__ == "ChatInviteAlready":
                        target_entity = invite_info.chat
                        already_in = True
                    else:
                        updates = await client(ImportChatInviteRequest(resolved_token))
                        if getattr(updates, "chats", None):
                            target_entity = updates.chats[0]
                        else:
                            invite_info = await client(CheckChatInviteRequest(resolved_token))
                            target_entity = getattr(invite_info, "chat", None)
                else:
                    await client(JoinChannelRequest(public_ref))
            except UserAlreadyParticipantError:
                already_in = True
                if is_private:
                    try:
                        invite_info = await client(CheckChatInviteRequest(resolved_token))
                        target_entity = getattr(invite_info, "chat", None)
                    except Exception as exc:
                        join_exc = exc
            except Exception as exc:
                join_exc = exc

            if join_exc is not None:
                raise join_exc

            if target_entity is None:
                if is_private:
                    invite_info = await client(CheckChatInviteRequest(resolved_token))
                    target_entity = getattr(invite_info, "chat", None)
                    if target_entity is None:
                        raise ValueError("Could not resolve private invite entity")
                else:
                    target_entity = await client.get_entity(public_ref)

            if not hasattr(target_entity, "access_hash"):
                raise ValueError("Target entity has no access_hash")
            return InputPeerChannel(target_entity.id, target_entity.access_hash), already_in

        async def _import_member_by_phone(client, member: dict) -> InputUser:
            phone = _member_phone(member)
            if not phone:
                raise ContactUnresolvedError("Member has no phone for ImportContacts")
            candidates = [f"+{phone}"]
            if len(phone) == 10 and phone[0] in "6789":
                candidates.append(f"+91{phone}")
            last_unresolved: Optional[BaseException] = None
            for phone_fmt in candidates:
                imported = await client(ImportContactsRequest([
                    InputPhoneContact(
                        client_id=random.randrange(1, 2**31),
                        phone=phone_fmt,
                        first_name=(_member_contact_name(member) or phone)[:32],
                        last_name="",
                    )
                ]))
                users = list(getattr(imported, "users", None) or [])
                if not users:
                    last_unresolved = ContactUnresolvedError(
                        f"phone import returned no users ({phone_fmt})"
                    )
                    continue
                inp = _as_input_user(users[0])
                if inp is None:
                    last_unresolved = ContactUnresolvedError(
                        "imported contact missing InputUser"
                    )
                    continue
                return inp
            raise last_unresolved or ContactUnresolvedError(
                "phone import returned no users"
            )

        async def _resolve_member_input_user(client, member: dict) -> InputUser:
            uname = scraper_username(member)
            if uname:
                ent = await client.get_input_entity(uname)
                inp = _as_input_user(ent)
                if inp is None:
                    raise ContactUnresolvedError("Could not resolve username to InputUser")
                return inp
            if _member_phone(member):
                return await _import_member_by_phone(client, member)
            raise ContactUnresolvedError("Member has no username or phone")

        async def _add_phonebook_contact(client, member: dict) -> InputUser:
            last_exc: Optional[BaseException] = None
            for attempt in range(1, CONTACT_IMPORT_ATTEMPTS + 1):
                try:
                    uname = scraper_username(member)
                    if uname:
                        try:
                            inp = await _resolve_member_input_user(client, member)
                        except ContactUnresolvedError:
                            raise
                        except Exception as resolve_exc:
                            if (
                                _is_add_restriction_error(resolve_exc)
                                or isinstance(resolve_exc, (PeerFloodError, FloodWaitError))
                                or _is_dead_session_exception(resolve_exc)
                            ):
                                raise
                            raise ContactUnresolvedError(
                                f"username resolve failed: {resolve_exc}"
                            ) from resolve_exc
                        await client(AddContactRequest(
                            id=inp,
                            first_name=_member_contact_name(member),
                            last_name="",
                            phone="",
                            add_phone_privacy_exception=False,
                        ))
                        logger.info(
                            "ADDER_CONTACT_ADDED | account=%s | identity=%s | attempt=%s",
                            getattr(client, "phone", ""), _member_contact_name(member), attempt,
                        )
                        return inp
                    inp = await _import_member_by_phone(client, member)
                    logger.info(
                        "ADDER_CONTACT_IMPORTED | account=%s | identity=%s | attempt=%s",
                        getattr(client, "phone", ""), _member_contact_name(member), attempt,
                    )
                    return inp
                except ContactUnresolvedError:
                    raise
                except Exception as exc:
                    last_exc = exc
                    if (
                        _is_add_restriction_error(exc)
                        or isinstance(exc, (PeerFloodError, FloodWaitError))
                        or _is_dead_session_exception(exc)
                        or _is_contact_id_invalid(exc)
                    ):
                        if _is_contact_id_invalid(exc):
                            raise ContactUnresolvedError("contact id invalid") from exc
                        raise
                    logger.warning(
                        "ADDER_CONTACT_IMPORT_RETRY | attempt=%s/%s | err=%s",
                        attempt, CONTACT_IMPORT_ATTEMPTS, exc,
                    )
                    if attempt < CONTACT_IMPORT_ATTEMPTS:
                        await _phase_delay()
            raise last_exc or ContactUnresolvedError("Contact import failed")

        async def _delete_phonebook_contact(client, inp: Optional[InputUser]) -> None:
            if inp is None:
                return
            try:
                await client(DeleteContactsRequest([inp]))
            except Exception as del_exc:
                logger.debug("ADDER_CONTACT_DELETE_SKIP | err=%s", del_exc)

        @asynccontextmanager
        async def account_context(acc_doc: dict, failure: Dict[str, str]) -> AsyncIterator[Optional[dict]]:
            phone = str(acc_doc.get("phone", "")).strip()
            clean_phone = phone.replace("+", "")
            failure["reason"] = "unknown"
            yielded = False

            if not clean_phone:
                failure["reason"] = "failed: empty phone"
                yield None
                return

            try:
                async with self.session_manager.acquire(
                    clean_phone,
                    module="adder",
                    worker_id=f"adder:{clean_phone}",
                    auto_release=True,
                    timeout=90.0,
                    allow_direct=self._direct_fall,
                ) as lease:
                    if lease is None:
                        # SessionManager yielded None without raising: the pool
                        # had no free proxy, or the DB record is terminal/missing.
                        # Report the real cause instead of "unknown".
                        try:
                            no_proxy = (
                                self.proxy_lease_manager is not None
                                and self.proxy_lease_manager.usable_available_count() <= 0
                            )
                        except Exception:
                            no_proxy = False
                        failure["reason"] = "no_proxy" if no_proxy else "unavailable"
                        yield None
                        return

                    client = lease.client

                    # ------------------------------------------
                    # Connect
                    # ------------------------------------------
                    if not client.is_connected():
                        await client.connect()

                    # Live proof is get_me() (same as auditor / health scan).
                    # is_user_authorized() uses GetStateRequest and treats ANY
                    # RPCError as unauthorized — that is not a dead session.
                    try:
                        me = await asyncio.wait_for(client.get_me(), timeout=15.0)
                    except asyncio.TimeoutError:
                        raise
                    except Exception as auth_exc:
                        if _is_dead_session_exception(auth_exc):
                            raise ValueError("Session Unauthorized/Dead") from auth_exc
                        raise
                    if me is None:
                        raise ValueError("Session Unauthorized/Dead")

                    target_peer = None
                    # Direct-fall keeps join-before-invite. Regular /addmembers
                    # joins after the first phonebook contact is saved.
                    if self._direct_fall:
                        try:
                            target_peer, already_in = await _join_and_resolve(client)
                        except Exception as join_exc:
                            if _is_target_chat_stop(join_exc):
                                failure["reason"] = f"chat_stop: {type(join_exc).__name__}"
                                logger.warning(
                                    "ADDER_JOIN_CHAT_STOP | phone=%s | err=%s | not inviting",
                                    phone, type(join_exc).__name__,
                                )
                                yield None
                                return
                            logger.warning(
                                "ADDER_TARGET_PREPARE_FAILED | phone=%s | error=%s",
                                phone, join_exc,
                            )
                            raise
                        settle = random.uniform(*JOIN_SETTLE_DELAY)
                        logger.info(
                            "ADDER_JOIN_OK | account=%s | already=%s | settle=%.1fs then add",
                            clean_phone, already_in, settle,
                        )
                        if settle > 0:
                            if self.adder_state:
                                self.adder_state.total_delay_sum += settle
                            await asyncio.sleep(settle)

                    yielded = True
                    yield {
                        "phone": phone,
                        "clean_phone": clean_phone,
                        "client": client,
                        "target_peer": target_peer,
                        "lease": lease,
                        "proxy_url": lease.proxy_url or "",
                        "proxy_id": lease.proxy_id or "",
                        "burst_count": 0,
                    }

            except SessionAlreadyOwnedError:
                if yielded:
                    raise
                # Routine contention — NOT downtime; the worker may retry.
                self.session_contention += 1
                failure["reason"] = "busy"
                logger.debug("ADDER_SESSION_BUSY | phone=%s", phone)
                yield None

            except Exception as exc:
                if yielded:
                    raise
                self.accounts_down += 1
                if _is_dead_session_exception(exc):
                    failure["dead"] = "1"
                    failure["reason"] = f"failed: Unauthorized/Dead: {str(exc)[:80]}"
                else:
                    if self.adder_state:
                        self.adder_state.failures += 1
                    failure["reason"] = f"failed: {type(exc).__name__}: {str(exc)[:80]}"
                logger.warning(
                    "ADDER_ACCOUNT_INIT_FAILED | phone=%s | error=%s",
                    phone,
                    exc,
                )
                yield None

        account_retry: Dict[str, int] = {}
        ADDER_LEASE_ATTEMPTS = 3
        # Proxy cooldowns last 3-5 min; give no-proxy waits enough patience to
        # outlive one cooldown window instead of skipping the account.
        NO_PROXY_LEASE_ATTEMPTS = 6

        deferred_accounts: List[dict] = []
        queue_lock = asyncio.Lock()
        blocked_phones: Set[str] = set()

        def _phone_key(value: Any) -> str:
            if isinstance(value, dict):
                value = value.get("clean_phone") or value.get("phone") or ""
            return str(value).strip().replace(" ", "").replace("+", "")

        def _is_blocked(doc_or_phone: Any) -> bool:
            key = _phone_key(doc_or_phone)
            return bool(key) and key in blocked_phones

        async def _block_for_run(phone: str) -> None:
            key = _phone_key(phone)
            if not key:
                return
            async with queue_lock:
                blocked_phones.add(key)
                kept_rem = deque(d for d in remaining_q if _phone_key(d) != key)
                remaining_q.clear()
                remaining_q.extend(kept_rem)
                deferred_accounts[:] = [
                    d for d in deferred_accounts if _phone_key(d) != key
                ]
                kept_sp = deque(d for d in spare_accounts if _phone_key(d) != key)
                spare_accounts.clear()
                spare_accounts.extend(kept_sp)

        async def _mark_session_failed(phone: str, reason: str) -> None:
            await _block_for_run(phone)
            try:
                mark_async = getattr(self.db, "mark_account_failed_async", None)
                if callable(mark_async):
                    await mark_async(phone, reason)
                else:
                    mark_sync = getattr(self.db, "mark_account_failed", None)
                    if callable(mark_sync):
                        await asyncio.to_thread(mark_sync, phone, reason)
            except Exception as mark_exc:
                logger.warning(
                    "ADDER_MARK_FAILED_ERROR | account=%s | err=%s",
                    phone, mark_exc,
                )
            logger.warning(
                "ADDER_ACCOUNT_FAILED | account=%s | moved_to_failed | reason=%s",
                phone, reason[:80],
            )

        def _note_skip() -> None:
            self.total_skipped += 1
            if self.adder_state:
                self.adder_state.skipped += 1

        def _note_park() -> None:
            if self.adder_state:
                self.adder_state.parked = int(getattr(self.adder_state, "parked", 0) or 0) + 1

        async def _error_retry_sleep() -> None:
            sleep_time = random.uniform(*ERROR_RETRY_INTERVAL)
            if self.adder_state:
                self.adder_state.total_delay_sum += sleep_time
            if sleep_time > 0:
                await asyncio.sleep(sleep_time)

        async def _rest_account_24h(phone: str, err_name: str) -> None:
            await _block_for_run(phone)
            note = f"ADDER_REST_24H | {err_name}"
            try:
                park_async = getattr(self.db, "park_module_rest_async", None)
                if callable(park_async):
                    await park_async(phone, "adder", note, 24.0)
                else:
                    park_sync = getattr(self.db, "park_module_rest", None)
                    if callable(park_sync):
                        await asyncio.to_thread(park_sync, phone, "adder", note, 24.0)
                    else:
                        # Older DBs: fall back to shared spam_until (tests).
                        park_legacy = getattr(self.db, "park_spam_limited_async", None)
                        if callable(park_legacy):
                            await park_legacy(phone, note, 24.0)
                        else:
                            park_legacy_sync = getattr(self.db, "park_spam_limited", None)
                            if callable(park_legacy_sync):
                                await asyncio.to_thread(park_legacy_sync, phone, note, 24.0)
            except Exception as rest_exc:
                logger.warning(
                    "ADDER_REST_24H_FAILED | account=%s | %s", phone, rest_exc,
                )
            until_str = (datetime.now() + timedelta(hours=24)).strftime("%Y-%m-%d %H:%M")
            display = f"+{phone} unavailable (24h rest) until {until_str} · {err_name}"
            if self.adder_state is not None:
                resting = getattr(self.adder_state, "resting", None)
                if resting is None:
                    self.adder_state.resting = []
                    resting = self.adder_state.resting
                resting.append(display)
            logger.warning("ADDER_REST_24H | %s", display)
            await _emit(
                f"⏸️ Account +{phone} unavailable for adding · 24h rest · "
                f"{err_name} · until {until_str}"
            )

        async def run_one_account(account_doc: dict) -> Tuple[int, bool]:
            added_here = 0
            needs_replace = False
            if not self.is_running:
                return 0, False
            if _is_blocked(account_doc):
                logger.info(
                    "ADDER_SKIP_RESTING | account=%s | already on 24h rest / parked this run",
                    _phone_key(account_doc),
                )
                return 0, True

            # Track this worker as alive in the UI as soon as it picks an
            # account (even while waiting for a session/proxy).
            if self.adder_state:
                self.adder_state.active_workers += 1

            try:
                failure: Dict[str, str] = {}
                async with account_context(account_doc, failure) as worker_account:
                    if worker_account is None:
                        # No lease this round. Hard failure -> drop. Contention
                        # or cooling proxy pool -> requeue the account for a
                        # bounded number of retries (never lost, never double-
                        # booked: SessionManager enforces single ownership).
                        reason = failure.get("reason", "unknown")
                        key = str(account_doc.get("phone", "")).strip()
                        if reason.startswith("chat_stop"):
                            self.chat_parks += 1
                            _note_park()
                            await _block_for_run(key)
                            logger.warning(
                                "ADDER_ACCOUNT_SKIP_CHAT | account=%s | %s | parked this target (not dead)",
                                key, reason,
                            )
                            return 0, True
                        if _is_blocked(key):
                            logger.info(
                                "ADDER_SKIP_RESTING | account=%s | %s",
                                key, reason,
                            )
                            return 0, True
                        try:
                            getter = getattr(self.db, "get_session_by_phone_async", None)
                            rec = await getter(key) if callable(getter) else None
                            if rec and (
                                is_spam_park_active(rec)
                                or is_module_rest_active(rec, "adder")
                            ):
                                await _block_for_run(key)
                                logger.info(
                                    "ADDER_SKIP_RESTING | account=%s | spam_until active",
                                    key,
                                )
                                return 0, True
                        except Exception:
                            pass
                        if reason.startswith("failed") or not self.is_running:
                            if (
                                failure.get("dead") == "1"
                                or "unauthorized/dead" in reason.lower()
                            ):
                                await _mark_session_failed(key, reason)
                                self._skip_next_launch_delay = True
                            logger.warning(
                                f"ADDER_ACCOUNT_DROPPED | account={key} | reason={reason}"
                            )
                            return 0, True
                        count = account_retry.get(key, 0) + 1
                        no_proxy = reason == "no_proxy"
                        max_attempts = NO_PROXY_LEASE_ATTEMPTS if no_proxy else ADDER_LEASE_ATTEMPTS
                        if count <= max_attempts:
                            account_retry[key] = count
                            async with queue_lock:
                                deferred_accounts.append(account_doc)
                            logger.info(
                                f"ADDER_LEASE_RETRY | account={key} | attempt={count}/"
                                f"{max_attempts} | reason={reason} | requeued"
                            )
                            if no_proxy:
                                await asyncio.sleep(random.uniform(*NO_PROXY_RETRY_DELAY))
                            else:
                                await asyncio.sleep(random.uniform(*LEASE_RETRY_DELAY))
                            return 0, False
                        logger.warning(
                            f"ADDER_ACCOUNT_SKIPPED | account={key} | no lease after "
                            f"{max_attempts} retries | reason={reason}"
                        )
                        return 0, True

                    # Account acquired a live session and reached the
                    # invite stage — used to detect "all accounts flood".
                    self.accounts_acquired += 1

                    try:
                        pending_retry = None
                        while self.is_running:
                            is_restriction_retry = False
                            if pending_retry is not None:
                                member = pending_retry
                                pending_retry = None
                                is_restriction_retry = True
                            else:
                                try:
                                    member = members_queue.get_nowait()
                                except asyncio.QueueEmpty:
                                    if self._direct_fall and not _is_blocked(
                                        worker_account["clean_phone"]
                                    ):
                                        await _rest_account_24h(
                                            worker_account["clean_phone"],
                                            "DIRECTFALL_SHIFT_COMPLETE",
                                        )
                                    break

                            uname = scraper_username(member)
                            uid = str(member.get("user_id", "")).strip()
                            has_username = bool(uname)
                            identity = uname if has_username else uid
                            contact_user = None

                            try:
                                if not self._direct_fall:
                                    try:
                                        contact_user = await _add_phonebook_contact(
                                            worker_account["client"], member,
                                        )
                                    except Exception as contact_exc:
                                        if (
                                            _is_add_restriction_error(contact_exc)
                                            or isinstance(contact_exc, (PeerFloodError, FloodWaitError))
                                            or _is_dead_session_exception(contact_exc)
                                            or _is_target_chat_stop(contact_exc)
                                        ):
                                            raise
                                        if (
                                            isinstance(contact_exc, ContactUnresolvedError)
                                            or _is_contact_id_invalid(contact_exc)
                                        ):
                                            logger.warning(
                                                "ADDER_CONTACT_IDENTITY_SKIP | account=%s | identity=%s | err=%s",
                                                worker_account["clean_phone"], identity, contact_exc,
                                            )
                                            _note_skip()
                                            await asyncio.to_thread(
                                                self.db.log_addition_state, uid, uname, "invalid_identity")
                                            continue
                                        logger.warning(
                                            "ADDER_CONTACT_IMPORT_FAILED | account=%s | identity=%s | err=%s | 24h rest",
                                            worker_account["clean_phone"], identity, contact_exc,
                                        )
                                        await members_queue.put(member)
                                        await _rest_account_24h(
                                            worker_account["clean_phone"],
                                            "CONTACT_IMPORT_FAILED",
                                        )
                                        return added_here, True
                                    await _phase_delay()
                                    if worker_account.get("target_peer") is None:
                                        try:
                                            peer, already_in = await _join_and_resolve(
                                                worker_account["client"],
                                            )
                                        except Exception as join_exc:
                                            if _is_target_chat_stop(join_exc):
                                                await members_queue.put(member)
                                                self.chat_parks += 1
                                                _note_park()
                                                await _block_for_run(worker_account["clean_phone"])
                                                logger.warning(
                                                    "ADDER_JOIN_CHAT_STOP | phone=%s | err=%s | not inviting",
                                                    worker_account["clean_phone"],
                                                    type(join_exc).__name__,
                                                )
                                                break
                                            logger.warning(
                                                "ADDER_TARGET_PREPARE_FAILED | phone=%s | error=%s",
                                                worker_account["clean_phone"], join_exc,
                                            )
                                            self.accounts_down += 1
                                            return added_here, True
                                        worker_account["target_peer"] = peer
                                        logger.info(
                                            "ADDER_JOIN_OK | account=%s | already=%s | after_contact",
                                            worker_account["clean_phone"], already_in,
                                        )
                                        await _phase_delay()
                                    target_user = contact_user
                                else:
                                    if not has_username:
                                        _note_skip()
                                        await asyncio.to_thread(
                                            self.db.log_addition_state, uid, uname, "invalid_identity")
                                        continue
                                    target_user = await worker_account["client"].get_input_entity(uname)

                                api_start_time = time.time()
                                await worker_account["client"](
                                    InviteToChannelRequest(worker_account["target_peer"], [target_user])
                                )
                                api_delay = time.time() - api_start_time

                                self.total_added += 1
                                added_here += 1
                                worker_account["burst_count"] += 1
                                await asyncio.to_thread(
                                    self.db.log_addition_state, uid, uname, "success_added")

                                if self.adder_state:
                                    self.adder_state.completed += 1
                                    self.adder_state.total_delay_sum += api_delay

                                logger.info(
                                    "ADDER_MEMBER_ADDED | account=%s | username=%s | total=%s",
                                    worker_account["clean_phone"], uname or uid, self.total_added,
                                )
                                await _phase_delay()

                                if self.total_added % PROGRESS_UPDATE_INTERVAL == 0:
                                    if not self.adder_state:
                                        await _emit(
                                            f"📊 Live Tracking: {self.total_added} members added."
                                        )

                                if worker_account["burst_count"] >= BURST_ADD_LIMIT:
                                    sleep_time = random.uniform(*BURST_COOLDOWN_TIME)
                                    if self.adder_state:
                                        self.adder_state.total_delay_sum += sleep_time
                                    await asyncio.sleep(sleep_time)
                                    worker_account["burst_count"] = 0
                                else:
                                    sleep_time = random.uniform(*HUMAN_ADD_INTERVAL)
                                    if self.adder_state:
                                        self.adder_state.total_delay_sum += sleep_time
                                    await asyncio.sleep(sleep_time)

                            except UserPrivacyRestrictedError:
                                self.privacy_skips += 1
                                _note_skip()
                                await asyncio.to_thread(
                                    self.db.log_addition_state, uid, uname, "privacy_restricted")

                                sleep_time = random.uniform(3, 6)
                                if self.adder_state:
                                    self.adder_state.total_delay_sum += sleep_time
                                await asyncio.sleep(sleep_time)

                            except UserAlreadyParticipantError:
                                _note_skip()
                                await asyncio.to_thread(
                                    self.db.log_addition_state, uid, uname, "already_member")

                                sleep_time = random.uniform(1.5, 3.5)
                                if self.adder_state:
                                    self.adder_state.total_delay_sum += sleep_time
                                await asyncio.sleep(sleep_time)

                            except FloodWaitError as fl_err:
                                if self._direct_fall:
                                    err_name = type(fl_err).__name__
                                    seconds = int(getattr(fl_err, "seconds", 0) or 0)
                                    if 0 < seconds <= SHORT_FLOOD_WAIT:
                                        await members_queue.put(member)
                                        wait = seconds + random.uniform(1, 5)
                                        logger.warning(
                                            "ADDER_FLOOD_WAIT | account=%s | sleep=%.0fs then retry same account",
                                            worker_account["clean_phone"], wait,
                                        )
                                        if self.adder_state:
                                            self.adder_state.total_delay_sum += wait
                                        await asyncio.sleep(wait)
                                        continue
                                    await members_queue.put(member)
                                    self.flood_drops += 1
                                    _note_park()
                                    needs_replace = True
                                    logger.warning(
                                        "ADDER_RESTRICT_STOP | account=%s | err=%s | "
                                        "member requeued, account 24h rest (not marked failed)",
                                        worker_account["clean_phone"], err_name,
                                    )
                                    await _rest_account_24h(
                                        worker_account["clean_phone"], err_name,
                                    )
                                    return added_here, True
                                seconds = int(getattr(fl_err, "seconds", 0) or 0)
                                await members_queue.put(member)
                                if 0 < seconds <= SHORT_FLOOD_WAIT:
                                    wait = seconds + random.uniform(1, 5)
                                    logger.warning(
                                        "ADDER_FLOOD_WAIT | account=%s | sleep=%.0fs then retry same account",
                                        worker_account["clean_phone"], wait,
                                    )
                                    if self.adder_state:
                                        self.adder_state.total_delay_sum += wait
                                    await asyncio.sleep(wait)
                                    continue
                                self.flood_drops += 1
                                _note_park()
                                needs_replace = True
                                await _block_for_run(worker_account["clean_phone"])
                                logger.warning(
                                    "ADDER_FLOOD_STOP | account=%s | proxy_node=%s | err=FloodWaitError(%ss) | account parked this run (not marked failed, lease released)",
                                    worker_account["clean_phone"],
                                    worker_account.get("proxy_id", "?"),
                                    seconds,
                                )
                                break

                            except FLOOD_STOP_ERRORS as fl_err:
                                err_name = type(fl_err).__name__
                                if not self._direct_fall and not is_restriction_retry:
                                    logger.info(
                                        "ADDER_RESTRICT_RETRY | account=%s | err=%s | retrying this add once",
                                        worker_account["clean_phone"], err_name,
                                    )
                                    await _error_retry_sleep()
                                    pending_retry = member
                                    continue
                                await members_queue.put(member)
                                if _is_user_banned_in_channel(fl_err):
                                    self.chat_parks += 1
                                    if worker_account.get("burst_count", 0) == 0:
                                        self._first_invite_chat_bans += 1
                                else:
                                    self.flood_drops += 1
                                _note_park()
                                needs_replace = True
                                logger.warning(
                                    "ADDER_RESTRICT_STOP | account=%s | proxy_node=%s | err=%s | "
                                    "member requeued, account 24h rest (not marked failed)",
                                    worker_account["clean_phone"],
                                    worker_account.get("proxy_id", "?"),
                                    err_name,
                                )
                                await _rest_account_24h(
                                    worker_account["clean_phone"], err_name,
                                )
                                break

                            except (UserIdInvalidError, ValueError):
                                _note_skip()
                                await asyncio.to_thread(
                                    self.db.log_addition_state, uid, uname, "invalid_identity")
                                continue

                            except UserNotMutualContactError:
                                _note_skip()
                                await asyncio.to_thread(
                                    self.db.log_addition_state, uid, uname, "not_mutual_contact")
                                sleep_time = random.uniform(1.5, 3.5)
                                if self.adder_state:
                                    self.adder_state.total_delay_sum += sleep_time
                                await asyncio.sleep(sleep_time)
                                continue

                            except asyncio.CancelledError:
                                try:
                                    await members_queue.put(member)
                                except Exception:
                                    pass
                                raise

                            except TelethonRPCError as rpc_err:
                                if _is_chat_member_add_failed(rpc_err):
                                    _note_skip()
                                    await asyncio.to_thread(
                                        self.db.log_addition_state, uid, uname, "add_failed")
                                    logger.info(
                                        "ADDER_MEMBER_SKIP | CHAT_MEMBER_ADD_FAILED | identity=%s",
                                        identity,
                                    )
                                    sleep_time = random.uniform(1.5, 3.5)
                                    if self.adder_state:
                                        self.adder_state.total_delay_sum += sleep_time
                                    await asyncio.sleep(sleep_time)
                                    continue
                                if _is_add_restriction_error(rpc_err):
                                    err_name = type(rpc_err).__name__
                                    if not self._direct_fall and not is_restriction_retry:
                                        logger.info(
                                            "ADDER_RESTRICT_RETRY | account=%s | err=%s | retrying this add once",
                                            worker_account["clean_phone"], err_name,
                                        )
                                        await _error_retry_sleep()
                                        pending_retry = member
                                        continue
                                    await members_queue.put(member)
                                    self.chat_parks += 1
                                    _note_park()
                                    needs_replace = True
                                    if worker_account.get("burst_count", 0) == 0:
                                        self._first_invite_chat_bans += 1
                                    logger.warning(
                                        "ADDER_RESTRICT_STOP | account=%s | err=%s | "
                                        "member requeued, account 24h rest (not marked failed)",
                                        worker_account["clean_phone"], err_name,
                                    )
                                    await _rest_account_24h(
                                        worker_account["clean_phone"], err_name,
                                    )
                                    break
                                if _is_target_chat_stop(rpc_err):
                                    await members_queue.put(member)
                                    self.chat_parks += 1
                                    _note_park()
                                    needs_replace = True
                                    await _block_for_run(worker_account["clean_phone"])
                                    if worker_account.get("burst_count", 0) == 0:
                                        self._first_invite_chat_bans += 1
                                    logger.warning(
                                        "ADDER_ACCOUNT_SKIP_CHAT | account=%s | err=%s | parked this target (not dead)",
                                        worker_account["clean_phone"],
                                        type(rpc_err).__name__,
                                    )
                                    break
                                _note_skip()
                                await asyncio.to_thread(
                                    self.db.log_addition_state, uid, uname, "rpc_skip")
                                logger.info(
                                    "ADDER_MEMBER_SKIP | rpc=%s | identity=%s",
                                    type(rpc_err).__name__, identity,
                                )
                                continue

                            except Exception as crash:
                                if _is_chat_member_add_failed(crash):
                                    _note_skip()
                                    await asyncio.to_thread(
                                        self.db.log_addition_state, uid, uname, "add_failed")
                                    logger.info(
                                        "ADDER_MEMBER_SKIP | CHAT_MEMBER_ADD_FAILED | identity=%s",
                                        identity,
                                    )
                                    continue
                                if _is_add_restriction_error(crash):
                                    err_name = type(crash).__name__
                                    if not self._direct_fall and not is_restriction_retry:
                                        logger.info(
                                            "ADDER_RESTRICT_RETRY | account=%s | err=%s | retrying this add once",
                                            worker_account["clean_phone"], err_name,
                                        )
                                        await _error_retry_sleep()
                                        pending_retry = member
                                        continue
                                    await members_queue.put(member)
                                    if _is_user_banned_in_channel(crash):
                                        self.chat_parks += 1
                                    else:
                                        self.flood_drops += 1
                                    _note_park()
                                    needs_replace = True
                                    if worker_account.get("burst_count", 0) == 0:
                                        self._first_invite_chat_bans += 1
                                    logger.warning(
                                        "ADDER_RESTRICT_STOP | account=%s | err=%s | "
                                        "member requeued, account 24h rest (not marked failed)",
                                        worker_account["clean_phone"], err_name,
                                    )
                                    await _rest_account_24h(
                                        worker_account["clean_phone"], err_name,
                                    )
                                    break
                                if _is_target_chat_stop(crash):
                                    await members_queue.put(member)
                                    self.chat_parks += 1
                                    _note_park()
                                    needs_replace = True
                                    await _block_for_run(worker_account["clean_phone"])
                                    if worker_account.get("burst_count", 0) == 0:
                                        self._first_invite_chat_bans += 1
                                    logger.warning(
                                        "ADDER_ACCOUNT_SKIP_CHAT | account=%s | err=%s | parked this target (not dead)",
                                        worker_account["clean_phone"],
                                        type(crash).__name__,
                                    )
                                    break
                                result = classify_exception(crash)
                                if _is_session_disconnect_error(crash):
                                    recon_key = f"recon:{worker_account['clean_phone']}"
                                    recon_n = account_retry.get(recon_key, 0) + 1
                                    account_retry[recon_key] = recon_n
                                    if recon_n <= 8:
                                        client = worker_account.get("client")
                                        try:
                                            if client is not None:
                                                await client.connect()
                                            logger.info(
                                                "ADDER_RECONNECT_OK | account=%s | attempt=%s | retry same member",
                                                worker_account["clean_phone"], recon_n,
                                            )
                                            pending_retry = member
                                            continue
                                        except Exception as recon_exc:
                                            logger.warning(
                                                "ADDER_RECONNECT_FAILED | account=%s | err=%s",
                                                worker_account["clean_phone"], recon_exc,
                                            )
                                if result.is_quarantinable:
                                    # Account is dead (banned/deactivated/revoked).
                                    # Move it out of the live pool; do not count it
                                    # as a campaign Failures line (Failed accounts).
                                    self.accounts_down += 1
                                    needs_replace = True
                                    try:
                                        await self.session_manager.mark_quarantined(
                                            worker_account["clean_phone"],
                                            reason=result.reason[:100],
                                            category=result.category,
                                        )
                                    except Exception:
                                        pass
                                    logger.warning(
                                        "ADDER_ACCOUNT_QUARANTINED | account=%s | reason=%s",
                                        worker_account["clean_phone"], result.reason[:80],
                                    )
                                    break

                                # Transient error: requeue the member. Retryable
                                # network/timeout errors also requeue the account
                                # (bounded) instead of dropping it for the whole run.
                                await members_queue.put(member)
                                sleep_time = random.uniform(8, 12)
                                if self.adder_state:
                                    self.adder_state.total_delay_sum += sleep_time
                                await asyncio.sleep(sleep_time)
                                try:
                                    worker_account["lease"].proxy_should_cooldown = True
                                except Exception:
                                    pass
                                if result.retryable:
                                    key = str(account_doc.get("phone", "")).strip()
                                    count = account_retry.get(key, 0) + 1
                                    max_transient = 15 if self._direct_fall else ADDER_LEASE_ATTEMPTS
                                    if count <= max_transient:
                                        account_retry[key] = count
                                        async with queue_lock:
                                            deferred_accounts.append(account_doc)
                                        logger.info(
                                            "ADDER_ACCOUNT_RETRY_TRANSIENT | account=%s | attempt=%s/%s | err=%s",
                                            worker_account["clean_phone"], count,
                                            max_transient, str(crash)[:80],
                                        )
                                        break
                                    if self._direct_fall:
                                        async with queue_lock:
                                            deferred_accounts.append(account_doc)
                                        logger.info(
                                            "ADDER_ACCOUNT_REQUEUE_TRANSIENT | account=%s | err=%s | keep slot pool",
                                            worker_account["clean_phone"], str(crash)[:80],
                                        )
                                        break
                                logger.info(
                                    "ADDER_ACCOUNT_DROPPED_TRANSIENT | account=%s | err=%s",
                                    worker_account["clean_phone"], str(crash)[:80],
                                )
                                needs_replace = True
                                break
                            finally:
                                if contact_user is not None:
                                    await _delete_phonebook_contact(
                                        worker_account["client"], contact_user,
                                    )
                                    await _phase_delay()
                    finally:
                        # Closes the member-processing try for this account.
                        pass
            except asyncio.CancelledError:
                raise
            except Exception as worker_exc:
                logger.warning(
                    "ADDER_WORKER_SURVIVED | account=%s | err=%s",
                    str(account_doc.get("phone", "")).strip(),
                    worker_exc,
                )
                if self.adder_state:
                    self.adder_state.failures += 1
                needs_replace = True
            finally:
                if self.adder_state:
                    self.adder_state.active_workers = max(
                        0,
                        self.adder_state.active_workers - 1,
                    )
            return added_here, needs_replace

        # Pipelined batches: each batch is BATCH_SIZE accounts. Up to
        # MAX_CONCURRENT_BATCHES run at once. As soon as batch A is running,
        # batch B is armed in the background. New batches stop when live
        # accounts hit the proxy / max_live ceiling. Each account keeps
        # inviting until Telegram returns a stopping error.
        self.active_workers = []
        self._batch_tasks: List[asyncio.Task] = []
        accounts_in_flight = 0
        in_flight_lock = asyncio.Lock()

        async def _pending_accounts() -> bool:
            async with queue_lock:
                if any(not _is_blocked(d) for d in deferred_accounts):
                    return True
                if any(not _is_blocked(d) for d in remaining_q):
                    return True
                return False

        async def _pop_wave(max_n: int) -> List[dict]:
            async with queue_lock:
                wave: List[dict] = []
                while len(wave) < max_n:
                    doc = None
                    if deferred_accounts:
                        doc = deferred_accounts.pop(0)
                    elif remaining_q:
                        doc = remaining_q.popleft()
                    else:
                        break
                    if _is_blocked(doc):
                        continue
                    wave.append(doc)
                return wave

        async def _take_replacement() -> Optional[dict]:
            async with queue_lock:
                while spare_accounts:
                    doc = spare_accounts.popleft()
                    if not _is_blocked(doc):
                        return doc
                while remaining_q:
                    doc = remaining_q.popleft()
                    if not _is_blocked(doc):
                        return doc
                while deferred_accounts:
                    doc = deferred_accounts.pop(0)
                    if not _is_blocked(doc):
                        return doc
                return None

        async def run_slot(account_doc: dict) -> int:
            """Run a single account slot with batched adds."""
            if not self.is_running:
                return 0
            
            # Get a session for this account
            failure: Dict[str, str] = {}
            async with account_context(account_doc, failure) as worker_account:
                if worker_account is None:
                    # No lease - handle same as before
                    reason = failure.get("reason", "unknown")
                    key = str(account_doc.get("phone", "")).strip()
                    if reason.startswith("chat_stop"):
                        self.chat_parks += 1
                        _note_park()
                        await _block_for_run(key)
                        return 0
                    if _is_blocked(key):
                        return 0
                    if reason.startswith("failed") or not self.is_running:
                        if failure.get("dead") == "1" or "unauthorized/dead" in reason.lower():
                            await _mark_session_failed(key, reason)
                            self._skip_next_launch_delay = True
                        return 0
                    count = account_retry.get(key, 0) + 1
                    no_proxy = reason == "no_proxy"
                    max_attempts = NO_PROXY_LEASE_ATTEMPTS if no_proxy else ADDER_LEASE_ATTEMPTS
                    if count <= max_attempts:
                        account_retry[key] = count
                        async with queue_lock:
                            remaining_q.append(account_doc)
                    else:
                        await _block_for_run(key)
                    return 0

                if self.adder_state:
                    self.adder_state.active_workers += 1

                # Use new batched worker
                db = self.db
                phone = str(account_doc.get("phone", "")).strip()
                clean_phone = phone.replace("+", "")
                fp_seed = account_doc.get("fp_seed", "") or f"{CONFIG.get('FARM_SALT', 'farm-a-2026')}:{clean_phone}"

                peer = worker_account.get("target_peer")
                if peer is None:
                    # Regular /addmembers defers the join to first-contact in
                    # the single-invite path; the batched path joins up front.
                    # (direct_fall already resolved it in account_context.)
                    try:
                        peer, already_in = await _join_and_resolve(worker_account["client"])
                    except Exception as join_exc:
                        if _is_target_chat_stop(join_exc):
                            self.chat_parks += 1
                            _note_park()
                            await _block_for_run(clean_phone)
                            logger.warning(
                                f"ADDER_JOIN_CHAT_STOP | phone={clean_phone} | "
                                f"err={type(join_exc).__name__} | not inviting")
                            return 0
                        logger.warning(
                            f"ADDER_TARGET_PREPARE_FAILED | phone={clean_phone} | error={join_exc}")
                        self.accounts_down += 1
                        return 0
                    worker_account["target_peer"] = peer
                    logger.info(
                        f"ADDER_JOIN_OK | account={clean_phone} | already={already_in}")
                    await _phase_delay()

                peer_id = getattr(peer, "channel_id", None) or getattr(peer, "chat_id", None) or 0

                # Preflight group check (once per group, cached in group_meta)
                group_meta = await asyncio.to_thread(db.get_group_meta, peer_id) if peer_id else None
                if not group_meta:
                    group_meta = await preflight_group(worker_account["client"], peer)
                    group_meta["peer_id"] = peer_id
                    group_meta["source_group"] = public_ref
                    if peer_id:
                        await asyncio.to_thread(db.upsert_group_meta, peer_id, group_meta)
                elif not group_meta.get("source_group"):
                    group_meta["source_group"] = public_ref

                # Cached wall meta goes stale (member count / join-request
                # mode change over time). Refresh it live once instead of
                # trusting a previous run's can_add=False for 24h.
                if group_meta and not group_meta.get("can_add", True):
                    fresh = await preflight_group(worker_account["client"], peer)
                    if not fresh.get("error") and fresh.get("can_add"):
                        fresh["peer_id"] = peer_id
                        fresh["source_group"] = public_ref
                        fresh["wall_hit_at"] = 0
                        if peer_id:
                            await asyncio.to_thread(db.upsert_group_meta, peer_id, fresh)
                        logger.info(
                            f"ADDER_GROUP_META_REFRESHED | group={peer_id} | "
                            f"member_count={fresh.get('member_count')} | stale wall cleared")
                        group_meta = fresh

                # Wall only blocks for the rest of the day, not forever
                _raw_wall = group_meta.get("wall_hit_at") or 0
                try:
                    wall_at = _raw_wall.timestamp() if hasattr(_raw_wall, "timestamp") else float(_raw_wall)
                except (TypeError, ValueError):
                    wall_at = 0
                if not group_meta.get("can_add", True) and wall_at > time.time() - 86400:
                    logger.warning(f"ADDER_GROUP_CANNOT_ADD | {clean_phone} | group={peer_id}")
                    self.chat_parks += 1
                    _note_park()
                    await _block_for_run(clean_phone)
                    return 0

                # Check daily cap
                day_key = datetime.utcnow().strftime("%Y-%m-%d")
                if not await asyncio.to_thread(db.check_daily_cap, clean_phone, day_key, "adds"):
                    logger.warning(f"ADDER_DAILY_CAP_EXCEEDED | {clean_phone}")
                    await _rest_account_24h(clean_phone, "DAILY_CAP")
                    return 0

                # Check job lock - one job type per account per day
                if not await asyncio.to_thread(db.take_job_lock, clean_phone, "add", day_key):
                    logger.warning(f"ADDER_JOB_LOCK_DENIED | {clean_phone} | already locked for today")
                    return 0

                if self._direct_fall:
                    added, needs_replace = await run_batched_adder_worker(
                        worker_account=worker_account,
                        members_queue=members_queue,
                        db=db,
                        adder_state=self.adder_state,
                        direct_fall=self._direct_fall,
                        target_peer=peer,
                        group_meta=group_meta,
                        fp_seed=fp_seed,
                        update_callback=update_callback,
                        rest_callback=_rest_account_24h,
                    )
                else:
                    # Regular mode: simple username single-invite worker.
                    # The batched phone path cannot add username-only
                    # scraped members (the bulk of the pool).
                    added, needs_replace = await run_simple_adder_worker(
                        worker_account=worker_account,
                        members_queue=members_queue,
                        db=db,
                        adder_state=self.adder_state,
                        target_peer=peer,
                        group_meta=group_meta,
                        update_callback=update_callback,
                        rest_callback=_rest_account_24h,
                    )

                self.total_added += added
                logger.info(f"ADDER_SLOT_DONE | {clean_phone} | added={added} | needs_replace={needs_replace}")
                return added

        async def run_batch(wave: List[dict], label: str) -> None:
            logger.info(
                "ADDER_CONNECT | slot=%s | accounts=%s | members_left=%s",
                label, len(wave), members_queue.qsize(),
            )
            await _emit(f"📦 Batch {label} started | accounts={len(wave)}")
            tasks = []
            for i, doc in enumerate(wave):
                if not self.is_running:
                    break
                if i:
                    delay = random.uniform(*ACCOUNT_LAUNCH_DELAY)
                    if delay > 0:
                        await asyncio.sleep(delay)
                task = asyncio.create_task(run_slot(doc))
                tasks.append(task)
                self.active_workers.append(task)
            results = await asyncio.gather(*tasks, return_exceptions=True) if tasks else []
            added_this_batch = 0
            for result in results:
                if isinstance(result, int):
                    added_this_batch += result
            logger.info(
                "ADDER_CONNECT_DONE | slot=%s | added=%s | campaign_total=%s",
                label, added_this_batch, self.total_added,
            )
            self.batch_reports.append({
                "label": label,
                "added": added_this_batch,
                "accounts": len(wave),
            })
            await _emit(
                f"📦 Batch {label} added {added_this_batch} members "
                f"(campaign total={self.total_added})"
            )

        async def dispatch_batches() -> None:
            nonlocal accounts_in_flight
            while self.is_running:
                live = [t for t in self._batch_tasks if not t.done()]
                self._batch_tasks = live

                if self._stop_new_batches:
                    if live:
                        await asyncio.gather(*live, return_exceptions=True)
                    break

                if members_queue.empty() and self._batch_index > 0:
                    if live:
                        await asyncio.gather(*live, return_exceptions=True)
                    break

                pending = await _pending_accounts()
                if not pending:
                    if live:
                        await asyncio.wait(live, return_when=asyncio.FIRST_COMPLETED)
                        continue
                    break

                at_batch_cap = len(live) >= MAX_CONCURRENT_BATCHES
                at_proxy_cap = accounts_in_flight >= MAX_LIVE_ACCOUNTS
                if at_batch_cap or at_proxy_cap:
                    if not live:
                        break
                    await asyncio.wait(live, return_when=asyncio.FIRST_COMPLETED)
                    continue

                room = MAX_LIVE_ACCOUNTS - accounts_in_flight
                if self._direct_fall and self._batch_index > 0:
                    if self._skip_next_launch_delay:
                        self._skip_next_launch_delay = False
                    else:
                        delay = random.uniform(*ACCOUNT_LAUNCH_DELAY)
                        if delay > 0:
                            await asyncio.sleep(delay)
                        if not self.is_running:
                            break
                wave = await _pop_wave(min(BATCH_SIZE, room))
                if not wave:
                    if live:
                        await asyncio.wait(live, return_when=asyncio.FIRST_COMPLETED)
                        continue
                    break

                label = _batch_letter(self._batch_index)
                self._batch_index += 1
                async with in_flight_lock:
                    accounts_in_flight += len(wave)
                wave_size = len(wave)

                async def _guarded(_wave=wave, _label=label, _n=wave_size) -> None:
                    nonlocal accounts_in_flight
                    try:
                        await run_batch(_wave, _label)
                    finally:
                        async with in_flight_lock:
                            accounts_in_flight = max(0, accounts_in_flight - _n)

                task = asyncio.create_task(_guarded())
                self._batch_tasks.append(task)
                # Yield so batch A actually starts running before we arm B.
                await asyncio.sleep(0)

            leftover = [t for t in self._batch_tasks if not t.done()]
            if leftover:
                await asyncio.gather(*leftover, return_exceptions=True)

        try:
            await dispatch_batches()
        except asyncio.CancelledError:
            pending = [
                t for t in list(self.active_workers) + list(self._batch_tasks)
                if t is not None and not t.done()
            ]
            for t in pending:
                t.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)

        remaining_members = members_queue.qsize()
        if self.adder_state:
            if remaining_members:
                self.adder_state.stop("Stopped")
            else:
                self.adder_state.stop("Completed")

        parked = int(self.chat_parks) + int(self.flood_drops)
        skipped = int(self.total_skipped)
        summary_tail = (
            f"✅ Added: {self.total_added} • ⏭️ Skipped: {skipped} • "
            f"🅿️ Parked: {parked} • 💀 Dead: {self.accounts_down}"
        )

        if (
            self.accounts_acquired > 0
            and self.total_added == 0
            and self.flood_drops >= self.accounts_acquired
        ):
            return (
                f"🚫 All {self.flood_drops} accounts are flood-limited by Telegram (PeerFlood)\n"
                f"⏳ Wait 12–24h, then try `/addmembers` again"
            )

        if self._stop_new_batches and remaining_members:
            return (
                f"⚠️ Stopped: this target banned further invites "
                f"({self.chat_parks} accounts parked for this group)\n"
                f"{summary_tail} • ⏳ Remaining: {remaining_members}"
            )

        if remaining_members and (self.accounts_down + parked) >= max(1, self.accounts_acquired):
            return (
                f"⚠️ Stopped with members remaining • {summary_tail} • "
                f"⏳ Remaining: {remaining_members}"
            )

        if remaining_members:
            return (
                f"⚠️ Stopped with members remaining • {summary_tail} • "
                f"⏳ Remaining: {remaining_members}"
            )

        return f"{summary_tail}"

    def halt_engine(self):
        """Kills active loop variables instantly safely."""
        self.is_running = False
        if hasattr(self, 'adder_state') and self.adder_state:
            self.adder_state.stop()
        if hasattr(self, 'active_workers'):
            for worker in self.active_workers:
                worker.cancel()
        if hasattr(self, '_batch_tasks'):
            for task in self._batch_tasks:
                task.cancel()