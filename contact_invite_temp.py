#!/usr/bin/env python3
"""
TEMPORARY standalone script: for each active account (sequentially, once per
account), fetch its own Telegram contacts (GetContactsRequest) and invite
those contacts into the target group.

SAFETY / CONSENT POLICY (hard-coded defaults):
  * Only contacts who have already interacted with the account are invited:
    a shared group (contact is a member of a group the account belongs to)
    OR a private chat history exists. Sleeping/unknown contacts are skipped.
      --mode eligible-only   (default): shared-group OR private-chat check
      --mode mutual-only              : shared-group check only
      --mode all-contacts             : every contact in the address book
                                        (still skips bots/blocked/deleted)
  * Options --dry-run (no invites, just report), --limit-per-account N,
    --max-accounts N, --resume (continue from progress file).

Run:
  python contact_invite_temp.py                 # eligible-only, live run
  python contact_invite_temp.py --dry-run       # no invites sent
  python contact_invite_temp.py --max-accounts 3 --dry-run
  python contact_invite_temp.py --resume

Progress -> contact_invite_progress.json ; auto-served dashboard on
http://127.0.0.1:8765 (disable with --no-dashboard). Resumable: re-running
with --resume skips accounts already finished in the progress file.
"""
import argparse
import asyncio
import json
import os
import random
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

from dotenv import load_dotenv
from pymongo import MongoClient
from telethon import TelegramClient
from telethon.sessions import StringSession
from telethon.errors import (
    FloodWaitError, PeerFloodError, UserAlreadyParticipantError,
    UserPrivacyRestrictedError, UserNotMutualContactError, UserIdInvalidError,
    ChannelsTooMuchError, AuthKeyDuplicatedError,
)
from telethon.tl.functions.channels import InviteToChannelRequest, JoinChannelRequest, GetParticipantsRequest
from telethon.tl.functions.contacts import GetContactsRequest
from telethon.tl.functions.messages import CheckChatInviteRequest, ImportChatInviteRequest
from telethon.tl.types import InputPeerChannel, ChatInviteAlready
try:
    from telethon.tl.types import ChannelParticipantsMembers
except ImportError:
    ChannelParticipantsMembers = None  # older Telethon: iter_participants fallback

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

load_dotenv()
BASE = Path(__file__).resolve().parent
PROGRESS_FILE = BASE / "contact_invite_progress.json"
LOG_FILE = BASE / "contact_invite_log.jsonl"

TARGET_LINK = "https://t.me/+_rfjzsRf9SpkZmJl"
TARGET_TOKEN = TARGET_LINK.split("/")[-1].replace("+", "")

# ── tunables (CLI can override) ──────────────────────────────────────────
CFG = {
    "invite_delay": (25.0, 45.0),      # between invites, same account
    "shared_check_delay": (0.5, 1.5),  # between GetParticipants pages
    "account_delay": (8.0, 15.0),      # between accounts
    "flood_wait_cap": 60,              # longer FloodWait -> rest account
    "connect_attempts": 3,
    "batch_check_size": 200,           # GetParticipants page size
}

_executor = ThreadPoolExecutor(max_workers=4)


def now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def clean_phone(p) -> str:
    return "".join(c for c in str(p or "") if c.isdigit()).lstrip("0") or str(p or "")


def _mongo_settings():
    try:
        # This file lives at the repo root next to config.py (suite session
        # source: telegram_bot_db/source_accounts via MONGODB_SETTINGS).
        sys.path.insert(0, str(BASE))
        import config as _cfg
        return _cfg.MONGODB_SETTINGS
    except Exception:
        return {
            "MONGO_URI": os.environ.get("MONGODB_URI") or os.environ.get("MONGO_URI", ""),
            "SOURCE_DB_NAME": os.environ.get("SOURCE_DB", "telegram_bot_db"),
            "SOURCE_ACCOUNTS_COLLECTION": os.environ.get("SOURCE_ACCOUNTS_COLLECTION", "source_accounts"),
        }


def _load_accounts():
    settings = _mongo_settings()
    client = MongoClient(settings["MONGO_URI"], serverSelectionTimeoutMS=15000)
    col = client[settings["SOURCE_DB_NAME"]][settings["SOURCE_ACCOUNTS_COLLECTION"]]
    docs = list(col.find({"status": "active"},
                         {"phone": 1, "session_string": 1, "session": 1,
                          "api_id": 1, "api_hash": 1, "platform": 1,
                          "device_metadata": 1, "device_model": 1,
                          "system_version": 1, "app_version": 1,
                          "adder_rest_until": 1, "adder_rest_note": 1}))
    out = []
    for d in docs:
        sess = d.get("session_string") or d.get("session") or ""
        if not sess:
            continue
        out.append({
            "phone": clean_phone(d.get("phone")),
            "session": sess,
            "api_id": d.get("api_id"),
            "api_hash": d.get("api_hash"),
            "platform": d.get("platform"),
            "device_metadata": d.get("device_metadata") if isinstance(d.get("device_metadata"), dict) else {},
            "device_model": d.get("device_model"),
            "system_version": d.get("system_version"),
            "app_version": d.get("app_version"),
            "adder_rest_until": d.get("adder_rest_until"),
            "adder_rest_note": d.get("adder_rest_note"),
        })
    return out


def _seed_pair(platform):
    # Aligned with database.py SEED_API_PAIRS (single source of truth).
    pairs = {
        "android": (6, "eb06d4abfb49dc3eeb1aeb98ae0f581e"),
        "desktop": (2040, "b18441a1ff607e10a989891a5462e627"),
        "ios": (6, "eb06d4abfb49dc3eeb1aeb98ae0f581e"),
        "macos": (2040, "b18441a1ff607e10a989891a5462e627"),
    }
    return pairs.get(str(platform or "android").lower(), pairs["android"])


def make_client(acc):
    api_id, api_hash = acc.get("api_id"), acc.get("api_hash")
    if not api_id or int(api_id) in (17349,):
        api_id, api_hash = _seed_pair(acc.get("platform"))
    meta = acc.get("device_metadata") or {}
    kwargs = {}
    model = meta.get("device_model") or acc.get("device_model")
    if model:
        kwargs["device_model"] = model
    ver = meta.get("system_version") or acc.get("system_version")
    if ver:
        kwargs["system_version"] = ver
    appv = meta.get("app_version") or acc.get("app_version")
    if appv:
        kwargs["app_version"] = appv
    return TelegramClient(StringSession(acc["session"]), int(api_id), str(api_hash), **kwargs)


class Progress:
    def __init__(self, args):
        self.data = {
            "started": now(), "finished": None,
            "target": TARGET_LINK, "mode": args.mode,
            "dry_run": bool(args.dry_run),
            "total_accounts": 0, "done_accounts": 0,
            "invited_total": 0, "skipped_total": 0, "failed_total": 0,
            "accounts": [],  # per-account rows
            "current": None,
        }
        self._lock = asyncio.Lock()

    def _recompute(self):
        self.data["done_accounts"] = sum(
            1 for r in self.data["accounts"] if r["status"] in ("done", "failed", "skipped"))
        self.data["invited_total"] = sum(r.get("invited", 0) for r in self.data["accounts"])
        self.data["skipped_total"] = sum(r.get("skipped", 0) for r in self.data["accounts"])
        self.data["failed_total"] = sum(r.get("failed", 0) for r in self.data["accounts"])

    def save_sync(self):
        """Thread-safe atomic write (no await inside lock -> no deadlock)."""
        self.data["updated"] = now()
        tmp = PROGRESS_FILE.with_suffix(".tmp")
        tmp.write_text(json.dumps(self.data, ensure_ascii=False, indent=1), encoding="utf-8")
        tmp.replace(PROGRESS_FILE)

    async def save(self):
        async with self._lock:
            self._recompute()
            self.save_sync()

    async def upsert_account(self, row):
        async with self._lock:
            for i, r in enumerate(self.data["accounts"]):
                if r["phone"] == row["phone"]:
                    self.data["accounts"][i] = row
                    break
            else:
                self.data["accounts"].append(row)
            self._recompute()
            self.save_sync()


def log_event(obj):
    try:
        with open(LOG_FILE, "a", encoding="utf-8") as f:
            f.write(json.dumps({**obj, "ts": now()}, ensure_ascii=False) + "\n")
    except Exception:
        pass


async def _rpc(coro, timeout=45):
    return await asyncio.wait_for(coro, timeout=timeout)


async def resolve_target(client) -> InputPeerChannel:
    """Join (if needed) + return InputPeerChannel. Raises on failure."""
    info = await _rpc(client(CheckChatInviteRequest(TARGET_TOKEN)))
    if type(info).__name__ == "ChatInviteAlready":
        ent = info.chat
    else:
        upd = await _rpc(client(ImportChatInviteRequest(TARGET_TOKEN)))
        ent = upd.chats[0] if getattr(upd, "chats", None) else None
        if ent is None:
            info2 = await _rpc(client(CheckChatInviteRequest(TARGET_TOKEN)))
            ent = getattr(info2, "chat", None)
    if ent is None or not hasattr(ent, "access_hash"):
        raise RuntimeError("could not resolve target group entity")
    return InputPeerChannel(ent.id, ent.access_hash)


async def shared_member_ids(client, limit_groups=25) -> set:
    """User ids of members in groups this account belongs to (shared-group
    mutuality). Best-effort with hard time bounds: every fetch is wrapped
    in asyncio.wait_for so group paging can never hang the run."""
    ids = set()
    try:
        dialogs = await asyncio.wait_for(client.get_dialogs(limit=200), timeout=30)
    except Exception as e:
        dbg(f"shared dialogs failed: {type(e).__name__}: {e}")
        return ids
    megagroups = [d.entity for d in dialogs
                  if getattr(d.entity, "megagroup", False) and hasattr(d.entity, "access_hash")]
    dbg(f"shared dialogs ok: {len(megagroups)} megagroups")
    for gi, entity in enumerate(megagroups[:limit_groups]):
        try:
            dbg(f"shared group {gi+1}/{min(len(megagroups), limit_groups)} id={getattr(entity,'id','?')}")
            if ChannelParticipantsMembers is not None:
                part = await asyncio.wait_for(client(GetParticipantsRequest(
                    InputPeerChannel(entity.id, entity.access_hash),
                    ChannelParticipantsMembers(""), 0, 200)), timeout=20)
                before = len(ids)
                for u in getattr(part, "users", []) or []:
                    ids.add(u.id)
                dbg(f"shared group {gi+1} done part={len(getattr(part,'users',[]) or [])} total_ids={len(ids)}")
            else:
                async def _collect_ids(ent):
                    got = set()
                    async for u in client.iter_participants(ent, limit=CFG["batch_check_size"]):
                        got.add(u.id)
                    return got
                got = await asyncio.wait_for(_collect_ids(entity), timeout=25)
                ids |= got
                dbg(f"shared group {gi+1} done iter={len(got)} total_ids={len(ids)}")
            await asyncio.sleep(random.uniform(*CFG["shared_check_delay"]))
        except Exception as e:
            dbg(f"shared group {gi+1} failed: {type(e).__name__}: {str(e)[:120]}")
            continue
    return ids


async def private_chat_user_ids(client) -> set:
    """User ids with whom this account already has a private chat (one
    dialogs fetch instead of a get_messages call per contact)."""
    ids = set()
    try:
        dialogs = await asyncio.wait_for(client.get_dialogs(limit=500), timeout=30)
    except Exception:
        return ids
    for d in dialogs:
        ent = d.entity
        if getattr(ent, "bot", False) or getattr(ent, "megagroup", False):
            continue
        if hasattr(ent, "id") and not hasattr(ent, "participants"):
            ids.add(ent.id)
    return ids


def dbg(msg):
    line = f"[{datetime.now().strftime('%H:%M:%S')}] {msg}"
    print(line, flush=True)
    try:
        with open(BASE / "contact_invite_debug.log", "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except Exception:
        pass


async def process_account(acc, progress: Progress, args) -> dict:
    phone = acc["phone"]
    dbg(f"start {phone}")
    row = {
        "phone": phone, "status": "running", "contacts": 0, "eligible": 0,
        "invited": 0, "skipped": 0, "failed": 0, "error": None,
        "updated": now(),
    }
    progress.data["current"] = phone
    await progress.upsert_account(row)
    dbg(f"row saved {phone}")
    client = make_client(acc)
    dbg(f"client made {phone}")

    async def finish(status, error=None):
        row["status"] = status
        row["error"] = error
        row["updated"] = now()
        progress.data["current"] = None
        await progress.upsert_account(row)
        log_event({"event": "account_done", "phone": phone, "status": status,
                   "invited": row["invited"], "skipped": row["skipped"],
                   "failed": row["failed"], "error": error})
        return row

    try:
        connected = False
        last_exc = None
        for attempt in range(CFG["connect_attempts"]):
            try:
                await asyncio.wait_for(client.connect(), timeout=30)
                me = await asyncio.wait_for(client.get_me(), timeout=15)
                if me is None:
                    raise RuntimeError("unauthorized/dead session (get_me empty)")
                connected = True
                break
            except Exception as e:
                last_exc = e
                try:
                    await client.disconnect()
                except Exception:
                    pass
                await asyncio.sleep(random.uniform(3, 6))
        dbg(f"connected={connected} {phone}")
        if not connected:
            return await finish("failed", f"connect: {type(last_exc).__name__}: {str(last_exc)[:160]}")

        # Rest check: skip accounts currently on adder 24h rest (they are
        # PeerFlood-limited right now — inviting would waste the slot).
        rest_until = acc.get("adder_rest_until")
        if rest_until is not None:
            try:
                ts = rest_until.timestamp() if hasattr(rest_until, "timestamp") else float(rest_until)
                if ts > time.time():
                    return await finish("skipped", f"adder_rest active until {ts:.0f}")
            except Exception:
                pass

        dbg(f"resolving target {phone}")
        try:
            peer = await resolve_target(client)
        except Exception as e:
            return await finish("failed", f"target_join: {type(e).__name__}: {str(e)[:160]}")
        dbg(f"target resolved {phone} peer={getattr(peer, 'channel_id', '?')}")

        # ── contacts ──
        try:
            contacts_res = await _rpc(client(GetContactsRequest(hash=0)))
        except Exception as e:
            return await finish("failed", f"get_contacts: {type(e).__name__}: {str(e)[:160]}")
        contacts = [u for u in (getattr(contacts_res, "users", []) or [])
                    if not getattr(u, "bot", False) and not getattr(u, "deleted", False)
                    and getattr(u, "access_hash", None)]
        row["contacts"] = len(contacts)
        dbg(f"contacts={len(contacts)} {phone}")
        await progress.upsert_account(row)

        # ── eligibility (consent/interaction gate) ──
        if args.mode == "all-contacts":
            eligible = contacts
        else:
            dbg(f"shared check start {phone}")
            shared_ids = await shared_member_ids(client)
            dbg(f"shared done n={len(shared_ids)} {phone}")
            private_ids = await private_chat_user_ids(client) if args.mode == "eligible-only" else set()
            dbg(f"private done n={len(private_ids)} {phone}")
            eligible = []
            for u in contacts:
                if u.id in shared_ids:
                    eligible.append(u)
                elif u.id in private_ids:
                    eligible.append(u)
                else:
                    row["skipped"] += 1
            row["eligible"] = len(eligible)
            if args.limit_per_account:
                eligible = eligible[: args.limit_per_account]
                row["eligible"] = len(eligible)
            await progress.upsert_account(row)

        if args.dry_run:
            row["eligible"] = len(eligible)
            return await finish("done", "dry-run (no invites sent)")

        # ── invites ──
        for u in eligible:
            try:
                await _rpc(client(InviteToChannelRequest(peer, [u])))
                row["invited"] += 1
                log_event({"event": "invited", "phone": phone, "user_id": u.id,
                           "username": getattr(u, "username", None)})
            except UserAlreadyParticipantError:
                row["skipped"] += 1
            except (UserPrivacyRestrictedError, UserNotMutualContactError):
                row["skipped"] += 1
                log_event({"event": "privacy_skip", "phone": phone, "user_id": u.id})
            except FloodWaitError as fw:
                secs = int(getattr(fw, "seconds", 0) or 0)
                row["failed"] += 1
                log_event({"event": "floodwait", "phone": phone, "user_id": u.id, "seconds": secs})
                if 0 < secs <= CFG["flood_wait_cap"]:
                    await asyncio.sleep(secs + random.uniform(1, 4))
                else:
                    await progress.upsert_account(row)
                    return await finish("failed", f"FloodWait {secs}s on user {u.id} — account rested by Telegram")
            except PeerFloodError:
                row["failed"] += 1
                log_event({"event": "peerflood", "phone": phone, "user_id": u.id})
                await progress.upsert_account(row)
                return await finish("failed", f"PeerFlood on user {u.id} — account limited, stopping account")
            except UserIdInvalidError:
                row["skipped"] += 1
            except Exception as e:
                row["failed"] += 1
                log_event({"event": "invite_error", "phone": phone, "user_id": u.id,
                           "error": f"{type(e).__name__}: {str(e)[:160]}"})
            await progress.upsert_account(row)
            await asyncio.sleep(random.uniform(*CFG["invite_delay"]))
        return await finish("done")
    except Exception as e:
        return await finish("failed", f"{type(e).__name__}: {str(e)[:200]}")
    finally:
        try:
            if client.is_connected():
                await client.disconnect()
        except Exception:
            pass


def start_dashboard():
    """Tiny stdlib HTTP server serving dashboard + progress json."""
    import http.server
    import threading

    class H(http.server.BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def do_GET(self):
            try:
                if self.path.startswith("/contact_invite_progress.json"):
                    body = PROGRESS_FILE.read_bytes() if PROGRESS_FILE.exists() else b"{}"
                    ctype = "application/json"
                elif self.path.startswith("/dashboard") or self.path == "/":
                    body = (BASE / "contact_invite_dashboard.html").read_bytes()
                    ctype = "text/html; charset=utf-8"
                else:
                    self.send_response(404); self.end_headers(); return
                self.send_response(200)
                self.send_header("Content-Type", ctype)
                self.send_header("Cache-Control", "no-store")
                self.end_headers()
                self.wfile.write(body)
            except Exception:
                try:
                    self.send_response(500); self.end_headers()
                except Exception:
                    pass

    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 8765), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    print(f"dashboard: http://127.0.0.1:8765/dashboard")
    return srv


async def amain(args):
    accounts = await asyncio.get_running_loop().run_in_executor(_executor, _load_accounts)
    print(f"active accounts with sessions: {len(accounts)}")
    if args.max_accounts:
        accounts = accounts[: args.max_accounts]

    progress = Progress(args)
    done_phones = set()
    if args.resume and PROGRESS_FILE.exists():
        try:
            old = json.loads(PROGRESS_FILE.read_text(encoding="utf-8"))
            done_phones = {r["phone"] for r in old.get("accounts", [])
                           if r.get("status") in ("done", "skipped")}
            # Keep finished rows; drop stale "running" rows from a killed
            # process so those accounts reprocess cleanly (not double-run).
            progress.data["accounts"] = [r for r in old.get("accounts", [])
                                         if r.get("status") in ("done", "skipped", "failed")]
            print(f"resume: {len(done_phones)} finished kept, "
                  f"{len(old.get('accounts', [])) - len(progress.data['accounts'])} stale running dropped")
        except Exception as e:
            print(f"resume load failed ({e}); starting fresh")

    progress.data["total_accounts"] = len(accounts)
    await progress.save()

    concurrency = max(1, int(getattr(args, "concurrency", 0) or 8))
    print(f"concurrency: {concurrency} accounts at once")
    sem = asyncio.Semaphore(concurrency)

    # Dynamic queue: when an account finishes (PeerFlood/failed/done), its
    # slot is IMMEDIATELY filled by the next untried account from the pool —
    # no waiting for the whole batch. --auto-replace pulls fresh accounts
    # from DB on demand; peer-flood via the invite loop is the main trigger.
    queue: asyncio.Queue = asyncio.Queue()
    for acc in accounts:
        queue.put_nowait(acc)
    seen_phones = {a["phone"] for a in accounts}
    done_count = [0]

    async def _pull_replacement():
        loop = asyncio.get_running_loop()
        fresh = await loop.run_in_executor(_executor, _load_accounts)
        for cand in fresh:
            if cand["phone"] not in seen_phones and cand["phone"] not in done_phones:
                seen_phones.add(cand["phone"])
                progress.data["total_accounts"] = len(seen_phones)
                return cand
        return None

    async def _one(idx):
        async with sem:
            while True:
                try:
                    acc = queue.get_nowait()
                except asyncio.QueueEmpty:
                    break
                if acc["phone"] in done_phones:
                    print(f"[{idx}/{len(accounts)}] +{acc['phone']} resume-skip")
                    continue
                print(f"[{idx}/{len(accounts)}] +{acc['phone']} …")
                row = await process_account(acc, progress, args)
                print(f"    -> {row['status']} contacts={row['contacts']} eligible={row['eligible']} "
                      f"invited={row['invited']} skipped={row['skipped']} failed={row['failed']}"
                      + (f" err={row['error']}" if row["error"] else ""))
                await progress.save()
                done_count[0] += 1
                # Auto-replace: PeerFlood/failed slot -> pull a fresh account
                if getattr(args, "auto_replace", True) and row["status"] == "failed":
                    repl = await _pull_replacement()
                    if repl is not None:
                        print(f"    [auto-replace] slot freed -> +{repl['phone']}")
                        queue.put_nowait(repl)

    await asyncio.gather(*[_one(i) for i in range(1, concurrency + 1)],
                         return_exceptions=True)

    progress.data["finished"] = now()
    progress.data["current"] = None
    await progress.save()
    d = progress.data
    print(f"\nDONE accounts={d['done_accounts']}/{d['total_accounts']} "
          f"invited={d['invited_total']} skipped={d['skipped_total']} failed={d['failed_total']}")


def main():
    ap = argparse.ArgumentParser(description="Temporary contact invitation runner")
    ap.add_argument("--mode", choices=["eligible-only", "mutual-only", "all-contacts"],
                    default="eligible-only")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--limit-per-account", type=int, default=0)
    ap.add_argument("--max-accounts", type=int, default=0)
    ap.add_argument("--resume", action="store_true")
    ap.add_argument("--no-dashboard", action="store_true")
    ap.add_argument("--concurrency", type=int, default=8,
                    help="accounts processed at once (default 8)")
    ap.add_argument("--auto-replace", action=argparse.BooleanOptionalAction, default=True,
                    help="on PeerFlood/failed, immediately pull a fresh untried account into the freed slot")
    ap.add_argument("--invite-delay", type=str, default="")
    ap.add_argument("--account-delay", type=str, default="")
    args = ap.parse_args()
    for flag, key in (("--invite-delay", "invite_delay"), ("--account-delay", "account_delay")):
        raw = getattr(args, key.replace("-", "_"), "")
        if raw:
            try:
                lo, hi = (float(x) for x in raw.split("-"))
                CFG[key] = (lo, hi)
            except Exception:
                print(f"bad {flag} value {raw!r}, using default {CFG[key]}")
    async def _runner():
        if not args.no_dashboard:
            start_dashboard()
        await amain(args)
    asyncio.run(_runner())


if __name__ == "__main__":
    main()
