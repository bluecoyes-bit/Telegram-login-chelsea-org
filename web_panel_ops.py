#!/usr/bin/env python3
"""Telegram-Panel operations exposed on the existing web console.

Individual and bulk: reaction, poll vote, leave, block, private message, comment.
Plus keyword / ignore lists, group inventory, and stats. Joining already lives
on /api/console/join-chat.
"""

from __future__ import annotations

import json
import os
import re
import asyncio
from typing import Any, List, Optional

from fastapi import APIRouter
from pydantic import BaseModel, Field
from telethon.tl.functions.channels import JoinChannelRequest, LeaveChannelRequest
from telethon.tl.functions.contacts import BlockRequest
from telethon.tl.functions.messages import (
    GetDiscussionMessageRequest,
    SendReactionRequest,
    SendVoteRequest,
)
from telethon.tl.types import ReactionEmoji

STATE_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "panel_state.json")
_LINK_RE = re.compile(r"(?:https?://)?t\.me/(c/)?([^/\s]+)/(\d+)", re.I)


class PhoneLinkBody(BaseModel):
    phone: str = ""
    link: str = ""
    reaction: str = "👍"
    option: int = 1
    text: str = ""
    target: str = ""
    message: str = ""


class BulkBody(BaseModel):
    link: str = ""
    target: str = ""
    reaction: str = "👍"
    option: int = 1
    text: str = ""
    message: str = ""
    account_limit: int = Field(default=5, ge=1, le=30)


class KeywordBody(BaseModel):
    keyword: str = ""


class IgnoreBody(BaseModel):
    user_id: str = ""


def _load_state() -> dict:
    try:
        with open(STATE_PATH, "r", encoding="utf-8") as fh:
            data = json.load(fh)
        if isinstance(data, dict):
            return data
    except Exception:
        pass
    return {"keywords": [], "ignored_users": [], "groups": []}


def _save_state(data: dict) -> None:
    with open(STATE_PATH, "w", encoding="utf-8") as fh:
        json.dump(data, fh, indent=2, ensure_ascii=False)


def _clean_target(raw: str) -> str:
    text = (raw or "").strip()
    text = text.replace("https://t.me/", "").replace("http://t.me/", "").replace("@", "")
    return text.strip().strip("/")


def _message_ref(link: str) -> tuple[Any, int]:
    match = _LINK_RE.search(link or "")
    if not match:
        raise ValueError("Use a message link like https://t.me/name/123")
    private, name, mid = match.group(1), match.group(2), int(match.group(3))
    peer: Any = int(f"-100{name}") if private else name
    return peer, mid


def _ok(message: str, **extra) -> dict:
    return {"status": "success", "message": message, **extra}


def _err(reason: str) -> dict:
    return {"status": "error", "reason": str(reason)[:240]}


def register_panel_routes(router: APIRouter) -> None:
    @router.post("/api/console/reaction")
    async def reaction(body: PhoneLinkBody):
        return await _one(body.phone, lambda c: _react(c, body.link, body.reaction))

    @router.post("/api/console/bulk-reaction")
    async def bulk_reaction(body: BulkBody):
        return await _many(body.account_limit, lambda c: _react(c, body.link, body.reaction), "reaction")

    @router.post("/api/console/poll-vote")
    async def poll_vote(body: PhoneLinkBody):
        return await _one(body.phone, lambda c: _vote(c, body.link, body.option))

    @router.post("/api/console/bulk-poll-vote")
    async def bulk_poll(body: BulkBody):
        return await _many(body.account_limit, lambda c: _vote(c, body.link, body.option), "poll")

    @router.post("/api/console/leave-chat")
    async def leave_chat(body: PhoneLinkBody):
        return await _one(body.phone, lambda c: _leave(c, body.target))

    @router.post("/api/console/bulk-leave")
    async def bulk_leave(body: BulkBody):
        return await _many(body.account_limit, lambda c: _leave(c, body.target), "leave")

    @router.post("/api/console/block-user")
    async def block_user(body: PhoneLinkBody):
        return await _one(body.phone, lambda c: _block(c, body.target))

    @router.post("/api/console/bulk-block")
    async def bulk_block(body: BulkBody):
        return await _many(body.account_limit, lambda c: _block(c, body.target), "block")

    @router.post("/api/console/send-private")
    async def send_private(body: PhoneLinkBody):
        return await _one(body.phone, lambda c: _dm(c, body.target, body.message))

    @router.post("/api/console/bulk-send-private")
    async def bulk_dm(body: BulkBody):
        return await _many(body.account_limit, lambda c: _dm(c, body.target, body.message), "message")

    @router.post("/api/console/comment")
    async def comment(body: PhoneLinkBody):
        return await _one(body.phone, lambda c: _comment(c, body.link, body.text))

    @router.post("/api/console/bulk-comment")
    async def bulk_comment(body: BulkBody):
        return await _many(body.account_limit, lambda c: _comment(c, body.link, body.text), "comment")

    @router.post("/api/console/bulk-join")
    async def bulk_join(body: BulkBody):
        return await _many(body.account_limit, lambda c: _join(c, body.target or body.link), "join")

    @router.get("/api/console/keywords")
    async def list_keywords():
        return {"status": "success", "keywords": _load_state().get("keywords") or []}

    @router.post("/api/console/keywords")
    async def add_keyword(body: KeywordBody):
        word = body.keyword.strip()
        if not word:
            return _err("Keyword is empty")
        state = _load_state()
        words = [w for w in (state.get("keywords") or []) if w.lower() != word.lower()]
        words.append(word)
        state["keywords"] = words[:200]
        _save_state(state)
        return _ok("Keyword saved", keywords=state["keywords"])

    @router.delete("/api/console/keywords/{keyword}")
    async def remove_keyword(keyword: str):
        state = _load_state()
        state["keywords"] = [w for w in (state.get("keywords") or []) if w.lower() != keyword.lower()]
        _save_state(state)
        return _ok("Keyword removed", keywords=state["keywords"])

    @router.get("/api/console/ignored-users")
    async def list_ignored():
        return {"status": "success", "ignored_users": _load_state().get("ignored_users") or []}

    @router.post("/api/console/ignored-users")
    async def add_ignored(body: IgnoreBody):
        user = body.user_id.strip().lstrip("@")
        if not user:
            return _err("User is empty")
        state = _load_state()
        users = [u for u in (state.get("ignored_users") or []) if str(u).lower() != user.lower()]
        users.append(user)
        state["ignored_users"] = users[:500]
        _save_state(state)
        return _ok("User ignored", ignored_users=state["ignored_users"])

    @router.delete("/api/console/ignored-users/{user_id}")
    async def remove_ignored(user_id: str):
        state = _load_state()
        state["ignored_users"] = [
            u for u in (state.get("ignored_users") or []) if str(u).lower() != user_id.lower()
        ]
        _save_state(state)
        return _ok("User removed", ignored_users=state["ignored_users"])

    @router.get("/api/console/groups")
    async def list_groups():
        return {"status": "success", "groups": _load_state().get("groups") or []}

    @router.post("/api/console/update-groups")
    async def update_groups():
        from web_console import managed_web_session

        phones = await _active_phones(3)
        found: List[dict] = []
        seen = set()
        for phone in phones:
            try:
                async with managed_web_session(phone) as (client, _lease):
                    dialogs = await client.get_dialogs(limit=80)
                    for dialog in dialogs:
                        if not getattr(dialog, "is_group", False) and not getattr(dialog, "is_channel", False):
                            continue
                        key = str(dialog.id)
                        if key in seen:
                            continue
                        seen.add(key)
                        found.append({"id": key, "title": dialog.title or key, "phone": phone})
            except Exception:
                continue
            await asyncio.sleep(0.4)
        state = _load_state()
        state["groups"] = found[:400]
        _save_state(state)
        return _ok(f"Indexed {len(found)} groups", groups=state["groups"])

    @router.get("/api/console/stats")
    async def stats():
        from web_console import _db

        accounts = []
        if _db:
            try:
                accounts = await _db.get_all_suite_sessions()
            except Exception:
                accounts = []
        active = sum(1 for a in accounts if str(a.get("status") or "").lower() == "active")
        state = _load_state()
        return {
            "status": "success",
            "total_accounts": len(accounts),
            "active_accounts": active,
            "failed_accounts": max(0, len(accounts) - active),
            "total_groups": len(state.get("groups") or []),
            "keywords": len(state.get("keywords") or []),
            "ignored_users": len(state.get("ignored_users") or []),
        }


async def _active_phones(limit: int) -> List[str]:
    from web_console import _db

    if not _db:
        return []
    try:
        docs = await _db.get_all_suite_sessions()
    except Exception:
        return []
    phones = []
    for doc in docs:
        if str(doc.get("status") or "").lower() != "active":
            continue
        phone = "".join(c for c in str(doc.get("phone") or "") if c.isdigit())
        if phone:
            phones.append(phone)
        if len(phones) >= max(1, min(int(limit or 1), 30)):
            break
    return phones


async def _one(phone: str, op) -> dict:
    from web_console import managed_web_session, validate_phone

    try:
        clean = validate_phone(phone)
    except Exception as exc:
        detail = getattr(exc, "detail", None) or "Invalid phone"
        return _err(str(detail))
    try:
        async with managed_web_session(clean) as (client, _lease):
            await op(client)
        return _ok("Done")
    except Exception as exc:
        return _err(exc)


async def _many(limit: int, op, label: str) -> dict:
    from web_console import managed_web_session

    phones = await _active_phones(limit)
    if not phones:
        return _err("No active accounts available")
    ok = 0
    fail = 0
    last = ""
    for phone in phones:
        try:
            async with managed_web_session(phone) as (client, _lease):
                await op(client)
            ok += 1
        except Exception as exc:
            fail += 1
            last = str(exc)[:160]
        await asyncio.sleep(1.2)
    if ok == 0:
        return _err(last or f"All {label} attempts failed")
    return _ok(f"{label}: {ok} ok, {fail} failed")


async def _react(client, link: str, emoji: str) -> None:
    peer, mid = _message_ref(link)
    entity = await client.get_entity(peer)
    await client(SendReactionRequest(
        peer=entity,
        msg_id=mid,
        reaction=[ReactionEmoji(emoticon=emoji or "👍")],
    ))


async def _vote(client, link: str, option: int) -> None:
    peer, mid = _message_ref(link)
    entity = await client.get_entity(peer)
    msg = await client.get_messages(entity, ids=mid)
    poll = getattr(getattr(msg, "media", None), "poll", None)
    answers = list(getattr(poll, "answers", None) or [])
    if not answers:
        raise ValueError("That message is not a poll")
    idx = max(1, int(option or 1)) - 1
    if idx >= len(answers):
        raise ValueError(f"Poll only has {len(answers)} options")
    await client(SendVoteRequest(peer=entity, msg_id=mid, options=[answers[idx].option]))


async def _leave(client, target: str) -> None:
    entity = await client.get_entity(_clean_target(target))
    await client(LeaveChannelRequest(entity))


async def _block(client, target: str) -> None:
    entity = await client.get_entity(_clean_target(target))
    await client(BlockRequest(entity))


async def _dm(client, target: str, message: str) -> None:
    text = (message or "").strip()
    if not text:
        raise ValueError("Message is empty")
    entity = await client.get_entity(_clean_target(target))
    await client.send_message(entity, text[:4096])


async def _join(client, target: str) -> None:
    entity = await client.get_entity(_clean_target(target))
    await client(JoinChannelRequest(entity))


async def _comment(client, link: str, text: str) -> None:
    body = (text or "").strip()
    if not body:
        raise ValueError("Comment is empty")
    peer, mid = _message_ref(link)
    entity = await client.get_entity(peer)
    discussion = await client(GetDiscussionMessageRequest(peer=entity, msg_id=mid))
    chat = discussion.chats[0] if discussion.chats else None
    reply_id = discussion.messages[0].id if discussion.messages else None
    if chat is None or reply_id is None:
        raise ValueError("This post has no discussion comments")
    await client.send_message(chat, body[:4096], reply_to=reply_id)
