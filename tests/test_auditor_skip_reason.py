"""Auditor skip reasons must reach the live feed with their real cause.

Regression: every ``None`` audit result was labelled
``skipped (busy/owned)`` in the live feed, hiding the actual reason
(get_me empty/failed, floodwait, invalid session, transient network).
"""
import asyncio
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import main_bot  # noqa: E402


@pytest.mark.asyncio
async def test_auditor_run_pass_skip_reason_reaches_live_feed(monkeypatch):
    monkeypatch.setattr(main_bot.random, "uniform", lambda a, b: 0.0)
    main_bot.GLOBAL.live_feed.clear()

    async def fake_audit(acc):
        raise main_bot._AuditSkip("get_me empty (not dead)")

    monkeypatch.setattr(main_bot, "_audit_single_account", fake_audit)
    counts = await main_bot._auditor_run_pass([{"phone": "1"}], 1)
    assert counts["skipped"] == 1
    assert counts["dead"] == 0
    feed = "\n".join(main_bot.GLOBAL.live_feed.values())
    assert "skipped (get_me empty (not dead))" in feed
    assert "busy/owned" not in feed


@pytest.mark.asyncio
async def test_auditor_run_pass_real_busy_reason(monkeypatch):
    """A genuinely busy account still reports busy (leased), not dead."""
    monkeypatch.setattr(main_bot.random, "uniform", lambda a, b: 0.0)
    main_bot.GLOBAL.live_feed.clear()

    async def fake_audit(acc):
        raise main_bot._AuditSkip("busy (leased)")

    monkeypatch.setattr(main_bot, "_audit_single_account", fake_audit)
    counts = await main_bot._auditor_run_pass([{"phone": "1"}], 1)
    assert counts["skipped"] == 1
    assert "skipped (busy (leased))" in "\n".join(main_bot.GLOBAL.live_feed.values())


def test_auditor_effective_capacity():
    assert main_bot._auditor_effective_capacity(3, 50, 10) == 3
    assert main_bot._auditor_effective_capacity(50, 2, 10) == 2
    assert main_bot._auditor_effective_capacity(50, 50, 4) == 4
    assert main_bot._auditor_effective_capacity(0, 50, 4) == 0
