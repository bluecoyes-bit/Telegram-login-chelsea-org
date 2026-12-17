"""Read-only Telegram account audit pipeline.

The package is intentionally isolated from ``main_bot.py`` and the existing
engines.  Every phase is import-safe and can be run on its own::

    python -m audit.p1_registry
    python -m audit.p2_collect --limit 1
    python -m audit.p3_score
    python -m audit.p4_export

Nothing in this package sends messages, joins chats, imports contacts or
changes account state.  The only optional Telegram write is the SpamBot
``/start`` probe, which is disabled by default.
"""

from __future__ import annotations

SCHEMA_VERSION = 1

__all__ = ["SCHEMA_VERSION"]
