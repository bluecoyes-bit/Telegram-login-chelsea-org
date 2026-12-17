"""SpamBot reply classification.

Kept local to the audit package so importing it never imports ``main_bot``
(which constructs the whole application).  The wording mirrors the existing
``main_bot.classify_spambot_reply`` so both paths agree.
"""

from __future__ import annotations

import re
from typing import Optional

_FREE_MARKERS = ("good news", "no limits", "free as a bird")
_LIMIT_MARKERS = ("limited", "restricted", "cannot", "sorry")

_ISO_DATE = re.compile(r"\b(\d{4}-\d{2}-\d{2})\b")
_UNTIL_PHRASE = re.compile(r"\buntil\s+(.+?)(?:[.\n]|$)", re.IGNORECASE)


def classify_spambot_reply(reply: str) -> str:
    """Return ``free``, ``limited`` or ``unknown``.

    Unknown is never treated as healthy.
    """
    text = (reply or "").strip()
    if not text:
        return "unknown"
    low = text.lower()
    if any(marker in low for marker in _FREE_MARKERS):
        return "free"
    if re.search(r"until\s+\S", text, re.IGNORECASE) or "limited until" in low:
        return "limited"
    if any(marker in low for marker in _LIMIT_MARKERS):
        return "limited"
    return "unknown"


def parse_restricted_until(reply: str) -> Optional[str]:
    """Extract a usable restriction timestamp from a SpamBot reply.

    Returns an ISO date when one is present.  If only a human phrase is
    available (``until 20 November``), the phrase is returned so the scorer can
    conservatively treat the restriction as active.
    """
    text = (reply or "").strip()
    if not text:
        return None
    iso = _ISO_DATE.search(text)
    if iso:
        return iso.group(1)
    phrase = _UNTIL_PHRASE.search(text)
    if phrase:
        return phrase.group(1).strip()
    return None
