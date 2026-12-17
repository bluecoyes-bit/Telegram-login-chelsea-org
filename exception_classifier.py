#!/usr/bin/env python3
"""
Centralized exception classification for the Telegram multi-account system.

Provides structured classification of Telegram / Telethon / network errors
into a ConnectionResult that distinguishes retryable vs terminal states,
and specifically isolates AuthKeyDuplicatedError from ordinary failures.
"""

from __future__ import annotations

import asyncio
import enum
import logging
from dataclasses import dataclass
from typing import Any, Optional, Tuple

from telethon.errors import (
    AuthKeyUnregisteredError,
    SessionRevokedError,
    UserDeactivatedError,
    UserDeactivatedBanError,
    PhoneNumberBannedError,
    FloodWaitError,
    PeerFloodError,
    UserIsBlockedError,
    UserPrivacyRestrictedError,
    UserAlreadyParticipantError,
    ChatAdminRequiredError,
    AuthKeyDuplicatedError,
    PhoneCodeExpiredError,
    PhoneCodeInvalidError,
    PasswordHashInvalidError,
    SessionPasswordNeededError,
)

try:
    # USER_BANNED_IN_CHANNEL: temporary spam restriction ("You're banned from
    # sending messages in supergroups/channels") — NOT account termination.
    from telethon.errors import UserBannedInChannelError
except ImportError:  # older Telethon
    UserBannedInChannelError = None

try:
    # CHANNEL_PRIVATE: banned from / removed from ONE specific chat — the
    # account is fine everywhere else.
    from telethon.errors import ChannelPrivateError
except ImportError:  # older Telethon
    ChannelPrivateError = None

try:
    from telethon.errors import PeerIdInvalidError
except ImportError:
    PeerIdInvalidError = None
try:
    from telethon.errors import UsernameNotOccupiedError
except ImportError:
    UsernameNotOccupiedError = None
try:
    from telethon.errors import UsernameInvalidError
except ImportError:
    UsernameInvalidError = None

logger = logging.getLogger("ExceptionClassifier")


class ErrorCategory(enum.Enum):
    AUTH_KEY_DUPLICATED = "auth_key_duplicated"
    AUTH_KEY_UNREGISTERED = "auth_key_unregistered"
    SESSION_REVOKED = "session_revoked"
    UNAUTHORIZED = "unauthorized"
    ACCOUNT_BANNED = "account_banned"
    ACCOUNT_FLOOD = "account_flood"
    PEER_FLOOD = "peer_flood"
    USER_PRIVACY_RESTRICTED = "user_privacy_restricted"
    USER_BLOCKED = "user_blocked"
    ALREADY_PARTICIPANT = "already_participant"
    CHAT_ADMIN_REQUIRED = "chat_admin_required"
    # Temporary Telegram spam restriction (USER_BANNED_IN_CHANNEL): the account
    # stays alive; writes in supergroups/channels are blocked until it lifts.
    ACCOUNT_RESTRICTED = "account_restricted"
    # Target-specific failure (e.g. CHANNEL_PRIVATE): this account is banned
    # from / removed from ONE chat — never an account-wide termination.
    TARGET_UNAVAILABLE = "target_unavailable"
    PHONE_CODE_INVALID = "phone_code_invalid"
    PHONE_CODE_EXPIRED = "phone_code_expired"
    PASSWORD_INVALID = "password_invalid"
    PASSWORD_NEEDED = "password_needed"
    NETWORK_TIMEOUT = "network_timeout"
    PROXY_ERROR = "proxy_error"
    CONNECTION_ERROR = "connection_error"
    UNKNOWN = "unknown"


@dataclass(frozen=True)
class ConnectionResult:
    """Structured result of an exception classification."""

    success: bool
    category: ErrorCategory
    retryable: bool
    terminal: bool
    reason: str
    original_exception: Optional[BaseException] = None

    @property
    def is_quarantinable(self) -> bool:
        """True when the account/session should be quarantined."""
        return self.category in (
            ErrorCategory.AUTH_KEY_DUPLICATED,
            ErrorCategory.SESSION_REVOKED,
            ErrorCategory.AUTH_KEY_UNREGISTERED,
            ErrorCategory.ACCOUNT_BANNED,
            ErrorCategory.UNAUTHORIZED,
        )


def classify_exception(exc: BaseException) -> ConnectionResult:
    """
    Classify any exception into a structured ConnectionResult.

    Rules:
      - AuthKeyDuplicatedError -> terminal, quarantinable, NOT retryable
      - AuthKeyUnregisteredError / SessionRevokedError -> terminal, quarantinable
      - UserDeactivated* / PhoneNumberBannedError -> terminal, quarantinable
      - FloodWaitError / PeerFloodError -> retryable but requires cooldown
      - UserPrivacyRestrictedError / UserIsBlockedError -> not retryable, target issue
      - Network / proxy errors -> retryable (limited)
    """

    if isinstance(exc, AuthKeyDuplicatedError):
        return ConnectionResult(
            success=False,
            category=ErrorCategory.AUTH_KEY_DUPLICATED,
            retryable=False,
            terminal=True,
            reason="Authorization key used under two different IPs simultaneously",
            original_exception=exc,
        )

    if isinstance(exc, (AuthKeyUnregisteredError, SessionRevokedError)):
        return ConnectionResult(
            success=False,
            category=ErrorCategory.AUTH_KEY_UNREGISTERED,
            retryable=False,
            terminal=True,
            reason="Session auth key unregistered or revoked",
            original_exception=exc,
        )

    if isinstance(exc, (UserDeactivatedError, UserDeactivatedBanError)):
        return ConnectionResult(
            success=False,
            category=ErrorCategory.ACCOUNT_BANNED,
            retryable=False,
            terminal=True,
            reason="Account deactivated/banned by Telegram",
            original_exception=exc,
        )

    if isinstance(exc, PhoneNumberBannedError):
        return ConnectionResult(
            success=False,
            category=ErrorCategory.ACCOUNT_BANNED,
            retryable=False,
            terminal=True,
            reason="Phone number banned by Telegram",
            original_exception=exc,
        )

    if isinstance(exc, FloodWaitError):
        seconds = getattr(exc, "seconds", 0) or 0
        return ConnectionResult(
            success=False,
            category=ErrorCategory.ACCOUNT_FLOOD,
            retryable=True,
            terminal=False,
            reason=f"FloodWait for {seconds}s",
            original_exception=exc,
        )

    if isinstance(exc, PeerFloodError):
        return ConnectionResult(
            success=False,
            category=ErrorCategory.PEER_FLOOD,
            retryable=True,
            terminal=False,
            reason="Peer flood error",
            original_exception=exc,
        )

    if isinstance(exc, UserPrivacyRestrictedError):
        return ConnectionResult(
            success=False,
            category=ErrorCategory.USER_PRIVACY_RESTRICTED,
            retryable=False,
            terminal=False,
            reason="Target user privacy restricted",
            original_exception=exc,
        )

    if isinstance(exc, UserIsBlockedError):
        return ConnectionResult(
            success=False,
            category=ErrorCategory.USER_BLOCKED,
            retryable=False,
            terminal=False,
            reason="User is blocked",
            original_exception=exc,
        )

    if isinstance(exc, UserAlreadyParticipantError):
        return ConnectionResult(
            success=False,
            category=ErrorCategory.ALREADY_PARTICIPANT,
            retryable=False,
            terminal=False,
            reason="Already participant in target",
            original_exception=exc,
        )

    if isinstance(exc, ChatAdminRequiredError):
        return ConnectionResult(
            success=False,
            category=ErrorCategory.CHAT_ADMIN_REQUIRED,
            retryable=False,
            terminal=False,
            reason="Admin rights required for this operation",
            original_exception=exc,
        )

    # 🔥 TEMPORARY SPAM RESTRICTION — never quarantinable. Telegram blocks
    # supergroup/channel writes for a while; the account itself stays alive
    # and reads keep working. Killing it in the DB would be permanent damage
    # for a restriction that lifts itself.
    if UserBannedInChannelError is not None and isinstance(exc, UserBannedInChannelError):
        return ConnectionResult(
            success=False,
            category=ErrorCategory.ACCOUNT_RESTRICTED,
            retryable=False,
            terminal=False,
            reason="Temporarily banned from sending in supergroups/channels (Telegram spam restriction)",
            original_exception=exc,
        )

    # 🔥 TARGET-SPECIFIC BAN — this chat is private or the account was banned
    # from THIS chat only. Never an account-wide termination.
    if ChannelPrivateError is not None and isinstance(exc, ChannelPrivateError):
        return ConnectionResult(
            success=False,
            category=ErrorCategory.TARGET_UNAVAILABLE,
            retryable=False,
            terminal=False,
            reason="Target chat is private or this account is banned from it (chat-specific)",
            original_exception=exc,
        )

    if PeerIdInvalidError is not None and isinstance(exc, PeerIdInvalidError):
        return ConnectionResult(
            success=False,
            category=ErrorCategory.TARGET_UNAVAILABLE,
            retryable=False,
            terminal=False,
            reason="PEER_ID_INVALID: scraper access_hash is not valid on this account",
            original_exception=exc,
        )
    if UsernameNotOccupiedError is not None and isinstance(exc, UsernameNotOccupiedError):
        return ConnectionResult(
            success=False,
            category=ErrorCategory.TARGET_UNAVAILABLE,
            retryable=False,
            terminal=False,
            reason="Username is not occupied",
            original_exception=exc,
        )
    if UsernameInvalidError is not None and isinstance(exc, UsernameInvalidError):
        return ConnectionResult(
            success=False,
            category=ErrorCategory.TARGET_UNAVAILABLE,
            retryable=False,
            terminal=False,
            reason="Username is invalid",
            original_exception=exc,
        )

    if isinstance(exc, ValueError) and "unresolvable_peer" in str(exc).lower():
        return ConnectionResult(
            success=False,
            category=ErrorCategory.TARGET_UNAVAILABLE,
            retryable=False,
            terminal=False,
            reason="Target has no usable username or access_hash",
            original_exception=exc,
        )

    if isinstance(exc, (PhoneCodeInvalidError,)):
        return ConnectionResult(
            success=False,
            category=ErrorCategory.PHONE_CODE_INVALID,
            retryable=True,
            terminal=False,
            reason="OTP code invalid",
            original_exception=exc,
        )

    if isinstance(exc, (PhoneCodeExpiredError,)):
        return ConnectionResult(
            success=False,
            category=ErrorCategory.PHONE_CODE_EXPIRED,
            retryable=True,
            terminal=False,
            reason="OTP code expired",
            original_exception=exc,
        )

    if isinstance(exc, (PasswordHashInvalidError,)):
        return ConnectionResult(
            success=False,
            category=ErrorCategory.PASSWORD_INVALID,
            retryable=True,
            terminal=False,
            reason="2FA password invalid",
            original_exception=exc,
        )

    if isinstance(exc, SessionPasswordNeededError):
        return ConnectionResult(
            success=False,
            category=ErrorCategory.PASSWORD_NEEDED,
            retryable=False,
            terminal=False,
            reason="2FA password required",
            original_exception=exc,
        )

    if isinstance(exc, asyncio.TimeoutError):  # type: ignore[name-defined]
        return ConnectionResult(
            success=False,
            category=ErrorCategory.NETWORK_TIMEOUT,
            retryable=True,
            terminal=False,
            reason="Operation timed out",
            original_exception=exc,
        )

    # String-based fallbacks for errors not covered by Telethon exception types
    err_str = str(exc).lower()

    if (
        "auth_key_duplicated" in err_str
        or "authkeyduplicated" in err_str
        or ("authorization key" in err_str and "two different ip" in err_str)
    ):
        return ConnectionResult(
            success=False,
            category=ErrorCategory.AUTH_KEY_DUPLICATED,
            retryable=False,
            terminal=True,
            reason="Authorization key used under two different IPs simultaneously",
            original_exception=exc,
        )

    if any(k in err_str for k in ("authkeyunregistered", "sessionrevoked", "unauthorized")):
        return ConnectionResult(
            success=False,
            category=ErrorCategory.AUTH_KEY_UNREGISTERED,
            retryable=False,
            terminal=True,
            reason=f"Session revoked/unregistered: {err_str[:80]}",
            original_exception=exc,
        )

    # 🔥 Temporary spam restriction signature (USER_BANNED_IN_CHANNEL) —
    # never terminal, never quarantinable.
    if "user_banned_in_channel" in err_str or "supergroups/channels" in err_str:
        return ConnectionResult(
            success=False,
            category=ErrorCategory.ACCOUNT_RESTRICTED,
            retryable=False,
            terminal=False,
            reason="Temporarily banned from sending in supergroups/channels (Telegram spam restriction)",
            original_exception=exc,
        )

    # 🔥 Chat-specific ban signature (CHANNEL_PRIVATE) — not account-wide.
    if "channel_private" in err_str or "channel specified is private" in err_str:
        return ConnectionResult(
            success=False,
            category=ErrorCategory.TARGET_UNAVAILABLE,
            retryable=False,
            terminal=False,
            reason="Target chat is private or this account is banned from it (chat-specific)",
            original_exception=exc,
        )

    # 🔥 ACCOUNT-LEVEL termination ONLY. The old broad keyword list
    # ("banned", "blocked", "revoked", "disabled") misclassified temporary
    # spam restrictions (USER_BANNED_IN_CHANNEL) and chat-specific bans
    # (CHANNEL_PRIVATE) as permanent account termination, destroying the
    # whole pool in one run. Genuine account-level terminations are matched
    # by isinstance above (PhoneNumberBannedError, UserDeactivated*); these
    # strings only catch variants whose exception classes were unavailable.
    if any(k in err_str for k in ("userdeactivated", "phonenumberbanned", "phone_number_banned", "phone number is banned")):
        return ConnectionResult(
            success=False,
            category=ErrorCategory.ACCOUNT_BANNED,
            retryable=False,
            terminal=True,
            reason=f"Account terminated: {err_str[:80]}",
            original_exception=exc,
        )

    if any(k in err_str for k in ("flood", "rate limit", "too many requests")):
        return ConnectionResult(
            success=False,
            category=ErrorCategory.ACCOUNT_FLOOD,
            retryable=True,
            terminal=False,
            reason=f"Rate-limited: {err_str[:80]}",
            original_exception=exc,
        )

    if any(k in err_str for k in (
        "proxy", "socks", "connection refused", "connection reset",
        "network", "dns", "disconnected", "winerror 64",
        "network name is no longer available",
    )):
        return ConnectionResult(
            success=False,
            category=ErrorCategory.NETWORK_TIMEOUT,
            retryable=True,
            terminal=False,
            reason=f"Network/proxy error: {err_str[:80]}",
            original_exception=exc,
        )

    return ConnectionResult(
        success=False,
        category=ErrorCategory.UNKNOWN,
        retryable=False,
        terminal=False,
        reason=f"Unclassified: {err_str[:120]}",
        original_exception=exc,
    )

def is_retryable_error(exc: Exception) -> bool:
    """
    Return True when an exception is safe to retry.
    Return False for permanent/auth/permission failures.
    """
    name = type(exc).__name__.lower()
    message = str(exc).lower()

    permanent = (
        "authkeyunregistered",
        "sessionrevoked",
        "phonenumberbanned",
        "userdeactivated",
        "userdeactivatedban",
        "chatwriteforbidden",
        "channelprivate",
        "channelinvalid",
        "usernameinvalid",
        "usernameoccupied",
    )

    if any(x in name for x in permanent):
        return False

    temporary = (
        "timeout",
        "connection",
        "network",
        "server",
        "rpc",
        "floodwait",
        "limit",
    )

    if any(x in name for x in temporary):
        return True

    if any(x in message for x in temporary):
        return True

    return False

def classify_connection_error(exc: BaseException) -> Tuple[bool, str]:
    """
    Backward-compatible helper that returns (can_recover, status_string).

    Used by the auditor and recovery loops.
    """
    result = classify_exception(exc)
    if result.category == ErrorCategory.AUTH_KEY_DUPLICATED:
        return False, "auth_key_duplicated"
    if result.category == ErrorCategory.AUTH_KEY_UNREGISTERED:
        return False, "revoked"
    if result.category == ErrorCategory.ACCOUNT_BANNED:
        return False, "banned"
    if result.category == ErrorCategory.ACCOUNT_FLOOD:
        return True, "flood"
    if result.category == ErrorCategory.NETWORK_TIMEOUT:
        return True, "connection_error"
    if result.category == ErrorCategory.UNAUTHORIZED:
        return False, "unauthorized"
    if result.success:
        return True, "authorized"
    return False, "unknown"

