"""Pydantic models = the frozen phase contracts.

The models are the single source of truth for the JSON schemas in
``schema/*.json``.  They also validate every row before it is appended to a
JSONL file, so a malformed row can never silently poison the next phase.
"""

from __future__ import annotations

from typing import Any, Dict, List, Literal, Optional

from pydantic import BaseModel, ConfigDict, Field

from . import SCHEMA_VERSION

# Fields that count towards ``data_completeness``.  Metadata fields
# (account_id, scraped_at, session_valid, niche_tags, data_completeness and
# the diagnostics fields) are intentionally excluded.
TRACKED_FIELDS: List[str] = [
    "user_id", "username", "first_name", "last_name", "phone", "phone_country",
    "account_age_days", "premium", "has_2fa", "has_profile_photo", "bio",
    "has_bio_link", "last_online", "status", "dc_id", "active_sessions_count",
    "number_owned_by_operator", "spambot_status", "restricted_until",
    "contacts_total", "contacts_with_username", "mutual_contacts",
    "dialogs_total", "groups_total", "channels_total", "bots_total",
    "saved_messages_items", "owned_groups", "owned_channels",
    "admin_in_groups", "admin_in_channels", "admin_rights_flags",
    "largest_group_size", "total_reach", "messages_total",
    "messages_outgoing", "media_total", "media_photo", "media_video",
    "media_doc", "media_voice", "pii_hits", "pii_docs", "bot_tokens_present",
    "username_quality",
]

TRACKED_SET = frozenset(TRACKED_FIELDS)


def compute_completeness(missing_fields: List[str]) -> float:
    """Percentage of tracked fields that were actually observed."""
    missing = TRACKED_SET.intersection(missing_fields or [])
    filled = len(TRACKED_SET) - len(missing)
    return round(100.0 * filled / len(TRACKED_SET), 2)


class SessionRecord(BaseModel):
    """One account in the read-only audit registry."""

    model_config = ConfigDict(extra="forbid")

    account_id: str
    phone: str
    # Pointer used by the collector to resolve the StringSession from Mongo.
    # It is NOT the session secret itself.
    session_ref: str
    status: str = "unknown"
    has_session: bool = False
    dc_id: int = 0
    proxy_provider: str = "unknown"
    eligible: bool = False
    last_checked: str = ""
    schema_version: int = SCHEMA_VERSION


class AccountRaw(BaseModel):
    """Phase 2 output: one observed account."""

    model_config = ConfigDict(extra="forbid")

    account_id: str
    scraped_at: str
    session_valid: bool = True

    user_id: int = 0
    username: Optional[str] = None
    first_name: Optional[str] = None
    last_name: Optional[str] = None
    phone: Optional[str] = None
    phone_country: Optional[str] = None

    account_age_days: int = 0
    account_age_source: Optional[str] = None
    premium: bool = False
    has_2fa: Optional[bool] = None
    has_profile_photo: bool = False
    bio: Optional[str] = None
    has_bio_link: bool = False
    last_online: Optional[str] = None
    last_online_days: Optional[int] = None
    status: Optional[str] = None
    dc_id: int = 0
    active_sessions_count: int = 0
    number_owned_by_operator: Optional[bool] = None

    spambot_status: str = "unknown"
    restricted_until: Optional[str] = None

    contacts_total: int = 0
    contacts_with_username: int = 0
    mutual_contacts: int = 0

    dialogs_total: int = 0
    groups_total: int = 0
    channels_total: int = 0
    bots_total: int = 0
    saved_messages_items: int = 0

    owned_groups: int = 0
    owned_channels: int = 0
    admin_in_groups: int = 0
    admin_in_channels: int = 0
    admin_rights_flags: List[str] = Field(default_factory=list)
    largest_group_size: int = 0
    total_reach: int = 0

    messages_total: int = 0
    messages_outgoing: int = 0
    media_total: int = 0
    media_photo: int = 0
    media_video: int = 0
    media_doc: int = 0
    media_voice: int = 0

    pii_hits: int = 0
    pii_docs: int = 0

    bot_tokens_present: bool = False
    username_quality: int = 0
    niche_tags: List[str] = Field(default_factory=list)

    data_completeness: float = 0.0

    # Diagnostics (additive, not part of the completeness denominator)
    missing_fields: List[str] = Field(default_factory=list)
    owned_group_links: List[Dict[str, Any]] = Field(default_factory=list)
    admin_group_links: List[Dict[str, Any]] = Field(default_factory=list)
    owned_channel_links: List[Dict[str, Any]] = Field(default_factory=list)
    admin_channel_links: List[Dict[str, Any]] = Field(default_factory=list)
    messages_sampled: bool = True
    messages_sample_size: int = 0
    dialogs_sampled: int = 0
    messages_total_partial: bool = False
    collection_errors: List[Dict[str, Any]] = Field(default_factory=list)
    flood_wait_events: List[int] = Field(default_factory=list)

    schema_version: int = SCHEMA_VERSION


class ScoreRecord(BaseModel):
    """Phase 3 output: deterministic score + bucket + explanation."""

    model_config = ConfigDict(extra="forbid")

    account_id: str
    score: int = 0
    bucket: Optional[Literal["A", "B", "C", "D"]] = None
    category_scores: Dict[str, int] = Field(default_factory=dict)
    reasons: List[str] = Field(default_factory=list)
    penalties: List[str] = Field(default_factory=list)
    overrides: List[str] = Field(default_factory=list)
    data_completeness: float = 0.0
    status: str = "scored"
    schema_version: int = SCHEMA_VERSION


class EntityRecord(BaseModel):
    """Phase 6 output: one canonical person/chat, deduped across accounts."""

    model_config = ConfigDict(extra="forbid")

    entity_id: str
    entity_type: Literal["user", "group", "channel"]
    user_id: Optional[int] = None
    chat_id: Optional[int] = None
    username: Optional[str] = None
    title: Optional[str] = None
    name: Optional[str] = None
    phone: Optional[str] = None
    seen_in: List[str] = Field(default_factory=list)
    first_seen: Optional[str] = None
    last_seen: Optional[str] = None
    metadata: Dict[str, Any] = Field(default_factory=dict)
    schema_version: int = SCHEMA_VERSION


class Checkpoint(BaseModel):
    """Resume cursor for long phases (P5)."""

    model_config = ConfigDict(extra="forbid")

    account_id: str
    phase: str
    cursor: Dict[str, Any] = Field(default_factory=dict)
    completed: bool = False
    counts: Dict[str, int] = Field(default_factory=dict)
    updated_at: str = ""
    schema_version: int = SCHEMA_VERSION


class RunRecord(BaseModel):
    """Operational record for one phase run."""

    model_config = ConfigDict(extra="forbid")

    run_id: str
    phase: str
    status: str = "running"
    started_at: str = ""
    finished_at: Optional[str] = None
    counts: Dict[str, int] = Field(default_factory=dict)
    error: Optional[str] = None
    schema_version: int = SCHEMA_VERSION


SCHEMAS = {
    "session.json": SessionRecord,
    "account_raw.json": AccountRaw,
    "score.json": ScoreRecord,
    "entity.json": EntityRecord,
    "checkpoint.json": Checkpoint,
    "run.json": RunRecord,
}
