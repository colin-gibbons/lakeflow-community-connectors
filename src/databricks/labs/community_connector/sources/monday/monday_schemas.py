"""Schemas, metadata, and constants for the Monday.com connector.

Monday.com's GraphQL API does not expose Spark-compatible schema
descriptors, so every table's schema is hard-coded here. Per-table
metadata (primary keys, cursor field, ingestion type) lives here too.
"""

from pyspark.sql.types import (
    BooleanType,
    LongType,
    StringType,
    StructField,
    StructType,
)

# GraphQL endpoint. The version is pinned via the ``API-Version`` header in
# the connector (see ``MondayLakeflowConnect``); the path itself is stable.
API_URL = "https://api.monday.com/v2"

# Pinned Monday API version. Pinning shields the connector from Monday's
# rolling default: 2024-10 / 2025-01 were auto-routed to 2025-04 on
# 2026-02-15, and the User entity loses several legacy fields in 2026-10.
# Override per-connection with the ``api_version`` option when ready to move.
DEFAULT_API_VERSION = "2026-04"

DEFAULT_PAGE_SIZE = 50
DEFAULT_ACTIVITY_LOG_LIMIT = 1000

# Lookback subtracted from a computed cursor so a follow-up incremental read
# re-scans the trailing window and never skips a near-simultaneous update.
LOOKBACK_SECONDS = 60

# Boards processed per activity-log / nested-field query. Kept small because
# Monday bills these by complexity (free/trial accounts get 1M points/min).
ACTIVITY_LOG_BATCH_SIZE = 10
NESTED_FIELD_BATCH_SIZE = 25

# Items fetched per items(ids:) call. Monday caps this query at 100 ids.
ITEMS_BY_ID_BATCH_SIZE = 100

# Retry/backoff for transient failures (HTTP 429/5xx and Monday's
# complexity / rate-limit errors). Monday returns ``retry_in_seconds`` on
# rate-limit errors; we honour it when present, else use exponential backoff.
RETRIABLE_STATUS_CODES = {429, 500, 502, 503, 504}
RETRIABLE_ERROR_CODES = {
    "COMPLEXITY_BUDGET_EXHAUSTED",
    "RATE_LIMIT_EXCEEDED",
    "IP_RATE_LIMIT_EXCEEDED",
}
MAX_RETRIES = 5
INITIAL_BACKOFF = 2.0  # seconds; doubled after each retry

SUPPORTED_TABLES = [
    "boards",
    "items",
    "users",
    "workspaces",
    "teams",
    "groups",
    "tags",
    "updates",
    "activity_logs",
]


_SCHEMAS = {
    "boards": StructType(
        [
            StructField("id", LongType(), False),
            StructField("name", StringType(), True),
            StructField("description", StringType(), True),
            StructField("state", StringType(), True),
            StructField("board_kind", StringType(), True),
            StructField("workspace_id", LongType(), True),
            StructField("created_at", StringType(), True),
            StructField("updated_at", StringType(), True),
            StructField("url", StringType(), True),
            StructField("items_count", LongType(), True),
            StructField("permissions", StringType(), True),
        ]
    ),
    "items": StructType(
        [
            StructField("id", LongType(), False),
            StructField("name", StringType(), True),
            StructField("state", StringType(), True),
            StructField("created_at", StringType(), True),
            StructField("updated_at", StringType(), True),
            StructField("creator_id", LongType(), True),
            StructField("board_id", LongType(), True),
            StructField("group_id", StringType(), True),
            StructField("column_values", StringType(), True),  # JSON string
            StructField("url", StringType(), True),
        ]
    ),
    # NOTE: enabled / is_admin / is_guest / is_view_only are part of the
    # legacy User entity that Monday removes in API version 2026-10. They are
    # valid on the pinned 2026-04 version; revisit this schema before moving
    # the ``api_version`` option past 2026-07.
    "users": StructType(
        [
            StructField("id", LongType(), False),
            StructField("name", StringType(), True),
            StructField("email", StringType(), True),
            StructField("enabled", BooleanType(), True),
            StructField("url", StringType(), True),
            StructField("created_at", StringType(), True),
            StructField("is_admin", BooleanType(), True),
            StructField("is_guest", BooleanType(), True),
            StructField("is_view_only", BooleanType(), True),
            StructField("title", StringType(), True),
            StructField("location", StringType(), True),
            StructField("phone", StringType(), True),
            StructField("mobile_phone", StringType(), True),
            StructField("time_zone_identifier", StringType(), True),
        ]
    ),
    "workspaces": StructType(
        [
            StructField("id", LongType(), False),
            StructField("name", StringType(), True),
            StructField("description", StringType(), True),
            StructField("kind", StringType(), True),
            StructField("state", StringType(), True),
            StructField("created_at", StringType(), True),
            StructField("is_default_workspace", BooleanType(), True),
        ]
    ),
    "teams": StructType(
        [
            StructField("id", LongType(), False),
            StructField("name", StringType(), True),
            StructField("picture_url", StringType(), True),
            StructField("owner_ids", StringType(), True),  # JSON array of user IDs
            StructField("member_ids", StringType(), True),  # JSON array of user IDs
        ]
    ),
    "groups": StructType(
        [
            StructField("id", StringType(), False),  # Monday group IDs are strings
            StructField("title", StringType(), True),
            StructField("color", StringType(), True),
            StructField("position", StringType(), True),
            StructField("archived", BooleanType(), True),
            StructField("deleted", BooleanType(), True),
            StructField("board_id", LongType(), False),  # composite PK with id
        ]
    ),
    "tags": StructType(
        [
            StructField("id", LongType(), False),
            StructField("name", StringType(), True),
            StructField("color", StringType(), True),
            StructField("board_id", LongType(), False),  # composite PK with id
        ]
    ),
    "updates": StructType(
        [
            StructField("id", LongType(), False),
            StructField("body", StringType(), True),  # HTML
            StructField("text_body", StringType(), True),  # plain text
            StructField("created_at", StringType(), True),
            StructField("updated_at", StringType(), True),
            StructField("creator_id", LongType(), True),
            StructField("item_id", LongType(), True),
        ]
    ),
    "activity_logs": StructType(
        [
            StructField("id", StringType(), False),
            StructField("event", StringType(), True),
            StructField("entity", StringType(), True),
            StructField("data", StringType(), True),  # JSON string
            StructField("user_id", LongType(), True),
            StructField("account_id", StringType(), True),
            StructField("created_at", StringType(), True),  # ISO8601 (converted)
            StructField("board_id", LongType(), False),  # composite PK with id
        ]
    ),
}


# Per-table metadata. Boards and items support CDC via the Activity Logs API
# (cursor = max ``updated_at``); the rest are full-snapshot reads.
_METADATA = {
    "boards": {
        "primary_keys": ["id"],
        "cursor_field": "updated_at",
        "ingestion_type": "cdc",
    },
    "items": {
        "primary_keys": ["id"],
        "cursor_field": "updated_at",
        "ingestion_type": "cdc",
    },
    "users": {"primary_keys": ["id"], "ingestion_type": "snapshot"},
    "workspaces": {"primary_keys": ["id"], "ingestion_type": "snapshot"},
    "teams": {"primary_keys": ["id"], "ingestion_type": "snapshot"},
    "groups": {"primary_keys": ["id", "board_id"], "ingestion_type": "snapshot"},
    "tags": {"primary_keys": ["id", "board_id"], "ingestion_type": "snapshot"},
    "updates": {"primary_keys": ["id"], "ingestion_type": "snapshot"},
    "activity_logs": {
        "primary_keys": ["id", "board_id"],
        "ingestion_type": "snapshot",
    },
}


def get_schema(table_name: str) -> StructType:
    """Return the hard-coded Spark schema for *table_name*."""
    return _SCHEMAS[table_name]


def get_metadata(table_name: str) -> dict:
    """Return a fresh copy of the metadata dict for *table_name*."""
    return dict(_METADATA[table_name])
