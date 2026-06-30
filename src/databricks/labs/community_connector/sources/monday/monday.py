"""Monday.com connector for Lakeflow Community Connectors.

Reads boards, items, users, workspaces, teams, groups, tags, updates, and
activity logs from Monday.com's GraphQL API (https://api.monday.com/v2).

Boards and items are ingested as CDC: the first read is a full snapshot and
subsequent reads use the Activity Logs API to fetch only changed entities.
The cursor is the maximum ``updated_at`` seen, minus a small lookback window.
All other tables are full-snapshot reads.
"""

import json
import time
from datetime import datetime, timedelta, timezone
from typing import Iterator, List, Optional, Set

import requests
from pyspark.sql.types import StructType

from databricks.labs.community_connector.interface import LakeflowConnect
from databricks.labs.community_connector.sources.monday.monday_schemas import (
    ACTIVITY_LOG_BATCH_SIZE,
    API_URL,
    DEFAULT_ACTIVITY_LOG_LIMIT,
    DEFAULT_API_VERSION,
    DEFAULT_PAGE_SIZE,
    INITIAL_BACKOFF,
    ITEMS_BY_ID_BATCH_SIZE,
    LOOKBACK_SECONDS,
    MAX_RETRIES,
    NESTED_FIELD_BATCH_SIZE,
    RETRIABLE_ERROR_CODES,
    RETRIABLE_STATUS_CODES,
    SUPPORTED_TABLES,
    get_metadata,
    get_schema,
)

_TS_FORMAT = "%Y-%m-%dT%H:%M:%SZ"
_EPOCH = "1970-01-01T00:00:00Z"


class MondayLakeflowConnect(LakeflowConnect):
    """LakeflowConnect implementation for Monday.com."""

    def __init__(self, options: dict[str, str]) -> None:
        super().__init__(options)
        api_token = options.get("api_token")
        if not api_token:
            raise ValueError("Monday.com connector requires 'api_token' in options")
        self._api_token = api_token
        self._api_version = options.get("api_version", DEFAULT_API_VERSION)
        self._timeout = int(options.get("request_timeout_seconds", "60"))

        # Cap cursors at construction time so a single trigger never chases
        # data written after the read began. The next trigger builds a fresh
        # instance and resumes from the persisted offset.
        self._init_ts = datetime.now(timezone.utc).strftime(_TS_FORMAT)

    @property
    def _session(self) -> requests.Session:
        """Build the HTTP session lazily.

        Spark ships the reader to executors via pickle; a live
        ``requests.Session`` does not serialize cleanly, so it is created on
        first use rather than stored on the instance.
        """
        session = getattr(self, "_session_obj", None)
        if session is None:
            session = requests.Session()
            session.headers.update(
                {
                    "Authorization": self._api_token,
                    "Content-Type": "application/json",
                    "API-Version": self._api_version,
                }
            )
            self._session_obj = session
        return session

    # ------------------------------------------------------------------
    # Interface methods
    # ------------------------------------------------------------------

    def list_tables(self) -> List[str]:
        return list(SUPPORTED_TABLES)

    def get_table_schema(self, table_name: str, table_options: dict[str, str]) -> StructType:
        self._validate_table(table_name)
        return get_schema(table_name)

    def read_table_metadata(self, table_name: str, table_options: dict[str, str]) -> dict:
        self._validate_table(table_name)
        return get_metadata(table_name)

    def read_table(
        self, table_name: str, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        self._validate_table(table_name)
        read_map = {
            "boards": self._read_boards,
            "items": self._read_items,
            "users": self._read_users,
            "workspaces": self._read_workspaces,
            "teams": self._read_teams,
            "groups": self._read_groups,
            "tags": self._read_tags,
            "updates": self._read_updates,
            "activity_logs": self._read_activity_logs,
        }
        return read_map[table_name](start_offset, table_options)

    # ------------------------------------------------------------------
    # GraphQL transport
    # ------------------------------------------------------------------

    def _validate_table(self, table_name: str) -> None:
        if table_name not in SUPPORTED_TABLES:
            raise ValueError(
                f"Table '{table_name}' is not supported. "
                f"Supported tables: {SUPPORTED_TABLES}"
            )

    def _execute_query(self, query: str, variables: Optional[dict] = None) -> dict:
        """Execute a GraphQL query, retrying transient failures.

        Retries on HTTP 429/5xx and on Monday application errors whose code is
        a complexity / rate-limit error, honouring ``retry_in_seconds`` when
        the API provides it. Non-retriable application errors raise
        ``RuntimeError``.
        """
        payload: dict = {"query": query}
        if variables:
            payload["variables"] = variables

        backoff = INITIAL_BACKOFF
        for attempt in range(MAX_RETRIES):
            response = self._session.post(API_URL, json=payload, timeout=self._timeout)

            if response.status_code in RETRIABLE_STATUS_CODES:
                if attempt < MAX_RETRIES - 1:
                    self._sleep(self._retry_after_header(response) or backoff)
                    backoff *= 2
                    continue
                response.raise_for_status()

            response.raise_for_status()
            result = response.json()

            errors = result.get("errors")
            if errors:
                retry_after = self._retriable_error_delay(errors)
                if retry_after is not None and attempt < MAX_RETRIES - 1:
                    self._sleep(retry_after or backoff)
                    backoff *= 2
                    continue
                messages = [e.get("message", str(e)) for e in errors]
                raise RuntimeError(f"Monday.com API errors: {messages}")

            return result.get("data", {})

        raise RuntimeError("Monday.com API: retries exhausted")

    @staticmethod
    def _sleep(seconds: float) -> None:
        time.sleep(max(0.0, float(seconds)))

    @staticmethod
    def _retry_after_header(response) -> Optional[float]:
        value = response.headers.get("Retry-After")
        try:
            return float(value) if value is not None else None
        except (TypeError, ValueError):
            return None

    @staticmethod
    def _retriable_error_delay(errors: List[dict]) -> Optional[float]:
        """Return a backoff (possibly 0.0) if any error is retriable, else None.

        ``0.0`` means "retriable but no server-suggested delay" — the caller
        falls back to exponential backoff.
        """
        retriable = False
        delay = 0.0
        for err in errors:
            ext = err.get("extensions") or {}
            code = ext.get("code") or err.get("error_code")
            if code in RETRIABLE_ERROR_CODES:
                retriable = True
                suggested = ext.get("retry_in_seconds")
                if suggested:
                    try:
                        delay = max(delay, float(suggested))
                    except (TypeError, ValueError):
                        pass
        return delay if retriable else None

    # ------------------------------------------------------------------
    # Timestamp helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _parse_ts(value: str) -> Optional[datetime]:
        """Parse a Monday ISO8601 timestamp into a naive-UTC datetime."""
        if not value:
            return None
        text = value.strip()
        # Normalize a trailing 'Z' to an explicit offset fromisoformat accepts.
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        try:
            dt = datetime.fromisoformat(text)
        except ValueError:
            return None
        if dt.tzinfo is not None:
            dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
        return dt

    @classmethod
    def _normalize_ts(cls, value: str) -> Optional[str]:
        """Round-trip a timestamp to the canonical ``_TS_FORMAT`` string."""
        dt = cls._parse_ts(value)
        return dt.strftime(_TS_FORMAT) if dt else None

    def _convert_activity_timestamp(self, timestamp: str) -> str:
        """Convert Monday's 17-digit activity-log timestamp to ISO8601.

        Activity-log ``created_at`` is in 10^-7 seconds; integer-divide by
        10,000,000 to get whole Unix seconds.
        """
        try:
            seconds = int(timestamp) // 10_000_000
            dt = datetime.fromtimestamp(seconds, tz=timezone.utc)
            return dt.strftime(_TS_FORMAT)
        except (ValueError, TypeError, OSError, OverflowError):
            return _EPOCH

    def _apply_lookback(self, timestamp: str) -> str:
        """Subtract the lookback window from a canonical timestamp."""
        dt = self._parse_ts(timestamp)
        if dt is None:
            return timestamp
        return (dt - timedelta(seconds=LOOKBACK_SECONDS)).strftime(_TS_FORMAT)

    def _finalize_cursor(self, max_updated_at: str) -> Optional[str]:
        """Apply lookback and cap the cursor at the connector's init time.

        Capping at ``_init_ts`` guarantees the offset is bounded, so
        ``Trigger.AvailableNow`` always converges even while the source is
        being written to.
        """
        if not max_updated_at or max_updated_at == _EPOCH:
            return None
        cursor = self._apply_lookback(max_updated_at)
        return min(cursor, self._init_ts)

    def _snapshot_cursor(self) -> str:
        """Cursor handed off after a full snapshot.

        A snapshot reads the source's current state, so it has captured every
        record up to the connector's start time. Returning that start time
        (less the lookback window) as the cursor lets the snapshot stream
        lazily — no need to materialize every record to compute the maximum
        ``updated_at`` — while the next incremental run re-scans only the
        trailing window via the Activity Logs API.
        """
        return self._apply_lookback(self._init_ts)

    @staticmethod
    def _max_ts(current: str, candidate: Optional[str]) -> str:
        """Return the lexicographically-greater canonical timestamp."""
        if candidate and candidate > current:
            return candidate
        return current

    @staticmethod
    def _to_long(value) -> Optional[int]:
        if value is None:
            return None
        try:
            return int(value)
        except (ValueError, TypeError):
            return None

    # ------------------------------------------------------------------
    # boards (CDC)
    # ------------------------------------------------------------------

    def _read_boards(
        self, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        page_size = int(table_options.get("page_size", DEFAULT_PAGE_SIZE))
        state_filter = table_options.get("state", "all")
        cursor = start_offset.get("cursor") if start_offset else None

        if not cursor:
            return self._read_boards_snapshot(page_size, state_filter)
        return self._read_boards_cdc(cursor, state_filter)

    def _read_boards_snapshot(
        self, page_size: int, state_filter: str
    ) -> tuple[Iterator[dict], dict]:
        query = """
        query($limit: Int, $page: Int, $state: State) {
            boards(limit: $limit, page: $page, state: $state) {
                id name description state board_kind workspace_id
                created_at updated_at url items_count permissions
            }
        }
        """

        def generate_records():
            page = 1
            while True:
                variables = {"limit": page_size, "page": page, "state": state_filter}
                boards = self._execute_query(query, variables).get("boards", [])
                if not boards:
                    break
                for board in boards:
                    yield self._transform_board(board)
                if len(boards) < page_size:
                    break
                page += 1

        return generate_records(), {"cursor": self._snapshot_cursor()}

    def _read_boards_cdc(self, cursor: str, state_filter: str) -> tuple[Iterator[dict], dict]:
        board_ids = self._discover_board_ids(state_filter)
        if not board_ids:
            return iter([]), {"cursor": cursor}

        logs = self._query_activity_logs(board_ids, from_timestamp=cursor, entity_filter="board")
        if not logs:
            return iter([]), {"cursor": cursor}

        max_timestamp = self._get_max_timestamp(logs, cursor)
        changed_board_ids = self._extract_board_ids_from_logs(logs)
        if not changed_board_ids:
            return iter([]), {"cursor": self._finalize_cursor(max_timestamp) or cursor}

        boards = self._fetch_boards_by_ids(list(changed_board_ids))
        for board in boards:
            max_timestamp = self._max_ts(
                max_timestamp, self._normalize_ts(board.get("updated_at"))
            )
        return iter(boards), {"cursor": self._finalize_cursor(max_timestamp) or cursor}

    def _transform_board(self, board: dict) -> dict:
        return {
            "id": self._to_long(board.get("id")),
            "name": board.get("name"),
            "description": board.get("description"),
            "state": board.get("state"),
            "board_kind": board.get("board_kind"),
            "workspace_id": self._to_long(board.get("workspace_id")),
            "created_at": board.get("created_at"),
            "updated_at": board.get("updated_at"),
            "url": board.get("url"),
            "items_count": self._to_long(board.get("items_count")),
            "permissions": board.get("permissions"),
        }

    # ------------------------------------------------------------------
    # items (CDC)
    # ------------------------------------------------------------------

    def _read_items(
        self, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        page_size = int(table_options.get("page_size", "100"))
        board_ids = self._resolve_board_ids(table_options)
        if not board_ids:
            return iter([]), {}

        cursor = start_offset.get("cursor") if start_offset else None
        if not cursor:
            return self._read_items_snapshot(board_ids, page_size)
        return self._read_items_cdc(board_ids, cursor, page_size)

    def _read_items_snapshot(
        self, board_ids: List[str], page_size: int
    ) -> tuple[Iterator[dict], dict]:
        # Stream items lazily — never materialize the whole snapshot. The
        # hand-off cursor is the connector start time (the snapshot captures
        # everything up to "now"); the next run picks up changes from the
        # Activity Logs API.
        def generate_records():
            for board_id in board_ids:
                yield from self._read_items_for_board(board_id, page_size)

        return generate_records(), {"cursor": self._snapshot_cursor()}

    def _read_items_cdc(
        self, board_ids: List[str], cursor: str, page_size: int
    ) -> tuple[Iterator[dict], dict]:
        logs = self._query_activity_logs(board_ids, from_timestamp=cursor, entity_filter="pulse")
        if not logs:
            return iter([]), {"cursor": cursor}

        max_timestamp = self._get_max_timestamp(logs, cursor)
        changed_item_ids = self._extract_item_ids_from_logs(logs)
        if not changed_item_ids:
            return iter([]), {"cursor": self._finalize_cursor(max_timestamp) or cursor}

        items = self._fetch_items_by_ids(list(changed_item_ids))
        for item in items:
            max_timestamp = self._max_ts(
                max_timestamp, self._normalize_ts(item.get("updated_at"))
            )
        return iter(items), {"cursor": self._finalize_cursor(max_timestamp) or cursor}

    def _read_items_for_board(self, board_id: str, page_size: int) -> Iterator[dict]:
        """Page through a board's items using cursor-based ``items_page``."""
        item_fields = """
            id name state created_at updated_at creator_id
            board { id } group { id }
            column_values { id text value }
            url
        """
        initial_query = f"""
        query($boardIds: [ID!], $limit: Int) {{
            boards(ids: $boardIds) {{
                items_page(limit: $limit) {{ cursor items {{ {item_fields} }} }}
            }}
        }}
        """
        next_page_query = f"""
        query($cursor: String!, $limit: Int!) {{
            next_items_page(cursor: $cursor, limit: $limit) {{
                cursor items {{ {item_fields} }}
            }}
        }}
        """

        data = self._execute_query(initial_query, {"boardIds": [board_id], "limit": page_size})
        boards_data = data.get("boards", [])
        if not boards_data:
            return
        items_page = boards_data[0].get("items_page") or {}
        cursor = items_page.get("cursor")
        for item in items_page.get("items", []):
            yield self._transform_item(item)

        while cursor:
            data = self._execute_query(next_page_query, {"cursor": cursor, "limit": page_size})
            next_page = data.get("next_items_page") or {}
            cursor = next_page.get("cursor")
            for item in next_page.get("items", []):
                yield self._transform_item(item)

    def _transform_item(self, item: dict) -> dict:
        board = item.get("board") or {}
        group = item.get("group") or {}
        column_values = item.get("column_values") or []
        return {
            "id": self._to_long(item.get("id")),
            "name": item.get("name"),
            "state": item.get("state"),
            "created_at": item.get("created_at"),
            "updated_at": item.get("updated_at"),
            "creator_id": self._to_long(item.get("creator_id")),
            "board_id": self._to_long(board.get("id")),
            "group_id": group.get("id"),
            "column_values": json.dumps(column_values) if column_values else None,
            "url": item.get("url"),
        }

    # ------------------------------------------------------------------
    # users / workspaces / teams / updates (snapshot)
    # ------------------------------------------------------------------

    def _read_users(
        self, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        page_size = int(table_options.get("page_size", DEFAULT_PAGE_SIZE))
        kind_filter = table_options.get("kind", "all")
        query = """
        query($limit: Int, $page: Int, $kind: UserKind) {
            users(limit: $limit, page: $page, kind: $kind) {
                id name email enabled url created_at
                is_admin is_guest is_view_only
                title location phone mobile_phone time_zone_identifier
            }
        }
        """

        def generate_records():
            page = 1
            while True:
                variables = {"limit": page_size, "page": page, "kind": kind_filter}
                users = self._execute_query(query, variables).get("users", [])
                if not users:
                    break
                for user in users:
                    yield self._transform_user(user)
                if len(users) < page_size:
                    break
                page += 1

        return generate_records(), {}

    def _transform_user(self, user: dict) -> dict:
        return {
            "id": self._to_long(user.get("id")),
            "name": user.get("name"),
            "email": user.get("email"),
            "enabled": user.get("enabled"),
            "url": user.get("url"),
            "created_at": user.get("created_at"),
            "is_admin": user.get("is_admin"),
            "is_guest": user.get("is_guest"),
            "is_view_only": user.get("is_view_only"),
            "title": user.get("title"),
            "location": user.get("location"),
            "phone": user.get("phone"),
            "mobile_phone": user.get("mobile_phone"),
            "time_zone_identifier": user.get("time_zone_identifier"),
        }

    def _read_workspaces(
        self, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        page_size = int(table_options.get("page_size", DEFAULT_PAGE_SIZE))
        state_filter = table_options.get("state", "all")
        kind_filter = table_options.get("kind")
        query = """
        query($limit: Int, $page: Int, $state: State, $kind: WorkspaceKind) {
            workspaces(limit: $limit, page: $page, state: $state, kind: $kind) {
                id name description kind state created_at is_default_workspace
            }
        }
        """

        def generate_records():
            page = 1
            while True:
                variables = {"limit": page_size, "page": page, "state": state_filter}
                if kind_filter:
                    variables["kind"] = kind_filter
                workspaces = self._execute_query(query, variables).get("workspaces", [])
                if not workspaces:
                    break
                for workspace in workspaces:
                    yield self._transform_workspace(workspace)
                if len(workspaces) < page_size:
                    break
                page += 1

        return generate_records(), {}

    def _transform_workspace(self, workspace: dict) -> dict:
        return {
            "id": self._to_long(workspace.get("id")),
            "name": workspace.get("name"),
            "description": workspace.get("description"),
            "kind": workspace.get("kind"),
            "state": workspace.get("state"),
            "created_at": workspace.get("created_at"),
            "is_default_workspace": workspace.get("is_default_workspace"),
        }

    def _read_teams(
        self, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        query = """
        query {
            teams {
                id name picture_url
                owners { id }
                users { id }
            }
        }
        """

        def generate_records():
            for team in self._execute_query(query).get("teams", []):
                yield self._transform_team(team)

        return generate_records(), {}

    def _transform_team(self, team: dict) -> dict:
        owners = team.get("owners") or []
        users = team.get("users") or []
        return {
            "id": self._to_long(team.get("id")),
            "name": team.get("name"),
            "picture_url": team.get("picture_url"),
            "owner_ids": json.dumps([self._to_long(o.get("id")) for o in owners if o.get("id")]),
            "member_ids": json.dumps([self._to_long(u.get("id")) for u in users if u.get("id")]),
        }

    def _read_updates(
        self, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        # Monday caps the updates query at 100 per page (2025-04+).
        page_size = min(int(table_options.get("page_size", DEFAULT_PAGE_SIZE)), 100)
        query = """
        query($limit: Int, $page: Int) {
            updates(limit: $limit, page: $page) {
                id body text_body created_at updated_at creator_id item_id
            }
        }
        """

        def generate_records():
            page = 1
            while True:
                variables = {"limit": page_size, "page": page}
                updates = self._execute_query(query, variables).get("updates", [])
                if not updates:
                    break
                for update in updates:
                    yield self._transform_update(update)
                if len(updates) < page_size:
                    break
                page += 1

        return generate_records(), {}

    def _transform_update(self, update: dict) -> dict:
        return {
            "id": self._to_long(update.get("id")),
            "body": update.get("body"),
            "text_body": update.get("text_body"),
            "created_at": update.get("created_at"),
            "updated_at": update.get("updated_at"),
            "creator_id": self._to_long(update.get("creator_id")),
            "item_id": self._to_long(update.get("item_id")),
        }

    # ------------------------------------------------------------------
    # groups / tags / activity_logs (board-nested snapshots)
    # ------------------------------------------------------------------

    def _read_groups(
        self, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        board_ids = self._resolve_board_ids(table_options)
        if not board_ids:
            return iter([]), {}
        query = """
        query($boardIds: [ID!]) {
            boards(ids: $boardIds) {
                id
                groups { id title color position archived deleted }
            }
        }
        """

        def generate_records():
            for batch in self._batched(board_ids, NESTED_FIELD_BATCH_SIZE):
                data = self._execute_query(query, {"boardIds": batch})
                for board in data.get("boards", []):
                    board_id = board.get("id")
                    for group in board.get("groups", []):
                        yield self._transform_group(group, board_id)

        return generate_records(), {}

    def _transform_group(self, group: dict, board_id: str) -> dict:
        return {
            "id": group.get("id"),  # Monday group IDs are strings
            "title": group.get("title"),
            "color": group.get("color"),
            "position": group.get("position"),
            "archived": group.get("archived"),
            "deleted": group.get("deleted"),
            "board_id": self._to_long(board_id),
        }

    def _read_tags(
        self, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        board_ids = self._resolve_board_ids(table_options)
        if not board_ids:
            return iter([]), {}
        query = """
        query($boardIds: [ID!]) {
            boards(ids: $boardIds) {
                id
                tags { id name color }
            }
        }
        """

        def generate_records():
            for batch in self._batched(board_ids, NESTED_FIELD_BATCH_SIZE):
                data = self._execute_query(query, {"boardIds": batch})
                for board in data.get("boards", []):
                    board_id = board.get("id")
                    for tag in board.get("tags", []):
                        yield self._transform_tag(tag, board_id)

        return generate_records(), {}

    def _transform_tag(self, tag: dict, board_id: str) -> dict:
        return {
            "id": self._to_long(tag.get("id")),
            "name": tag.get("name"),
            "color": tag.get("color"),
            "board_id": self._to_long(board_id),
        }

    def _read_activity_logs(
        self, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        board_ids = self._resolve_board_ids(table_options)
        if not board_ids:
            return iter([]), {}
        query = """
        query($boardIds: [ID!], $limit: Int) {
            boards(ids: $boardIds) {
                id
                activity_logs(limit: $limit) {
                    id event entity data user_id account_id created_at
                }
            }
        }
        """

        def generate_records():
            for batch in self._batched(board_ids, ACTIVITY_LOG_BATCH_SIZE):
                variables = {"boardIds": batch, "limit": DEFAULT_ACTIVITY_LOG_LIMIT}
                try:
                    data = self._execute_query(query, variables)
                except RuntimeError:
                    # A board may deny activity-log access; transient errors
                    # were already retried inside _execute_query, so skip it.
                    continue
                for board in data.get("boards", []):
                    board_id = board.get("id")
                    for log in board.get("activity_logs", []):
                        yield self._transform_activity_log(log, board_id)

        return generate_records(), {}

    def _transform_activity_log(self, log: dict, board_id: str) -> dict:
        return {
            "id": log.get("id"),
            "event": log.get("event"),
            "entity": log.get("entity"),
            "data": log.get("data"),
            "user_id": self._to_long(log.get("user_id")),
            "account_id": log.get("account_id"),
            "created_at": self._convert_activity_timestamp(log.get("created_at", "0")),
            "board_id": self._to_long(board_id),
        }

    # ------------------------------------------------------------------
    # Board discovery + activity-log CDC helpers
    # ------------------------------------------------------------------

    def _resolve_board_ids(self, table_options: dict[str, str]) -> List[str]:
        """Return explicit ``board_ids`` from options, else discover all boards."""
        board_ids_str = table_options.get("board_ids", "")
        if board_ids_str:
            return [bid.strip() for bid in board_ids_str.split(",") if bid.strip()]
        return self._discover_board_ids(table_options.get("state", "active"))

    def _discover_board_ids(self, state_filter: str = "active") -> List[str]:
        query = """
        query($limit: Int, $page: Int, $state: State) {
            boards(limit: $limit, page: $page, state: $state) { id }
        }
        """
        board_ids: List[str] = []
        page = 1
        page_size = 100
        while True:
            variables = {"limit": page_size, "page": page, "state": state_filter}
            boards = self._execute_query(query, variables).get("boards", [])
            if not boards:
                break
            board_ids.extend(str(b["id"]) for b in boards)
            if len(boards) < page_size:
                break
            page += 1
        return board_ids

    def _query_activity_logs(
        self,
        board_ids: List[str],
        from_timestamp: Optional[str] = None,
        entity_filter: Optional[str] = None,
    ) -> List[dict]:
        query = """
        query($boardIds: [ID!], $from: ISO8601DateTime, $limit: Int) {
            boards(ids: $boardIds) {
                id
                activity_logs(from: $from, limit: $limit) {
                    id event entity data created_at
                }
            }
        }
        """
        all_logs: List[dict] = []
        for batch in self._batched(board_ids, ACTIVITY_LOG_BATCH_SIZE):
            variables = {"boardIds": batch, "limit": DEFAULT_ACTIVITY_LOG_LIMIT}
            if from_timestamp:
                variables["from"] = from_timestamp
            try:
                data = self._execute_query(query, variables)
            except RuntimeError:
                continue
            for board in data.get("boards", []):
                board_id = board.get("id")
                for log in board.get("activity_logs", []):
                    if entity_filter and log.get("entity") != entity_filter:
                        continue
                    all_logs.append(
                        {
                            "id": log.get("id"),
                            "event": log.get("event"),
                            "entity": log.get("entity"),
                            "data": log.get("data"),
                            "created_at": self._convert_activity_timestamp(
                                log.get("created_at", "0")
                            ),
                            "board_id": board_id,
                        }
                    )
        return all_logs

    @staticmethod
    def _extract_item_ids_from_logs(logs: List[dict]) -> Set[str]:
        """Pull item (pulse) IDs out of pulse activity-log ``data`` blobs."""
        item_ids: Set[str] = set()
        for log in logs:
            if log.get("entity") != "pulse":
                continue
            data_str = log.get("data")
            if data_str is None:
                continue
            try:
                data = json.loads(data_str) if isinstance(data_str, str) else data_str
            except (json.JSONDecodeError, TypeError):
                continue
            if not isinstance(data, dict):
                continue
            for key in ("pulse_id", "item_id", "pulseId", "itemId", "id"):
                if data.get(key) is not None:
                    item_ids.add(str(data[key]))
                    break
        return item_ids

    @staticmethod
    def _extract_board_ids_from_logs(logs: List[dict]) -> Set[str]:
        return {
            str(log["board_id"])
            for log in logs
            if log.get("entity") == "board" and log.get("board_id")
        }

    def _fetch_items_by_ids(self, item_ids: List[str]) -> List[dict]:
        if not item_ids:
            return []
        query = """
        query($itemIds: [ID!], $limit: Int) {
            items(ids: $itemIds, limit: $limit) {
                id name state created_at updated_at creator_id
                board { id } group { id }
                column_values { id text value }
                url
            }
        }
        """
        # Do NOT swallow errors here: a deleted item is simply omitted from the
        # response (no error), so an empty result is legitimate. A genuine
        # failure (after the transient retries in _execute_query) must surface
        # so the read fails and the next run retries from the same cursor,
        # rather than silently advancing past changes we never fetched.
        all_items: List[dict] = []
        for batch in self._batched(item_ids, ITEMS_BY_ID_BATCH_SIZE):
            variables = {"itemIds": batch, "limit": ITEMS_BY_ID_BATCH_SIZE}
            data = self._execute_query(query, variables)
            all_items.extend(self._transform_item(item) for item in data.get("items", []))
        return all_items

    def _fetch_boards_by_ids(self, board_ids: List[str]) -> List[dict]:
        if not board_ids:
            return []
        query = """
        query($boardIds: [ID!]) {
            boards(ids: $boardIds) {
                id name description state board_kind workspace_id
                created_at updated_at url items_count permissions
            }
        }
        """
        # A deleted/inaccessible board is omitted from the response (no error),
        # so an empty result is legitimate and the cursor may advance. A genuine
        # failure propagates so the read fails and retries from the same cursor
        # instead of silently dropping detected-but-unfetched board changes.
        data = self._execute_query(query, {"boardIds": board_ids})
        return [self._transform_board(board) for board in data.get("boards", [])]

    def _get_max_timestamp(self, logs: List[dict], current_max: str) -> str:
        max_ts = current_max
        for log in logs:
            max_ts = self._max_ts(max_ts, log.get("created_at"))
        return max_ts

    @staticmethod
    def _batched(items: List[str], size: int) -> Iterator[List[str]]:
        for i in range(0, len(items), size):
            yield items[i : i + size]
