# Monday.com Community Connector

Setup and reference for the Monday.com source connector. For a click-by-click
walkthrough of deploying this connector from a forked repo via the Databricks
**Add Data → Community connectors → + Add Community Connector** tile, see
[SETUP_GUIDE.md](SETUP_GUIDE.md).

## Prerequisites

- A Monday.com account with access to the boards and data you want to sync.
- A personal API token from Monday.com (requires Developer access).
- Read access to the boards, items, and users you want to ingest.

## API version

The connector pins the Monday.com GraphQL API version via the `API-Version`
header (default **`2026-04`**). Pinning protects you from Monday's rolling
default — for example 2024-10 / 2025-01 were auto-routed to 2025-04 on
2026-02-15, and several legacy `users` fields (`enabled`, `is_admin`,
`is_guest`, `is_view_only`) are removed in version **2026-10**. Override with
the `api_version` connection parameter only after validating against a newer
version; before adopting 2026-07+ revisit the `users` schema.

## Setup

### Connection parameters

| Parameter | Type | Required | Description |
|-----------|------|----------|-------------|
| `api_token` | string | Yes | Monday.com personal API token. Sent as the `Authorization` header. |
| `api_version` | string | No | API version to pin (`YYYY-MM`). Defaults to `2026-04`. |

### Table-specific options

Include these in the connection's `externalOptionsAllowList` to pass them
through to the connector:

| Option | Applicable tables | Description |
|--------|-------------------|-------------|
| `board_ids` | items, groups, tags, activity_logs | Comma-separated board IDs. If omitted, all accessible boards are discovered. |
| `page_size` | boards, items, users, workspaces, updates | Records fetched per page (default 50; items default 100; `updates` capped at 100 by Monday). |
| `state` | boards, workspaces, items (discovery) | Filter by state: `active`, `all`, `archived`, `deleted`. |
| `kind` | users, workspaces | Filter by kind (e.g. users: `all`, `guests`, `non_guests`, `non_pending`). |
| `request_timeout_seconds` | all | HTTP request timeout (default 60). |

**externalOptionsAllowList**: `board_ids,state,kind,page_size,request_timeout_seconds`

### Obtaining your API token

1. Log in to Monday.com and click your avatar (bottom-left).
2. Select **Developers** → **My Access Tokens**.
3. Click **Show**, then copy the personal API token and store it securely.

Your token inherits your account permissions — you can only read boards and
data you can see in the Monday.com UI.

## Supported objects

| Object | Primary key | Sync mode | Description |
|--------|-------------|-----------|-------------|
| `boards` | id | CDC (incremental) | Board metadata: name, description, state, settings. |
| `items` | id | CDC (incremental) | Items (rows) with all column values. |
| `users` | id | Snapshot | Account users and profile information. |
| `workspaces` | id | Snapshot | Workspaces that organize boards. |
| `teams` | id | Snapshot | Teams and their members. |
| `groups` | id, board_id | Snapshot | Groups (sections) within boards. |
| `tags` | id, board_id | Snapshot | Tags for categorizing items. |
| `updates` | id | Snapshot | Comments / updates on items. |
| `activity_logs` | id, board_id | Snapshot | Audit trail of board/item changes. |

### Change Data Capture (CDC)

`boards` and `items` support incremental CDC. Monday's GraphQL API can't filter
boards/items by `updated_at`, so the connector uses the **Activity Logs API**:

1. **First sync** — full snapshot of all data; the cursor is the maximum
   `updated_at` seen, minus a 60-second lookback window.
2. **Subsequent syncs** — query activity logs since the cursor to find changed
   board/item IDs, then fetch only those entities by ID.
3. The cursor is capped at the connector's start time so `Trigger.AvailableNow`
   always converges (the read terminates when the offset stops changing).

`users` and the other tables are snapshot-only — Monday does not track them in
activity logs.

> **Note:** Activity logs have a retention period. If the cursor predates
> available logs, no changes are detected for that window; run a full refresh to
> re-baseline.

### Column values

Item `column_values` are serialized to a JSON **string** because each board can
have different columns. Parse this field downstream to extract specific columns.

## Data type mapping

| Monday.com type | Spark type | Notes |
|-----------------|-----------|-------|
| ID | BIGINT | Unique identifiers (BIGINT avoids overflow). |
| String | STRING | Text values. |
| Boolean | BOOLEAN | True/false. |
| Date / DateTime | STRING | ISO 8601 (`YYYY-MM-DDThh:mm:ssZ`). |
| ColumnValue array | STRING | JSON-serialized. |

Activity-log `created_at` is returned by Monday as a 17-digit timestamp
(10⁻⁷ seconds); the connector converts it to an ISO 8601 string.

## Rate limits & resilience

Monday bills queries by **complexity** on a sliding 60-second budget (1M points
on free/trial plans). The connector:

- uses conservative page sizes and small board batches for nested fields
  (groups/tags 25 boards/query, activity logs 10 boards/query);
- retries on HTTP 429/5xx and on Monday complexity / rate-limit errors with
  exponential backoff, honoring `retry_in_seconds` when present.

If you still hit limits on a large account, lower `page_size` and/or scope reads
with `board_ids`.

## How to run

Deploy via the Databricks UI (**Add Data → Community connectors →
+ Add Community Connector**, pointing at your fork's repo URL) — see
[SETUP_GUIDE.md](SETUP_GUIDE.md) — or via the `community-connector` CLI in
[tools/community_connector](../../../../../../../tools/community_connector/README.md).

In the generated pipeline's `ingest.py`, list the objects to ingest:

```python
pipeline_spec = {
    "connection_name": "my_monday_connection",
    "objects": [
        {"table": {"source_table": "boards", "state": "active"}},
        {"table": {"source_table": "items", "board_ids": "18394670765,18394670764"}},
        {"table": {"source_table": "users"}},
    ],
}
```

### Best practices

- **Start small** — scope to a few `board_ids` first, then expand.
- **Filter boards** — for large accounts, set `board_ids` to limit API calls.
- **Parse `column_values`** downstream to extract per-column data.

### Troubleshooting

- **401 / authentication** — verify the token is current; it is sent directly
  (no `Bearer` prefix).
- **No items returned** — confirm you can see the boards in the Monday UI; try
  setting `board_ids` explicitly.
- **Rate limiting** — lower `page_size`, scope with `board_ids`, or space out
  runs; the connector already retries with backoff.

## References

- [Monday.com API reference](https://developer.monday.com/api-reference/reference/about-the-api-reference)
- [API versioning](https://developer.monday.com/api-reference/docs/api-versioning)
- [Rate limits](https://developer.monday.com/api-reference/docs/rate-limits)
- [Authentication](https://developer.monday.com/api-reference/docs/authentication)
