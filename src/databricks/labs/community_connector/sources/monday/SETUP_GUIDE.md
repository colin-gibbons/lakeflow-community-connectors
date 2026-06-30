# Setting up the Monday.com connector in Databricks

A step-by-step guide for ingesting Monday.com data into Databricks using the
**Add Community Connector** tile on the Lakeflow Connect *Add Data* page. This
deploys the connector straight from this Git repository — no local build
required.

> **Beta:** Community connectors are a Beta feature enabled via **Previews**.
> They are community-maintained and not covered by Databricks SLAs or support.

---

## What you'll end up with

A Lakeflow (Spark Declarative) **pipeline** in your workspace that reads Monday.com
boards, items, users, and more via the GraphQL API, and writes them as Unity
Catalog tables you can schedule and query.

## Prerequisites

Before you start, make sure you have:

- A **Databricks workspace with Unity Catalog enabled** and **serverless**
  compute available.
- Permission to **create a Unity Catalog connection** and **write to a catalog
  and schema** (or ask an admin to pre-create them).
- The **Community connectors** preview enabled: **Settings → Previews →**
  enable *Community connectors* (workspace admins only). If you don't see the
  tile in the steps below, this is usually why.
- A **Monday.com account** with read access to the boards/data you want, and a
  **personal API token** (see next section).
- The connector's **Git repository URL** and the **branch** that contains it:
  - Repository: `https://github.com/colin-gibbons/lakeflow-community-connectors`
  - Branch: `monday-connector-v2` *(the branch where the connector lives — confirm with the repo owner)*

---

## Step 1 — Get your Monday.com API token

1. Log in to Monday.com and click your **avatar** (bottom-left corner).
2. Choose **Developers**.
3. Open the **My Access Tokens** tab and click **Show**.
4. Copy the personal API token and keep it somewhere safe.

The token inherits your Monday.com permissions: you can ingest only the boards
and data you can already see in the Monday UI. (Admins can instead mint an
account-level token under **Administration → Connections → API**.)

---

## Step 2 — Open the Add Data page and add the connector

1. In the workspace sidebar, click **+ New → Add or upload data**.
2. Scroll to the **Community connectors** section.
3. Click the **+ Add Community Connector** tile.
4. Fill in:
   - **Source name** — `monday` (this must match the connector's folder name
     under `src/databricks/labs/community_connector/sources/`).
   - **GitHub repository URL** —
     `https://github.com/colin-gibbons/lakeflow-community-connectors`
   - **Branch** — `monday-connector-v2`
5. Click **Add Connector**. Databricks reads the connector's
   `connector_spec.yaml` to discover its connection parameters.

> If the repository is **private**, you'll first need a Databricks **Git
> credential / Git folder** with access to it (set under **Settings → Linked
> accounts / Git integration**). Public repos need no extra setup.

---

## Step 3 — Create the Unity Catalog connection

1. On the connection screen, click **+ Create connection** (or pick an existing
   Monday.com connection to reuse).
2. Give the connection a **name**, e.g. `monday_conn`.
3. Provide the connection parameters defined by the connector:
   - **api_token** *(required, secret)* — paste the token from Step 1.
   - **api_version** *(optional)* — leave blank to use the pinned default
     (`2026-04`). Only override if you've validated a newer Monday API version.
4. *(Optional, recommended)* In **External options allow list**, add the
   table-level options so you can configure tables later:

   ```
   board_ids,state,kind,page_size,request_timeout_seconds
   ```

5. Click **Next**.

---

## Step 4 — Configure the pipeline

1. **Pipeline name** — a descriptive name, e.g. `monday_ingest`.
2. **Event log location** — choose the **catalog** and **schema** where
   Databricks stores the pipeline's event log and, by default, the ingested
   tables (e.g. catalog `main`, schema `monday`). You need write access here.
3. **Root path** — a workspace path where the connector source is cloned, e.g.
   `/Workspace/Users/<your-email>/connectors/monday`.
4. Click **Create pipeline**. Databricks clones the repo at your branch and
   scaffolds an `ingest.py`.

---

## Step 5 — Choose the tables to ingest (`ingest.py`)

Open `ingest.py` in the pipeline editor and edit the `objects` list to choose
your tables. Use the connection name from Step 3.

```python
pipeline_spec = {
    "connection_name": "monday_conn",
    "objects": [
        # CDC (incremental) tables — full snapshot first, then only changes
        {"table": {"source_table": "boards", "state": "active"}},
        {"table": {"source_table": "items", "board_ids": "18394670765,18394670764"}},

        # Snapshot (full-refresh) tables
        {"table": {"source_table": "users"}},
        {"table": {"source_table": "workspaces"}},
        {"table": {"source_table": "groups"}},
        {"table": {"source_table": "tags"}},
        {"table": {"source_table": "updates"}},
        {"table": {"source_table": "activity_logs"}},
    ],
}
```

Available source tables: `boards`, `items`, `users`, `workspaces`, `teams`,
`groups`, `tags`, `updates`, `activity_logs`.

Per-object options (must be in the connection's allow list from Step 3):

| Option | Tables | Purpose |
|--------|--------|---------|
| `board_ids` | items, groups, tags, activity_logs | Comma-separated board IDs to scope the read. Omit to auto-discover all boards. |
| `state` | boards, workspaces | Filter by `active` / `all` / `archived` / `deleted`. |
| `kind` | users, workspaces | Filter by kind (e.g. users `non_guests`). |
| `page_size` | boards, items, users, workspaces, updates | Records per page (smaller = gentler on rate limits). |

You can also set optional per-table destinations: `destination_catalog`,
`destination_schema`, `destination_table`.

> **Tip — start small.** For large Monday accounts, list one or two
> `board_ids` for `items` first to validate the pipeline before expanding to
> all boards.

---

## Step 6 — Run and schedule

1. Click **Run** (or **Run pipeline**) to start a manual run. The first run does
   a full snapshot; later runs of `boards`/`items` pull only changes via
   Monday's Activity Logs API.
2. When it succeeds, the tables appear under the catalog/schema you chose. Query
   them from a SQL editor or notebook, e.g.:

   ```sql
   SELECT * FROM main.monday.boards LIMIT 100;
   ```

3. To run on a cadence, add a **schedule** (e.g. hourly/daily) from the pipeline
   page.

---

## How the data syncs

- **`boards` and `items`** are **CDC** tables: the first run is a full snapshot;
  subsequent runs query Monday's Activity Logs to fetch only changed entities
  (with a 60-second lookback so near-simultaneous edits aren't missed).
- **All other tables** are **full-refresh snapshots** on each run.
- The connector pins the Monday API version (`2026-04`) and **retries with
  backoff** on rate-limit / complexity errors, honoring Monday's
  `retry_in_seconds`.

---

## Troubleshooting

| Symptom | Likely cause / fix |
|---------|--------------------|
| **+ Add Community Connector tile is missing** | Enable the *Community connectors* preview under **Settings → Previews** (admin). |
| **Can't clone the repo** | For a private fork, add a Databricks Git credential with access; confirm the URL and branch name. |
| **401 / authentication failed** | Token is wrong or was regenerated. Recreate the connection with a fresh token. The token needs no `Bearer` prefix. |
| **No items returned** | You may lack access to those boards in Monday, or `board_ids` is wrong. Confirm visibility in the Monday UI, or set `board_ids` explicitly. |
| **Rate limit / complexity errors** | Lower `page_size`, scope reads with `board_ids`, or run less frequently. Free/trial Monday plans have a small complexity budget. |
| **Option ignored** | The table option isn't in the connection's `externalOptionsAllowList`. Add it (Step 3) and re-create/update the connection. |

---

## References

- [Create a custom connector (Databricks docs)](https://docs.databricks.com/aws/en/ingestion/community-build)
- [Use a registered community connector](https://docs.databricks.com/aws/en/ingestion/community-deploy)
- [Community connectors overview](https://docs.databricks.com/aws/en/ingestion/community-connectors)
- [Monday.com API reference](https://developer.monday.com/api-reference/reference/about-the-api-reference)
- Connector reference: [README.md](README.md)
