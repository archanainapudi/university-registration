"""SQL warehouse connectivity for the University Registration Analytics app.

Follows the standard Databricks Apps pattern: the app runs as its own
service principal, which is granted access to a SQL warehouse via the app's
"Resources" configuration (see `app.yaml` / the Databricks Apps UI). At
runtime, Databricks injects `DATABRICKS_HOST` and OAuth credentials for that
service principal; `databricks.sdk.core.Config()` picks them up
automatically, and `credentials_provider=cfg.authenticate` lets
`databricks-sql-connector` use the same OAuth token (no PATs needed).

The SQL warehouse's HTTP path is resolved from the `DATABRICKS_WAREHOUSE_ID`
env var, which should be set to the warehouse attached as a resource to this
app (Databricks Apps surfaces the resource's ID this way once it's wired up
in the app's resource configuration).
"""

import os
import pandas as pd
import streamlit as st
from databricks import sql as dbsql
from databricks.sdk.core import Config


@st.cache_resource(show_spinner=False)
def _get_config() -> Config:
    # Reads DATABRICKS_HOST / OAuth client creds injected by the Apps runtime.
    return Config()


def _http_path() -> str:
    warehouse_id = os.environ["DATABRICKS_WAREHOUSE_ID"]
    return f"/sql/1.0/warehouses/{warehouse_id}"


@st.cache_data(ttl=300, show_spinner="Querying gold tables...")
def run_query(sql: str, params: dict | None = None) -> pd.DataFrame:
    """Execute a parameterized SQL query against the SQL warehouse and
    return the result as a pandas DataFrame.

    `params` values are bound via `:name` placeholders in `sql` - never via
    Python string formatting - so this is safe to call with filter values
    that ultimately come from user input or the AI assistant.

    Results are cached for 5 minutes per (sql, params) combination, which is
    plenty for a demo dataset that's only refreshed by re-running the gold
    layer notebooks.
    """
    cfg = _get_config()
    with dbsql.connect(
        server_hostname=cfg.host,
        http_path=_http_path(),
        credentials_provider=lambda: cfg.authenticate,
    ) as conn:
        with conn.cursor() as cursor:
            cursor.execute(sql, parameters=params or {})
            arrow_table = cursor.fetchall_arrow()
            return arrow_table.to_pandas()
