# University Registration Analytics — Databricks App

A single-page Streamlit app for program managers and academic administrators
to explore the university registration **gold** layer, plus an AI assistant
panel for natural-language questions.

## What it shows

- **Top filter bar**: academic year, term (Fall/Spring/Summer), major, instructor.
- **Overview card**: total registrations, unique students/classes, and a
  status breakdown (enrolled/waitlisted/dropped/failed/cancelled) for the
  selected filters.
- **Registrations per term**: bar charts of registration volume and status
  mix across terms within the selected year.
- **Instructor teaching load**: classes taught, students, and fill rate per
  instructor for the selected (or busiest) term.
- **Students graduating**: graduation summary and per-major breakdown for
  the selected term.
- **Registration issues**: counts by issue type and by admin, plus average
  resolution time, for the selected term.
- **Ask the assistant**: a chat panel backed by a tool-calling LLM agent
  that queries the four `gold.vw_*` views and explains the results.

## Data dependencies

The app reads from the `gold` schema built by the notebooks in
`../notebooks/`:

- `09_gold_layer.py` → `gold.registration_summary_by_term`,
  `gold.instructor_teaching_load`, `gold.student_graduation_outcomes`,
  `gold.registration_issue_summary`
- `10_gold_views.sql` → `gold.vw_registration_per_year`,
  `gold.vw_instructor_metrics_by_term`, `gold.vw_students_graduating_per_term`,
  `gold.vw_registration_issues_by_term`

Run those notebooks (in order) before using the app.

## Project structure

```
app/
├── app.py              # Main Streamlit page - filters, layout, assistant chat
├── queries.py          # Parameterized SQL templates against the gold schema
├── data_access.py       # SQL warehouse connection (OAuth via databricks-sdk)
├── charts.py            # Plotly chart builders for each component
├── assistant/
│   ├── tools.py         # @tool-decorated parameterized queries for the agent
│   └── agent.py          # LangGraph ReAct agent wrapping those tools
├── app.yaml              # Databricks App runtime config
├── requirements.txt
└── README.md
```

## Deploying as a Databricks App

1. **Upload the app source.** From the repo root, sync this `app/`
   directory into a Databricks workspace folder (e.g. via the Databricks
   CLI: `databricks sync app /Workspace/Users/<you>/university-registration-app`),
   or use **Workspace → Create → App** and point it at this folder.

2. **Create the app** (Databricks UI → **Compute → Apps → Create app**, or
   `databricks apps create university-registration-app`), choosing this
   folder as the source and `app.yaml` as the config.

3. **Attach resources** under the app's **Resources** tab:
   - A **SQL warehouse** (any size is fine for this demo) → this becomes
     `DATABRICKS_WAREHOUSE_ID` per `app.yaml`. Grant the app's service
     principal **"Can use"** on the warehouse.
   - A **model serving endpoint** for the assistant (e.g.
     `databricks-meta-llama-3-3-70b-instruct`, a Foundation Model API
     endpoint available by default in most workspaces - update
     `LLM_ENDPOINT` in `assistant/agent.py` if you use a different one).
     Grant the app's service principal **"Can query"**.

4. **Grant table access.** The app's service principal also needs
   **SELECT** on the `gold` schema (the tables and views listed above) -
   e.g. via Unity Catalog grants:
   ```sql
   GRANT USE SCHEMA, SELECT ON SCHEMA gold TO `<app-service-principal>`;
   ```

5. **Deploy**: `databricks apps deploy university-registration-app
   --source-code-path /Workspace/Users/<you>/university-registration-app`.

6. **Share access.** Give business users (PMs, admins) **"Can Use"** on the
   App itself. They get the URL to the running Streamlit UI and never see
   the notebooks, SQL warehouse, or raw gold tables directly.

## Local development

You can run the Streamlit UI locally against a real workspace for testing:

```bash
pip install -r requirements.txt
export DATABRICKS_HOST=https://<your-workspace>.cloud.databricks.com
export DATABRICKS_WAREHOUSE_ID=<warehouse-id>
# Provide credentials for databricks-sdk's Config(), e.g. via
# `databricks auth login` (OAuth) or DATABRICKS_TOKEN for a PAT.
streamlit run app.py
```

The AI assistant additionally needs access to the configured model serving
endpoint (`LLM_ENDPOINT` in `assistant/agent.py`) under the same credentials.

## Security notes

- All filter values - including those chosen by the AI assistant - are
  bound via named parameters (`:year`, `:semester`, ...) in
  `databricks-sql-connector`'s `cursor.execute(sql, parameters={...})`.
  Nothing is ever interpolated into SQL strings, so the assistant cannot
  construct or execute arbitrary SQL.
- The assistant can only call the four read-only tools in
  `assistant/tools.py`, each scoped to one `gold.vw_*` view.
