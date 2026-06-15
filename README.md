# University Class Registration Demo (Databricks Medallion Architecture)

Synthetic data generator + end-to-end medallion pipeline (bronze → silver → gold)
for a medium-sized university's class registration system, plus dashboard-ready SQL
views/queries and a Databricks App for exploring the results.

## Pipeline overview

| Layer | Notebook(s) | Output |
|---|---|---|
| Bronze (raw, generated) | `01`–`07` | `dbfs:/demo/university/bronze/<table>` - 6 raw Delta tables |
| Silver (cleaned/conformed) | `08_silver_layer.py` | `dbfs:/demo/university/silver/<table>` - cleaned Delta tables, bad rows quarantined |
| Gold (analytics) | `09_gold_layer.py` | `dbfs:/demo/university/gold/<table>` - 4 aggregated Delta tables |
| Gold views (dashboard-ready) | `10_gold_views.sql` | `gold.vw_*` views on top of the gold tables |
| Dashboard queries | `11_dashboard_queries.sql` | Ready-to-paste SQL for a 4-widget Databricks SQL dashboard |
| App | `app/` | Databricks App (Streamlit) - filterable UI + AI assistant over the gold views |

## Scale (bronze layer)

| Table | Approx. rows | Notes |
|---|---|---|
| `students` | 5,000 | enrolled 2019-2025 |
| `instructors` | 300 | spread across 15 departments |
| `classes` | ~2,000 | across 8 semesters (Fall 2022 - Spring 2025) |
| `admins` | 40 | registrar, advisors, IT, dept admins, financial aid |
| `registration` | ~80,000-120,000 | more per-student registrations in Fall/Spring than Summer |
| `registration_issues` | small % of registrations | weighted toward failed/waitlisted/cancelled registrations |

## Schemas (bronze / silver)

### students
`student_id` (PK), `first_name`, `last_name`, `email`, `major`, `enrollment_year`,
`expected_grad_term`, `expected_grad_year`, `status` (`ACTIVE`/`GRADUATED`/`WITHDRAWN`/`ON_LEAVE`), `created_at`

### instructors
`instructor_id` (PK), `first_name`, `last_name`, `email`, `department`, `title`,
`hire_year`, `status` (`ACTIVE`/`EMERITUS`/`ON_LEAVE`)

### classes
`class_id` (PK), `course_code`, `course_name`, `department`, `credits`,
`instructor_id` (FK -> instructors), `semester`, `year`, `capacity`, `room`

### admins
`admin_id` (PK), `first_name`, `last_name`, `email`, `role`, `department` (nullable),
`hire_year`

### registration
`registration_id` (PK), `student_id` (FK -> students), `class_id` (FK -> classes),
`semester`, `year`, `status` (`ENROLLED`/`WAITLISTED`/`DROPPED`/`FAILED`/`CANCELLED`),
`created_at`

### registration_issues
`issue_id` (PK), `registration_id` (FK -> registration), `issue_type`, `created_at`,
`resolved_at` (nullable), `admin_id` (FK -> admins, nullable), `status`
(`OPEN`/`IN_PROGRESS`/`RESOLVED`/`CLOSED`)

## Gold layer tables and views

`09_gold_layer.py` builds four analytics tables from `silver.*`:

| Table | Grain |
|---|---|
| `gold.registration_summary_by_term` | `(year, semester, major)` |
| `gold.instructor_teaching_load` | `(instructor_id, year, semester)` |
| `gold.student_graduation_outcomes` | `(expected_grad_year, expected_grad_semester, major)` |
| `gold.registration_issue_summary` | `(year, semester, issue_type, admin_id)` |

`10_gold_views.sql` adds dashboard-friendly views on top of those tables:

| View | Source | Grain |
|---|---|---|
| `gold.vw_registration_per_year` | `gold.registration_summary_by_term` | `year` |
| `gold.vw_instructor_metrics_by_term` | `gold.instructor_teaching_load` | `(instructor_id, year, semester)` |
| `gold.vw_students_graduating_per_term` | `gold.student_graduation_outcomes` | `(expected_grad_year, expected_grad_semester)` |
| `gold.vw_registration_issues_by_term` | `gold.registration_issue_summary` | `(year, semester, issue_type, admin_id)` |

`11_dashboard_queries.sql` turns these views into 5 ready-to-paste queries for a
4-widget Databricks SQL dashboard (registrations per year/term, instructor load,
graduation trend, and issue counts/resolution time).

## Folder layout

```
university_registration_demo/
├── README.md
├── notebooks/
│   ├── 00_config.py                   # shared constants & helpers (bronze)
│   ├── 01_generate_students.py
│   ├── 02_generate_instructors.py
│   ├── 03_generate_classes.py
│   ├── 04_generate_admins.py
│   ├── 05_generate_registrations.py
│   ├── 06_generate_registration_issues.py
│   ├── 07_run_all.py                  # runs 01-06 end-to-end -> bronze
│   ├── 08_silver_layer.py             # bronze -> silver
│   ├── 09_gold_layer.py               # silver -> gold (4 tables)
│   ├── 10_gold_views.sql              # gold tables -> vw_* dashboard views
│   └── 11_dashboard_queries.sql       # vw_* -> 4-widget dashboard queries
└── app/                                # Databricks App (see app/README.md)
    ├── app.py
    ├── queries.py
    ├── data_access.py
    ├── charts.py
    ├── assistant/
    │   ├── tools.py
    │   └── agent.py
    ├── app.yaml
    ├── requirements.txt
    └── README.md
```

Each `.py`/`.sql` file under `notebooks/` is saved in **Databricks notebook source**
format (starts with `# Databricks notebook source` / `-- Databricks notebook source`
and uses `# COMMAND ----------` / `-- COMMAND ----------` cell separators), so
Databricks recognizes and renders them as notebooks automatically.

## Running the full pipeline on Databricks

1. **Push to git** and connect a Databricks Repo (*Workspace > Repos*) pointing at
   this repository, attached to a cluster with Spark + Delta (any standard
   Databricks Runtime).

2. **Bronze - generate raw data:**
   - Open `notebooks/07_run_all.py` and **Run All**. This runs notebooks `01`-`06`
     (each `%run`s its own dependencies) and writes the 6 bronze Delta tables to
     `dbfs:/demo/university/bronze/`.
   - The last cell prints row counts for each bronze table to verify the load.

3. **Silver - clean and conform:**
   - Open and run `notebooks/08_silver_layer.py`. This reads each `bronze.*` table,
     standardizes column names/types, applies data-quality filters, validates
     foreign keys (routing bad rows to `dbfs:/demo/university/silver/_quarantine/`),
     and writes cleaned tables to `dbfs:/demo/university/silver/`.

4. **Gold - build analytics tables:**
   - Open and run `notebooks/09_gold_layer.py`. This reads `silver.*`, builds the
     four aggregated tables listed above, and writes them to
     `dbfs:/demo/university/gold/`. The last cell verifies each table and prints
     row counts.

5. **Gold views - dashboard-ready views:**
   - Open and run `notebooks/10_gold_views.sql`. This registers the gold Delta
     paths as `gold.*` tables (`CREATE TABLE ... USING DELTA LOCATION ...`) and
     creates the four `gold.vw_*` views. The last few cells `SELECT * FROM` each
     view to verify.

6. **Dashboard queries (optional):**
   - Open `notebooks/11_dashboard_queries.sql` for 5 query cells you can paste
     into a new Databricks SQL Dashboard to create the 4 widgets described in the
     notebook's header (registrations per year/term, instructor load, graduation
     trend, issue counts + resolution time).

7. **App - deploy the Databricks App:**
   - See `app/README.md` for full deployment steps (attaching a SQL warehouse and
     a model-serving endpoint as app resources, granting access, and deploying).
     The app reads the `gold.vw_*` views from step 5 and is the only thing
     business users (PMs/admins) need access to.

## Customizing

All tunable bronze-generation parameters (row counts, semester list/weights,
department list, status distributions, issue probabilities) live near the top of
each `01`-`06` notebook (and shared constants in `00_config.py`). The random seed
is fixed (`SEED = 42`) for reproducibility - change or remove it for different
synthetic data each run.

Re-running any layer's notebook fully refreshes that layer (and should be followed
by re-running downstream layers, since all writes use `mode("overwrite")`):
`07/08/09` -> `10` (views are `CREATE OR REPLACE`, so re-running just picks up new
data) -> `11`/app (no rebuild needed - they query the views live).

## Reading the tables later

```python
# Bronze
students_df = spark.read.format("delta").load("dbfs:/demo/university/bronze/students")

# Silver
silver_students_df = spark.read.format("delta").load("dbfs:/demo/university/silver/students")

# Gold
gold_summary_df = spark.read.format("delta").load("dbfs:/demo/university/gold/registration_summary_by_term")
```

Or register a layer's Delta paths against a database/schema (the same pattern
`10_gold_views.sql` uses for `gold`):

```python
spark.sql("CREATE DATABASE IF NOT EXISTS bronze")
for table in ["students", "instructors", "classes", "admins", "registration", "registration_issues"]:
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS bronze.{table}
        USING DELTA
        LOCATION 'dbfs:/demo/university/bronze/{table}'
    """)
```
