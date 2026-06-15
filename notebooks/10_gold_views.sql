-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 10 - Gold Layer: Dashboard Views
-- MAGIC
-- MAGIC Creates dashboard-friendly SQL views on top of the `gold.*` Delta tables
-- MAGIC built in `09_gold_layer.py`. Each view re-shapes or rolls up a gold table
-- MAGIC into the grain a BI dashboard typically wants, with friendly column
-- MAGIC names and a couple of derived convenience metrics (percentages, days).
-- MAGIC
-- MAGIC | view | source table | grain |
-- MAGIC |---|---|---|
-- MAGIC | `gold.vw_registration_per_year` | `gold.registration_summary_by_term` | one row per `year` |
-- MAGIC | `gold.vw_instructor_metrics_by_term` | `gold.instructor_teaching_load` | one row per `(instructor_id, year, semester)` |
-- MAGIC | `gold.vw_students_graduating_per_term` | `gold.student_graduation_outcomes` | one row per `(expected_grad_year, expected_grad_semester)` |
-- MAGIC | `gold.vw_registration_issues_by_term` | `gold.registration_issue_summary` | one row per `(year, semester, issue_type, admin_id)` |

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Register the gold schema and Delta tables
-- MAGIC
-- MAGIC The gold tables were written as raw Delta paths under
-- MAGIC `dbfs:/demo/university/gold/`. Register them in a `gold` database so the
-- MAGIC views below can reference them by name (one-time / idempotent).

-- COMMAND ----------

CREATE DATABASE IF NOT EXISTS gold;

CREATE TABLE IF NOT EXISTS gold.registration_summary_by_term
USING DELTA
LOCATION 'dbfs:/demo/university/gold/registration_summary_by_term';

CREATE TABLE IF NOT EXISTS gold.instructor_teaching_load
USING DELTA
LOCATION 'dbfs:/demo/university/gold/instructor_teaching_load';

CREATE TABLE IF NOT EXISTS gold.student_graduation_outcomes
USING DELTA
LOCATION 'dbfs:/demo/university/gold/student_graduation_outcomes';

CREATE TABLE IF NOT EXISTS gold.registration_issue_summary
USING DELTA
LOCATION 'dbfs:/demo/university/gold/registration_issue_summary';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1. `gold.vw_registration_per_year`
-- MAGIC
-- MAGIC **Grain:** one row per `year`.
-- MAGIC Rolls `registration_summary_by_term` up across semesters and majors to
-- MAGIC give a single academic-year view: total registrations, a per-term split,
-- MAGIC and a registration-status breakdown.
-- MAGIC
-- MAGIC > **Note on `unique_students`:** this is the *sum* of each term's
-- MAGIC > distinct-student count. A student enrolled in both Fall and Spring of
-- MAGIC > the same year is counted once per term ("student-terms"), not once for
-- MAGIC > the year - the source table is already pre-aggregated and no longer has
-- MAGIC > row-level `student_id` detail to re-distinct across terms.

-- COMMAND ----------

CREATE OR REPLACE VIEW gold.vw_registration_per_year AS
SELECT
    year,

    -- Total registration rows (any status) across all terms in the year
    SUM(total_registrations) AS total_registrations,

    -- Sum of each term's distinct-student / distinct-class counts (see note above)
    SUM(unique_students) AS unique_students,
    SUM(unique_classes)  AS unique_classes,

    -- Per-term registration volume (Fall / Spring / Summer split)
    SUM(CASE WHEN semester = 'Fall'   THEN total_registrations ELSE 0 END) AS fall_registrations,
    SUM(CASE WHEN semester = 'Spring' THEN total_registrations ELSE 0 END) AS spring_registrations,
    SUM(CASE WHEN semester = 'Summer' THEN total_registrations ELSE 0 END) AS summer_registrations,

    -- Registration status breakdown for the year
    SUM(enrolled_count)   AS enrolled_count,
    SUM(waitlisted_count) AS waitlisted_count,
    SUM(dropped_count)    AS dropped_count,
    SUM(failed_count)     AS failed_count,
    SUM(cancelled_count)  AS cancelled_count

FROM gold.registration_summary_by_term
GROUP BY year
ORDER BY year;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2. `gold.vw_instructor_metrics_by_term`
-- MAGIC
-- MAGIC **Grain:** one row per `(instructor_id, year, semester)`.
-- MAGIC Friendly rename/passthrough of `instructor_teaching_load`, with
-- MAGIC `average_fill_rate` rounded and also expressed as a percentage for
-- MAGIC display.

-- COMMAND ----------

CREATE OR REPLACE VIEW gold.vw_instructor_metrics_by_term AS
SELECT
    instructor_id,
    instructor_name,
    department,
    college,
    title,
    year,
    semester,

    -- Number of distinct classes the instructor taught this term
    number_of_classes AS classes_taught,

    -- Total seats available across all of the instructor's classes this term
    total_capacity,

    -- Total students with status = ENROLLED across the instructor's classes
    total_enrolled_students AS total_students,

    -- Total registration rows (any status) across the instructor's classes
    total_registrations,

    -- Mean of (enrolled / capacity) across the instructor's classes, 0-1 scale
    ROUND(average_fill_rate, 4) AS average_fill_rate,

    -- Same metric expressed as a percentage for dashboard display
    ROUND(average_fill_rate * 100, 1) AS average_fill_rate_pct

FROM gold.instructor_teaching_load
ORDER BY year, semester, instructor_name;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3. `gold.vw_students_graduating_per_term`
-- MAGIC
-- MAGIC **Grain:** one row per `(expected_grad_year, expected_grad_semester)`.
-- MAGIC Rolls `student_graduation_outcomes` up across majors and colleges to give
-- MAGIC a single per-term graduation summary, plus a graduation rate and a
-- MAGIC withdrawal rate.
-- MAGIC
-- MAGIC > "Graduated" remains the **simulated** flag from the silver layer
-- MAGIC > (`status == 'GRADUATED'`) - see `09_gold_layer.py` for details.

-- COMMAND ----------

CREATE OR REPLACE VIEW gold.vw_students_graduating_per_term AS
SELECT
    expected_grad_year,
    expected_grad_semester,

    -- Total students whose program says they should graduate this term
    SUM(students_expected_to_graduate) AS students_expected_to_graduate,

    -- Of those, how many are flagged as having graduated (simulated)
    SUM(students_actually_graduated) AS students_graduated,

    -- Of those, how many withdrew instead of graduating on schedule
    SUM(students_withdrawn) AS students_withdrawn,

    -- Of those, how many are still active / on leave (graduation pending)
    SUM(students_still_active) AS students_still_active,

    -- Overall graduation rate = graduated / expected, 0-1 scale
    ROUND(
        SUM(students_actually_graduated) / SUM(students_expected_to_graduate),
        4
    ) AS graduation_rate,

    -- Same metric expressed as a percentage for dashboard display
    ROUND(
        100.0 * SUM(students_actually_graduated) / SUM(students_expected_to_graduate),
        1
    ) AS graduation_rate_pct,

    -- Share of the expected cohort that withdrew instead of graduating
    ROUND(
        SUM(students_withdrawn) / SUM(students_expected_to_graduate),
        4
    ) AS withdrawal_rate

FROM gold.student_graduation_outcomes
GROUP BY expected_grad_year, expected_grad_semester
ORDER BY expected_grad_year, expected_grad_semester;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4. `gold.vw_registration_issues_by_term`
-- MAGIC
-- MAGIC **Grain:** one row per `(year, semester, issue_type, admin_id)`.
-- MAGIC Friendly rename/passthrough of `registration_issue_summary`, with the
-- MAGIC average resolution time also expressed in days. `admin_id`/`admin_name`
-- MAGIC may be `NULL`, representing issues not yet assigned to any admin.

-- COMMAND ----------

CREATE OR REPLACE VIEW gold.vw_registration_issues_by_term AS
SELECT
    year,
    semester,
    issue_type,
    admin_id,
    admin_name,
    role AS admin_role,

    -- Total issues logged in this (term, issue_type, admin) bucket
    issue_count,

    -- Status breakdown for the bucket
    open_count,
    in_progress_count,
    resolved_count,
    closed_count,

    -- Average time from issue creation to resolution, in hours
    -- (NULL if no issues in this bucket have been resolved yet)
    avg_time_to_resolution_hours,

    -- Same metric expressed in days for dashboard display
    ROUND(avg_time_to_resolution_hours / 24.0, 2) AS avg_time_to_resolution_days

FROM gold.registration_issue_summary
ORDER BY year, semester, issue_type, admin_name;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Verify views

-- COMMAND ----------

SELECT * FROM gold.vw_registration_per_year;

-- COMMAND ----------

SELECT * FROM gold.vw_instructor_metrics_by_term LIMIT 10;

-- COMMAND ----------

SELECT * FROM gold.vw_students_graduating_per_term;

-- COMMAND ----------

SELECT * FROM gold.vw_registration_issues_by_term LIMIT 20;
