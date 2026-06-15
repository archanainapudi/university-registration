-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 11 - Dashboard Queries
-- MAGIC
-- MAGIC Four Databricks SQL queries, one per dashboard widget, built on top of
-- MAGIC the `gold.*` tables/views from `09_gold_layer.py` and `10_gold_views.sql`.
-- MAGIC
-- MAGIC Each query returns data already shaped for its chart: a `term_label`
-- MAGIC (e.g. `"Fall 2022"`) for the x-axis and a `term_sort` integer so the
-- MAGIC x-axis can be sorted chronologically even though `term_label` is text.
-- MAGIC
-- MAGIC | widget | chart type | x-axis | series / group | y-axis |
-- MAGIC |---|---|---|---|---|
-- MAGIC | 1. Registrations per year by term | Bar (grouped) or line | `year` | `semester` | `total_registrations` |
-- MAGIC | 2. Classes per instructor per term (top 20) | Bar (grouped) | `instructor_name` | `term_label` | `classes_taught` |
-- MAGIC | 3. Students graduating per term | Bar or line | `term_label` | - | `students_graduated` (+ `graduation_rate_pct`) |
-- MAGIC | 4a. Registration issues per term by type | Bar (stacked/grouped) | `term_label` | `issue_type` | `issue_count` |
-- MAGIC | 4b. Avg resolution time per term | Line or bar (secondary widget) | `term_label` | - | `avg_time_to_resolution_hours` / `_days` |

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Widget 1: Total registrations per year, split by term
-- MAGIC
-- MAGIC **Chart:** grouped bar chart (or line chart) - x-axis = `year`,
-- MAGIC series/grouping = `semester`, value = `total_registrations`.
-- MAGIC One bar/line per term (Fall/Spring/Summer) for each academic year.
-- MAGIC `term_sort` can be used as a secondary sort key if the chart needs a
-- MAGIC single chronological axis instead (`year` + `semester`).

-- COMMAND ----------

SELECT
    year,
    semester,
    -- Display label for tooltips / single-axis variants, e.g. "Fall 2022"
    CONCAT(semester, ' ', year) AS term_label,
    -- Chronological sort key: Spring < Summer < Fall within a year
    year * 10 + CASE semester
        WHEN 'Spring' THEN 1
        WHEN 'Summer' THEN 2
        WHEN 'Fall'   THEN 3
        ELSE 0
    END AS term_sort,
    -- Sum across majors: total registration rows (any status) for this term
    SUM(total_registrations) AS total_registrations,
    -- Sum across majors: distinct-student count for this term (see note in
    -- 10_gold_views.sql re: cross-term double counting)
    SUM(unique_students) AS unique_students
FROM gold.registration_summary_by_term
GROUP BY year, semester
ORDER BY term_sort;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Widget 2: Classes offered per instructor per term (top 20 instructors)
-- MAGIC
-- MAGIC **Chart:** grouped bar chart - x-axis = `instructor_name`, series =
-- MAGIC `term_label`, value = `classes_taught`.
-- MAGIC
-- MAGIC The top 20 instructors are selected by **total classes taught across
-- MAGIC all terms**, then every term's row for those 20 instructors is returned
-- MAGIC so the chart can show a per-term breakdown for each one.

-- COMMAND ----------

WITH instructor_totals AS (
    -- Rank instructors by total classes taught across all terms
    SELECT
        instructor_id,
        instructor_name,
        SUM(classes_taught) AS total_classes
    FROM gold.vw_instructor_metrics_by_term
    GROUP BY instructor_id, instructor_name
    ORDER BY total_classes DESC
    LIMIT 20
)
SELECT
    m.instructor_name,
    m.department,
    m.college,
    m.year,
    m.semester,
    CONCAT(m.semester, ' ', m.year) AS term_label,
    m.year * 10 + CASE m.semester
        WHEN 'Spring' THEN 1
        WHEN 'Summer' THEN 2
        WHEN 'Fall'   THEN 3
        ELSE 0
    END AS term_sort,
    m.classes_taught,
    m.total_students,
    m.average_fill_rate_pct,
    t.total_classes AS instructor_total_classes
FROM gold.vw_instructor_metrics_by_term m
INNER JOIN instructor_totals t
    ON m.instructor_id = t.instructor_id
ORDER BY t.total_classes DESC, term_sort;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Widget 3: Students graduating per term over time
-- MAGIC
-- MAGIC **Chart:** bar or line chart - x-axis = `term_label` (sorted by
-- MAGIC `term_sort`), value = `students_graduated`. `graduation_rate_pct` is
-- MAGIC included for an optional secondary line (e.g. dual-axis rate overlay).

-- COMMAND ----------

SELECT
    expected_grad_year,
    expected_grad_semester,
    CONCAT(expected_grad_semester, ' ', expected_grad_year) AS term_label,
    expected_grad_year * 10 + CASE expected_grad_semester
        WHEN 'Spring' THEN 1
        WHEN 'Summer' THEN 2
        WHEN 'Fall'   THEN 3
        ELSE 0
    END AS term_sort,
    students_expected_to_graduate,
    students_graduated,
    students_withdrawn,
    students_still_active,
    graduation_rate_pct
FROM gold.vw_students_graduating_per_term
ORDER BY term_sort;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Widget 4a: Registration issues per term, by issue type
-- MAGIC
-- MAGIC **Chart:** stacked or grouped bar chart - x-axis = `term_label`
-- MAGIC (sorted by `term_sort`), series = `issue_type`, value = `issue_count`.
-- MAGIC Rolls `registration_issue_summary` up across admins (the source grain
-- MAGIC includes `admin_id`) to one row per `(term, issue_type)`.

-- COMMAND ----------

SELECT
    year,
    semester,
    CONCAT(semester, ' ', year) AS term_label,
    year * 10 + CASE semester
        WHEN 'Spring' THEN 1
        WHEN 'Summer' THEN 2
        WHEN 'Fall'   THEN 3
        ELSE 0
    END AS term_sort,
    issue_type,
    SUM(issue_count)        AS issue_count,
    SUM(open_count)         AS open_count,
    SUM(in_progress_count)  AS in_progress_count,
    SUM(resolved_count)     AS resolved_count,
    SUM(closed_count)       AS closed_count
FROM gold.registration_issue_summary
GROUP BY year, semester, issue_type
ORDER BY term_sort, issue_type;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Widget 4b: Average issue resolution time per term (secondary viz)
-- MAGIC
-- MAGIC **Chart:** line or bar chart - x-axis = `term_label` (sorted by
-- MAGIC `term_sort`), value = `avg_time_to_resolution_hours` (or `_days`).
-- MAGIC Pairs with widget 4a as a second visualization on the same dashboard
-- MAGIC tile (e.g. "issue volume" + "resolution speed" side by side).
-- MAGIC
-- MAGIC The per-(issue_type, admin) averages from `registration_issue_summary`
-- MAGIC are recombined into a single per-term average. `resolved_at` (and thus
-- MAGIC a resolution time) is set for both `RESOLVED` and `CLOSED` issues, so
-- MAGIC each bucket's average is weighted by `resolved_count + closed_count`
-- MAGIC (the number of issues that actually have a resolution time), not just
-- MAGIC `resolved_count`.

-- COMMAND ----------

SELECT
    year,
    semester,
    CONCAT(semester, ' ', year) AS term_label,
    year * 10 + CASE semester
        WHEN 'Spring' THEN 1
        WHEN 'Summer' THEN 2
        WHEN 'Fall'   THEN 3
        ELSE 0
    END AS term_sort,
    SUM(issue_count)    AS issue_count,
    SUM(resolved_count + closed_count) AS resolved_or_closed_count,
    -- Weighted average resolution time across all issue types / admins in
    -- the term, weighted by (resolved_count + closed_count); NULL if nothing
    -- has been resolved/closed yet
    ROUND(
        SUM(avg_time_to_resolution_hours * (resolved_count + closed_count))
            / NULLIF(SUM(resolved_count + closed_count), 0),
        2
    ) AS avg_time_to_resolution_hours,
    ROUND(
        SUM(avg_time_to_resolution_hours * (resolved_count + closed_count))
            / NULLIF(SUM(resolved_count + closed_count), 0) / 24.0,
        2
    ) AS avg_time_to_resolution_days
FROM gold.registration_issue_summary
WHERE avg_time_to_resolution_hours IS NOT NULL
GROUP BY year, semester
ORDER BY term_sort;
