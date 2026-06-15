"""SQL query templates for the University Registration Analytics app.

All queries target the `gold` schema built by `09_gold_layer.py` and
`10_gold_views.sql`. Filter values are passed as **named parameters**
(`:param_name`) via `databricks-sql-connector`'s `cursor.execute(sql,
parameters={...})` - never interpolated into the SQL string. This is the
safe pattern even when filter values originate from an LLM (see
`assistant/tools.py`).

Grain note - why a couple of queries hit base gold tables instead of the
vw_* views:
  - `gold.vw_registration_per_year` is rolled up across `semester` AND
    `major` (one row per year). To filter/group by `semester` and/or `major`
    (needed for components #1 and #2), we query its source table,
    `gold.registration_summary_by_term`, directly.
  - `gold.vw_students_graduating_per_term` is rolled up across `major` (one
    row per term). To break graduation outcomes down by major (component
    #4), we query its source table, `gold.student_graduation_outcomes`.
  - `gold.vw_instructor_metrics_by_term` and `gold.vw_registration_issues_by_term`
    already carry the grain the UI needs, so those are used directly.
"""

GOLD_SCHEMA = "gold"

TERMS = ["Fall", "Spring", "Summer"]

TERM_SORT_CASE = (
    "CASE WHEN semester = 'Spring' THEN 1 "
    "WHEN semester = 'Summer' THEN 2 "
    "WHEN semester = 'Fall' THEN 3 ELSE 0 END"
)

# ---------------------------------------------------------------------------
# Filter-population (lookup) queries - run once per session / on demand
# ---------------------------------------------------------------------------

Q_YEARS = f"""
SELECT DISTINCT year
FROM {GOLD_SCHEMA}.registration_summary_by_term
ORDER BY year
"""

Q_MAJORS = f"""
SELECT DISTINCT major, college
FROM {GOLD_SCHEMA}.registration_summary_by_term
ORDER BY major
"""

Q_INSTRUCTORS = f"""
SELECT DISTINCT instructor_id, instructor_name, department
FROM {GOLD_SCHEMA}.vw_instructor_metrics_by_term
WHERE instructor_name IS NOT NULL
ORDER BY instructor_name
"""

# ---------------------------------------------------------------------------
# Component 1: Card - total registrations & unique students for the
# selected (year, term, major) filters.
# ---------------------------------------------------------------------------

Q_REGISTRATION_TOTALS = f"""
SELECT
    SUM(total_registrations) AS total_registrations,
    SUM(unique_students)     AS unique_students,
    SUM(unique_classes)      AS unique_classes,
    SUM(enrolled_count)      AS enrolled_count,
    SUM(waitlisted_count)    AS waitlisted_count,
    SUM(dropped_count)       AS dropped_count,
    SUM(failed_count)        AS failed_count,
    SUM(cancelled_count)     AS cancelled_count
FROM {GOLD_SCHEMA}.registration_summary_by_term
WHERE year = :year
  AND (:semester IS NULL OR semester = :semester)
  AND (:major IS NULL OR major = :major)
"""

# ---------------------------------------------------------------------------
# Component 2: Chart - registrations per term within the selected year
# (optionally filtered to one major).
# ---------------------------------------------------------------------------

Q_REGISTRATIONS_PER_TERM = f"""
SELECT
    semester,
    SUM(total_registrations) AS total_registrations,
    SUM(unique_students)     AS unique_students,
    SUM(unique_classes)      AS unique_classes,
    SUM(enrolled_count)      AS enrolled_count,
    SUM(waitlisted_count)    AS waitlisted_count,
    SUM(dropped_count)       AS dropped_count,
    SUM(failed_count)        AS failed_count,
    SUM(cancelled_count)     AS cancelled_count
FROM {GOLD_SCHEMA}.registration_summary_by_term
WHERE year = :year
  AND (:major IS NULL OR major = :major)
GROUP BY semester
ORDER BY {TERM_SORT_CASE}
"""

# ---------------------------------------------------------------------------
# Component 3: Chart - instructor teaching load for the selected term
# (+ optional instructor filter).
# ---------------------------------------------------------------------------

Q_INSTRUCTOR_LOAD = f"""
SELECT
    instructor_id,
    instructor_name,
    department,
    college,
    title,
    year,
    semester,
    classes_taught,
    total_capacity,
    total_students,
    total_registrations,
    average_fill_rate,
    average_fill_rate_pct
FROM {GOLD_SCHEMA}.vw_instructor_metrics_by_term
WHERE year = :year
  AND semester = :semester
  AND (:instructor_id IS NULL OR instructor_id = :instructor_id)
ORDER BY total_students DESC
"""

# ---------------------------------------------------------------------------
# Component 4: Chart/table - students graduating in the selected term
# (overall summary + optional breakdown by major).
# ---------------------------------------------------------------------------

Q_GRADUATION_SUMMARY = f"""
SELECT
    expected_grad_year,
    expected_grad_semester,
    students_expected_to_graduate,
    students_graduated,
    students_withdrawn,
    students_still_active,
    graduation_rate,
    graduation_rate_pct
FROM {GOLD_SCHEMA}.vw_students_graduating_per_term
WHERE expected_grad_year = :year
  AND expected_grad_semester = :semester
"""

Q_GRADUATION_BY_MAJOR = f"""
SELECT
    major,
    college,
    students_expected_to_graduate,
    students_actually_graduated AS students_graduated,
    students_withdrawn,
    students_still_active,
    graduation_rate
FROM {GOLD_SCHEMA}.student_graduation_outcomes
WHERE expected_grad_year = :year
  AND expected_grad_semester = :semester
  AND (:major IS NULL OR major = :major)
ORDER BY major
"""

# ---------------------------------------------------------------------------
# Component 5: Table/charts - registration issues in the selected term:
# counts by issue type, counts by admin, and average resolution time.
# ---------------------------------------------------------------------------

Q_ISSUES_BY_TYPE = f"""
SELECT
    issue_type,
    SUM(issue_count)       AS issue_count,
    SUM(open_count)        AS open_count,
    SUM(in_progress_count) AS in_progress_count,
    SUM(resolved_count)    AS resolved_count,
    SUM(closed_count)      AS closed_count
FROM {GOLD_SCHEMA}.vw_registration_issues_by_term
WHERE year = :year
  AND semester = :semester
GROUP BY issue_type
ORDER BY issue_count DESC
"""

Q_ISSUES_BY_ADMIN = f"""
SELECT
    COALESCE(admin_name, 'Unassigned') AS admin_name,
    admin_role,
    SUM(issue_count)       AS issue_count,
    SUM(open_count)        AS open_count,
    SUM(in_progress_count) AS in_progress_count,
    SUM(resolved_count)    AS resolved_count,
    SUM(closed_count)      AS closed_count
FROM {GOLD_SCHEMA}.vw_registration_issues_by_term
WHERE year = :year
  AND semester = :semester
GROUP BY admin_name, admin_role
ORDER BY issue_count DESC
"""

# Weighted average resolution time across all (issue_type, admin) buckets in
# the selected term. `resolved_at` (and thus a resolution time) is set for
# both RESOLVED and CLOSED issues, so the weight is `resolved_count +
# closed_count` (see 11_dashboard_queries.sql for the same pattern).
Q_AVG_RESOLUTION_TIME = f"""
SELECT
    SUM(issue_count) AS issue_count,
    SUM(resolved_count + closed_count) AS resolved_or_closed_count,
    ROUND(
        SUM(avg_time_to_resolution_hours * (resolved_count + closed_count))
            / NULLIF(SUM(resolved_count + closed_count), 0), 2
    ) AS avg_time_to_resolution_hours,
    ROUND(
        SUM(avg_time_to_resolution_hours * (resolved_count + closed_count))
            / NULLIF(SUM(resolved_count + closed_count), 0) / 24.0, 2
    ) AS avg_time_to_resolution_days
FROM {GOLD_SCHEMA}.vw_registration_issues_by_term
WHERE year = :year
  AND semester = :semester
  AND avg_time_to_resolution_hours IS NOT NULL
"""
