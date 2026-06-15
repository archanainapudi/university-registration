"""Tool definitions for the AI assistant panel.

Each tool maps to exactly one of the four gold-layer dashboard views and
executes a parameterized SQL query built from the LLM's chosen filter
arguments. Filter values are always bound via `:name` placeholders (handled
by `data_access.run_query`), never string-interpolated - so even though an
LLM is choosing the values, it cannot inject arbitrary SQL. The LLM can only
select *which* of a small set of pre-defined, equality/ILIKE filters to
apply.

Results are returned as a JSON string (one object per row, capped at
`MAX_ROWS`) so the agent's LLM can read them directly and ground its
natural-language answer in the actual numbers.
"""

from typing import Optional

from langchain_core.tools import tool

from data_access import run_query

GOLD_SCHEMA = "gold"
MAX_ROWS = 200


def _to_json(df) -> str:
    if df.empty:
        return "[]"
    return df.head(MAX_ROWS).to_json(orient="records")


@tool
def query_registration_per_year(year: Optional[int] = None) -> str:
    """Look up registration metrics for one academic year (or all years if
    `year` is omitted): total registrations, unique students, unique
    classes, a per-term breakdown (fall/spring/summer registration counts),
    and a registration-status breakdown (enrolled, waitlisted, dropped,
    failed, cancelled). Source: gold.vw_registration_per_year.
    """
    sql = f"SELECT * FROM {GOLD_SCHEMA}.vw_registration_per_year"
    params = {}
    if year is not None:
        sql += " WHERE year = :year"
        params["year"] = year
    sql += " ORDER BY year"
    return _to_json(run_query(sql, params))


@tool
def query_instructor_metrics(
    year: Optional[int] = None,
    semester: Optional[str] = None,
    instructor_name: Optional[str] = None,
) -> str:
    """Look up instructor teaching load: classes taught, total students,
    total capacity, total registrations, and average fill rate, per
    instructor per term. Optionally filter by academic year, term
    (Fall, Spring, or Summer), and/or instructor name (partial,
    case-insensitive match). Source: gold.vw_instructor_metrics_by_term.
    """
    conditions, params = [], {}
    if year is not None:
        conditions.append("year = :year")
        params["year"] = year
    if semester is not None:
        conditions.append("semester = :semester")
        params["semester"] = semester
    if instructor_name is not None:
        conditions.append("instructor_name ILIKE :instructor_name")
        params["instructor_name"] = f"%{instructor_name}%"

    sql = f"SELECT * FROM {GOLD_SCHEMA}.vw_instructor_metrics_by_term"
    if conditions:
        sql += " WHERE " + " AND ".join(conditions)
    sql += " ORDER BY year, semester, total_students DESC"
    return _to_json(run_query(sql, params))


@tool
def query_graduation_outcomes(
    year: Optional[int] = None,
    semester: Optional[str] = None,
) -> str:
    """Look up student graduation outcomes for a term: how many students
    were expected to graduate, how many actually graduated (a simulated
    flag based on student status), how many withdrew, how many are still
    active, and the resulting graduation rate. Optionally filter by academic
    year and/or term (Fall, Spring, or Summer).
    Source: gold.vw_students_graduating_per_term.
    """
    conditions, params = [], {}
    if year is not None:
        conditions.append("expected_grad_year = :year")
        params["year"] = year
    if semester is not None:
        conditions.append("expected_grad_semester = :semester")
        params["semester"] = semester

    sql = f"SELECT * FROM {GOLD_SCHEMA}.vw_students_graduating_per_term"
    if conditions:
        sql += " WHERE " + " AND ".join(conditions)
    sql += " ORDER BY expected_grad_year, expected_grad_semester"
    return _to_json(run_query(sql, params))


@tool
def query_registration_issues(
    year: Optional[int] = None,
    semester: Optional[str] = None,
    issue_type: Optional[str] = None,
    admin_name: Optional[str] = None,
) -> str:
    """Look up registration-issue metrics: issue counts broken down by
    status (open, in progress, resolved, closed) and average resolution
    time, grouped by issue type and assigned admin. Optionally filter by
    academic year, term (Fall, Spring, or Summer), issue type (e.g.
    CAPACITY_EXCEEDED, PAYMENT_HOLD, SCHEDULE_CONFLICT), and/or admin name
    (partial, case-insensitive match). An admin_name of 'Unassigned'
    represents issues with no admin assigned yet.
    Source: gold.vw_registration_issues_by_term.
    """
    conditions, params = [], {}
    if year is not None:
        conditions.append("year = :year")
        params["year"] = year
    if semester is not None:
        conditions.append("semester = :semester")
        params["semester"] = semester
    if issue_type is not None:
        conditions.append("issue_type = :issue_type")
        params["issue_type"] = issue_type
    if admin_name is not None:
        conditions.append("admin_name ILIKE :admin_name")
        params["admin_name"] = f"%{admin_name}%"

    sql = f"SELECT * FROM {GOLD_SCHEMA}.vw_registration_issues_by_term"
    if conditions:
        sql += " WHERE " + " AND ".join(conditions)
    sql += " ORDER BY year, semester, issue_count DESC"
    return _to_json(run_query(sql, params))


TOOLS = [
    query_registration_per_year,
    query_instructor_metrics,
    query_graduation_outcomes,
    query_registration_issues,
]
