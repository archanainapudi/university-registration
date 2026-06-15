"""Plotly chart builders for the University Registration Analytics app.

Each function takes the pandas DataFrame returned by the corresponding query
in `queries.py` and returns a Plotly Figure ready for `st.plotly_chart`.
Functions are defensive about empty DataFrames (return a figure with a
"no data" annotation) so the app doesn't crash when a filter combination has
no rows.
"""

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go

TERM_ORDER = ["Spring", "Summer", "Fall"]


def _empty_figure(message: str = "No data for the selected filters") -> go.Figure:
    fig = go.Figure()
    fig.add_annotation(
        text=message,
        showarrow=False,
        font=dict(size=14),
        xref="paper",
        yref="paper",
        x=0.5,
        y=0.5,
    )
    fig.update_xaxes(visible=False)
    fig.update_yaxes(visible=False)
    return fig


# ---------------------------------------------------------------------------
# Component 2: registrations per term within the selected year
# ---------------------------------------------------------------------------
def registrations_per_term_chart(df: pd.DataFrame) -> go.Figure:
    if df.empty:
        return _empty_figure()

    df = df.copy()
    df["semester"] = pd.Categorical(df["semester"], categories=TERM_ORDER, ordered=True)
    df = df.sort_values("semester")

    fig = px.bar(
        df,
        x="semester",
        y="total_registrations",
        text="total_registrations",
        labels={"semester": "Term", "total_registrations": "Total registrations"},
        title="Registrations per term",
    )
    fig.update_traces(textposition="outside")
    return fig


# ---------------------------------------------------------------------------
# Component 2 (status breakdown variant): stacked bar of status counts/term
# ---------------------------------------------------------------------------
def registration_status_chart(df: pd.DataFrame) -> go.Figure:
    if df.empty:
        return _empty_figure()

    status_cols = [
        "enrolled_count",
        "waitlisted_count",
        "dropped_count",
        "failed_count",
        "cancelled_count",
    ]
    melted = df.melt(
        id_vars=["semester"],
        value_vars=status_cols,
        var_name="status",
        value_name="count",
    )
    melted["status"] = melted["status"].str.replace("_count", "", regex=False).str.title()
    melted["semester"] = pd.Categorical(melted["semester"], categories=TERM_ORDER, ordered=True)
    melted = melted.sort_values("semester")

    fig = px.bar(
        melted,
        x="semester",
        y="count",
        color="status",
        barmode="stack",
        labels={"semester": "Term", "count": "Registrations", "status": "Status"},
        title="Registration status breakdown per term",
    )
    return fig


# ---------------------------------------------------------------------------
# Component 3: instructor teaching load (classes + students)
# ---------------------------------------------------------------------------
def instructor_load_chart(df: pd.DataFrame, top_n: int = 20) -> go.Figure:
    if df.empty:
        return _empty_figure()

    plot_df = df.head(top_n).copy()
    melted = plot_df.melt(
        id_vars=["instructor_name"],
        value_vars=["classes_taught", "total_students"],
        var_name="metric",
        value_name="value",
    )
    melted["metric"] = melted["metric"].map(
        {"classes_taught": "Classes taught", "total_students": "Total students"}
    )

    fig = px.bar(
        melted,
        x="instructor_name",
        y="value",
        color="metric",
        barmode="group",
        labels={"instructor_name": "Instructor", "value": "Count", "metric": ""},
        title="Instructor teaching load",
    )
    fig.update_xaxes(tickangle=-45)
    return fig


def instructor_fill_rate_chart(df: pd.DataFrame, top_n: int = 20) -> go.Figure:
    if df.empty:
        return _empty_figure()

    plot_df = df.head(top_n)
    fig = px.bar(
        plot_df,
        x="instructor_name",
        y="average_fill_rate_pct",
        labels={"instructor_name": "Instructor", "average_fill_rate_pct": "Avg fill rate (%)"},
        title="Instructor average fill rate",
    )
    fig.update_xaxes(tickangle=-45)
    fig.update_yaxes(range=[0, 100])
    return fig


# ---------------------------------------------------------------------------
# Component 4: students graduating, broken down by major
# ---------------------------------------------------------------------------
def graduation_by_major_chart(df: pd.DataFrame) -> go.Figure:
    if df.empty:
        return _empty_figure()

    melted = df.melt(
        id_vars=["major"],
        value_vars=["students_expected_to_graduate", "students_graduated"],
        var_name="metric",
        value_name="value",
    )
    melted["metric"] = melted["metric"].map(
        {
            "students_expected_to_graduate": "Expected to graduate",
            "students_graduated": "Actually graduated",
        }
    )

    fig = px.bar(
        melted,
        x="major",
        y="value",
        color="metric",
        barmode="group",
        labels={"major": "Major", "value": "Students", "metric": ""},
        title="Students graduating by major",
    )
    fig.update_xaxes(tickangle=-45)
    return fig


# ---------------------------------------------------------------------------
# Component 5: registration issues - by type and by admin
# ---------------------------------------------------------------------------
def issues_by_type_chart(df: pd.DataFrame) -> go.Figure:
    if df.empty:
        return _empty_figure()

    fig = px.bar(
        df,
        x="issue_type",
        y="issue_count",
        text="issue_count",
        labels={"issue_type": "Issue type", "issue_count": "Issue count"},
        title="Registration issues by type",
    )
    fig.update_traces(textposition="outside")
    fig.update_xaxes(tickangle=-30)
    return fig


def issues_by_admin_chart(df: pd.DataFrame) -> go.Figure:
    if df.empty:
        return _empty_figure()

    fig = px.bar(
        df,
        x="admin_name",
        y="issue_count",
        color="admin_role",
        text="issue_count",
        labels={"admin_name": "Admin", "issue_count": "Issue count", "admin_role": "Role"},
        title="Registration issues by admin",
    )
    fig.update_traces(textposition="outside")
    fig.update_xaxes(tickangle=-30)
    return fig
