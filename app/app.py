"""University Registration Analytics - Databricks App.

A single-page Streamlit app for program managers and academic administrators
to explore the university registration gold layer:

  - Top filter bar: academic year, term, major, instructor.
  - Component 1: card with total registrations / unique students for the
    selected filters.
  - Component 2: registrations per term within the selected year.
  - Component 3: instructor teaching load for the selected term
    (+ optional instructor filter).
  - Component 4: students graduating in the selected term, broken down by
    major.
  - Component 5: registration issues in the selected term - by type, by
    admin, and average resolution time.
  - An "Ask the assistant" panel where users can ask natural-language
    questions, answered by a tool-calling LLM agent that queries the same
    gold views.

This file is the only entry point business users interact with. Deployed as
a Databricks App, users see only this UI - the underlying notebooks and SQL
warehouse are not exposed to them (see README.md for deployment notes).
"""

import pandas as pd
import streamlit as st

import charts as c
import queries as q
from data_access import run_query
from assistant.agent import ask, build_agent

st.set_page_config(
    page_title="University Registration Analytics",
    page_icon="🎓",
    layout="wide",
)


# ---------------------------------------------------------------------------
# Filter options (cached for the session - these change rarely)
# ---------------------------------------------------------------------------
@st.cache_data(ttl=3600, show_spinner="Loading filter options...")
def load_filter_options():
    years_df = run_query(q.Q_YEARS)
    majors_df = run_query(q.Q_MAJORS)
    instructors_df = run_query(q.Q_INSTRUCTORS)
    return years_df, majors_df, instructors_df


st.title("🎓 University Registration Analytics")
st.caption(
    "Gold-layer dashboard for program managers and academic administrators. "
    "All figures are sourced from the `gold` schema views."
)

years_df, majors_df, instructors_df = load_filter_options()

if years_df.empty:
    st.error(
        "No data found in `gold.registration_summary_by_term`. "
        "Run the gold layer notebooks before using this app."
    )
    st.stop()

# ---------------------------------------------------------------------------
# Top filter bar
# ---------------------------------------------------------------------------
filter_cols = st.columns(4)

years = years_df["year"].tolist()
with filter_cols[0]:
    year = st.selectbox("Academic year", years, index=len(years) - 1)

with filter_cols[1]:
    term = st.selectbox("Term", ["All"] + q.TERMS)

majors = ["All"] + majors_df["major"].tolist() if not majors_df.empty else ["All"]
with filter_cols[2]:
    major = st.selectbox("Major", majors)

instructor_options = (
    ["All"] + instructors_df["instructor_name"].tolist() if not instructors_df.empty else ["All"]
)
with filter_cols[3]:
    instructor_name = st.selectbox("Instructor", instructor_options)

semester_filter = None if term == "All" else term
major_filter = None if major == "All" else major

if instructor_name != "All" and not instructors_df.empty:
    instructor_id = instructors_df.loc[
        instructors_df["instructor_name"] == instructor_name, "instructor_id"
    ].iloc[0]
else:
    instructor_id = None

st.divider()

# ---------------------------------------------------------------------------
# Component 1: Card - total registrations & unique students
# ---------------------------------------------------------------------------
st.subheader("Overview")

totals_df = run_query(
    q.Q_REGISTRATION_TOTALS,
    {"year": year, "semester": semester_filter, "major": major_filter},
)

if totals_df.empty or pd.isna(totals_df.iloc[0]["total_registrations"]):
    st.info("No registration data for the selected filters.")
else:
    row = totals_df.iloc[0]
    label = f"{semester_filter} {year}" if semester_filter else f"All terms, {year}"

    card_cols = st.columns(4)
    card_cols[0].metric("Total registrations", f"{int(row['total_registrations']):,}")
    card_cols[1].metric("Unique students", f"{int(row['unique_students']):,}")
    card_cols[2].metric("Unique classes", f"{int(row['unique_classes']):,}")
    card_cols[3].metric("Selection", label)

    status_cols = st.columns(5)
    status_cols[0].metric("Enrolled", f"{int(row['enrolled_count']):,}")
    status_cols[1].metric("Waitlisted", f"{int(row['waitlisted_count']):,}")
    status_cols[2].metric("Dropped", f"{int(row['dropped_count']):,}")
    status_cols[3].metric("Failed", f"{int(row['failed_count']):,}")
    status_cols[4].metric("Cancelled", f"{int(row['cancelled_count']):,}")

st.divider()

# ---------------------------------------------------------------------------
# Component 2: Chart - registrations per term within the selected year
# ---------------------------------------------------------------------------
st.subheader(f"Registrations per term — {year}")

per_term_df = run_query(q.Q_REGISTRATIONS_PER_TERM, {"year": year, "major": major_filter})

chart_cols = st.columns(2)
chart_cols[0].plotly_chart(c.registrations_per_term_chart(per_term_df), use_container_width=True)
chart_cols[1].plotly_chart(c.registration_status_chart(per_term_df), use_container_width=True)

st.divider()

# ---------------------------------------------------------------------------
# Determine which single term components 3-5 should drill into.
# These views require a specific (year, semester); if the user left the
# top "Term" filter on "All", default to the term with the most
# registrations for the selected year.
# ---------------------------------------------------------------------------
if semester_filter:
    detail_term = semester_filter
elif not per_term_df.empty:
    detail_term = per_term_df.sort_values("total_registrations", ascending=False).iloc[0]["semester"]
else:
    detail_term = q.TERMS[0]

if term == "All":
    st.caption(
        f"Term filter is set to **All** - the sections below show detail for "
        f"**{detail_term} {year}** (the busiest term). "
        f"Pick a specific term above to change this."
    )

# ---------------------------------------------------------------------------
# Component 3: Chart - instructor teaching load for the selected term
# ---------------------------------------------------------------------------
st.subheader(f"Instructor teaching load — {detail_term} {year}")

instructor_df = run_query(
    q.Q_INSTRUCTOR_LOAD,
    {"year": year, "semester": detail_term, "instructor_id": instructor_id},
)

inst_cols = st.columns(2)
inst_cols[0].plotly_chart(c.instructor_load_chart(instructor_df), use_container_width=True)
inst_cols[1].plotly_chart(c.instructor_fill_rate_chart(instructor_df), use_container_width=True)

with st.expander("Instructor detail table"):
    st.dataframe(instructor_df, use_container_width=True)

st.divider()

# ---------------------------------------------------------------------------
# Component 4: Chart/table - students graduating in the selected term
# ---------------------------------------------------------------------------
st.subheader(f"Students graduating — {detail_term} {year}")

grad_summary_df = run_query(q.Q_GRADUATION_SUMMARY, {"year": year, "semester": detail_term})
grad_major_df = run_query(
    q.Q_GRADUATION_BY_MAJOR,
    {"year": year, "semester": detail_term, "major": major_filter},
)

if grad_summary_df.empty:
    st.info("No graduation data for this term.")
else:
    g = grad_summary_df.iloc[0]
    grad_cols = st.columns(4)
    grad_cols[0].metric("Expected to graduate", f"{int(g['students_expected_to_graduate']):,}")
    grad_cols[1].metric("Graduated", f"{int(g['students_graduated']):,}")
    grad_cols[2].metric("Withdrawn", f"{int(g['students_withdrawn']):,}")
    grad_cols[3].metric("Graduation rate", f"{float(g['graduation_rate_pct']):.1f}%")

st.plotly_chart(c.graduation_by_major_chart(grad_major_df), use_container_width=True)

with st.expander("Graduation by major — table"):
    st.dataframe(grad_major_df, use_container_width=True)

st.divider()

# ---------------------------------------------------------------------------
# Component 5: Table/charts - registration issues in the selected term
# ---------------------------------------------------------------------------
st.subheader(f"Registration issues — {detail_term} {year}")

issues_type_df = run_query(q.Q_ISSUES_BY_TYPE, {"year": year, "semester": detail_term})
issues_admin_df = run_query(q.Q_ISSUES_BY_ADMIN, {"year": year, "semester": detail_term})
resolution_df = run_query(q.Q_AVG_RESOLUTION_TIME, {"year": year, "semester": detail_term})

issue_cols = st.columns(2)
issue_cols[0].plotly_chart(c.issues_by_type_chart(issues_type_df), use_container_width=True)
issue_cols[1].plotly_chart(c.issues_by_admin_chart(issues_admin_df), use_container_width=True)

if not resolution_df.empty and pd.notna(resolution_df.iloc[0]["avg_time_to_resolution_hours"]):
    r = resolution_df.iloc[0]
    res_cols = st.columns(3)
    res_cols[0].metric("Issues this term", f"{int(r['issue_count']):,}")
    res_cols[1].metric("Resolved / closed", f"{int(r['resolved_or_closed_count']):,}")
    res_cols[2].metric(
        "Avg resolution time",
        f"{float(r['avg_time_to_resolution_hours']):.1f} hrs "
        f"({float(r['avg_time_to_resolution_days']):.1f} days)",
    )
else:
    st.caption("No resolved or closed issues with a recorded resolution time this term.")

with st.expander("Issues by type — table"):
    st.dataframe(issues_type_df, use_container_width=True)
with st.expander("Issues by admin — table"):
    st.dataframe(issues_admin_df, use_container_width=True)

st.divider()

# ---------------------------------------------------------------------------
# AI assistant panel
# ---------------------------------------------------------------------------
st.subheader("💬 Ask the assistant")
st.caption(
    "Ask a natural-language question about registrations, instructor load, "
    "graduation, or registration issues. The assistant queries the same "
    "gold views shown above and explains what it finds."
)

if "assistant_history" not in st.session_state:
    st.session_state.assistant_history = []

for msg in st.session_state.assistant_history:
    with st.chat_message(msg["role"]):
        st.markdown(msg["content"])

question = st.chat_input("e.g. How many students graduated in Fall 2022?")
if question:
    st.session_state.assistant_history.append({"role": "user", "content": question})
    with st.chat_message("user"):
        st.markdown(question)

    with st.chat_message("assistant"):
        with st.spinner("Thinking..."):
            try:
                agent = build_agent()
                answer, tool_results = ask(
                    agent, question, st.session_state.assistant_history[:-1]
                )
            except Exception as exc:  # surface a friendly error in the UI
                answer = (
                    "Sorry, I couldn't reach the assistant model "
                    f"({exc.__class__.__name__}). Please try again or "
                    "contact an administrator if this persists."
                )
                tool_results = []

        st.markdown(answer)
        for tr in tool_results:
            with st.expander(f"Data used: {tr['tool']}({tr['args']})"):
                data = tr["data"]
                if isinstance(data, list) and data:
                    st.dataframe(pd.DataFrame(data), use_container_width=True)
                elif isinstance(data, list):
                    st.caption("No rows returned.")
                else:
                    st.write(data)

    st.session_state.assistant_history.append({"role": "assistant", "content": answer})
