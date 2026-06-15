# Databricks notebook source
# MAGIC %md
# MAGIC # 09 - Gold Layer
# MAGIC
# MAGIC Reads the cleaned `silver.*` Delta tables from `dbfs:/demo/university/silver/`
# MAGIC and builds analytics-ready `gold.*` Delta tables under
# MAGIC `dbfs:/demo/university/gold/`:
# MAGIC
# MAGIC | table | grain |
# MAGIC |---|---|
# MAGIC | `gold.registration_summary_by_term` | one row per `(year, semester, major)` |
# MAGIC | `gold.instructor_teaching_load` | one row per `(instructor_id, year, semester)` |
# MAGIC | `gold.student_graduation_outcomes` | one row per `(expected_grad_year, expected_grad_semester, major)` |
# MAGIC | `gold.registration_issue_summary` | one row per `(year, semester, issue_type, admin_id)` |
# MAGIC
# MAGIC Every table carries `major`/`department` plus a derived `college` dimension and,
# MAGIC where applicable, `year`/`semester` so the tables can be sliced the way a
# MAGIC dashboard typically would be (by term, by program, by college).
# MAGIC
# MAGIC All writes use `mode("overwrite")` (full-refresh, fine for a demo).

# COMMAND ----------

from pyspark.sql import DataFrame, functions as F

# ---------------------------------------------------------------------------
# Paths
# ---------------------------------------------------------------------------
SILVER_BASE_PATH = "dbfs:/demo/university/silver"
GOLD_BASE_PATH = "dbfs:/demo/university/gold"

# ---------------------------------------------------------------------------
# College dimension
# Silver tables only carry `major` (students) / `department` (instructors,
# classes). Gold groups those into a small set of "colleges" so dashboards can
# roll up further. This mapping covers every value in MAJORS / DEPARTMENTS
# from the bronze generator (15 departments + "Undeclared").
# ---------------------------------------------------------------------------
COLLEGE_MAP = {
    "Computer Science": "College of Engineering & Computer Science",
    "Mechanical Engineering": "College of Engineering & Computer Science",
    "Electrical Engineering": "College of Engineering & Computer Science",
    "Mathematics": "College of Science & Mathematics",
    "Physics": "College of Science & Mathematics",
    "Biology": "College of Science & Mathematics",
    "Chemistry": "College of Science & Mathematics",
    "Business Administration": "College of Business",
    "Economics": "College of Business",
    "Psychology": "College of Arts & Humanities",
    "English": "College of Arts & Humanities",
    "History": "College of Arts & Humanities",
    "Political Science": "College of Arts & Humanities",
    "Art & Design": "College of Arts & Humanities",
    "Music": "College of Arts & Humanities",
    "Undeclared": "University College",
}

# COMMAND ----------

# MAGIC %md
# MAGIC ## Shared helpers

# COMMAND ----------

def read_silver(table_name: str) -> DataFrame:
    """Read a cleaned silver Delta table."""
    return spark.read.format("delta").load(f"{SILVER_BASE_PATH}/{table_name}")


def write_gold(df: DataFrame, table_name: str) -> str:
    """Overwrite-write a gold (analytics) Delta table."""
    path = f"{GOLD_BASE_PATH}/{table_name}"
    df.write.format("delta").mode("overwrite").option("mergeSchema", "true").save(path)
    print(f"gold.{table_name:<28} {df.count():>8,} rows -> {path}")
    return path


def college_lookup_df() -> DataFrame:
    """Small broadcastable lookup DataFrame: major/department -> college."""
    return spark.createDataFrame(
        list(COLLEGE_MAP.items()), schema=["lookup_key", "college"]
    )


def with_college(df: DataFrame, key_col: str) -> DataFrame:
    """Join `df` to the college lookup on `key_col` (a major or department
    column), adding a `college` column. Unmapped values get college = NULL.
    """
    lookup = college_lookup_df()
    return (
        df.join(lookup, df[key_col] == lookup["lookup_key"], "left")
        .drop("lookup_key")
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. `gold.registration_summary_by_term`
# MAGIC
# MAGIC **Grain:** one row per `(year, semester, major)`.
# MAGIC Counts total registrations, distinct students/classes, and a breakdown of
# MAGIC registration status counts for that term/major.

# COMMAND ----------

def build_registration_summary_by_term(
    silver_registration: DataFrame,
    silver_students: DataFrame,
) -> DataFrame:
    # 1. Bring in each registration's student major (registration itself has
    #    no program/major - that lives on the student dimension).
    reg_with_major = silver_registration.join(
        silver_students.select("student_id", "major"),
        "student_id",
        "inner",  # registration FKs were already validated in silver
    )

    # 2. Add the college roll-up dimension based on major.
    reg_with_major = with_college(reg_with_major, "major")

    # 3. Aggregate to (year, semester, major, college):
    #    - total_registrations: every registration row
    #    - unique_students / unique_classes: distinct counts
    #    - one count column per registration status
    summary = (
        reg_with_major.groupBy("year", "semester", "major", "college")
        .agg(
            F.count("*").alias("total_registrations"),
            F.countDistinct("student_id").alias("unique_students"),
            F.countDistinct("class_id").alias("unique_classes"),
            F.sum(F.when(F.col("status") == "ENROLLED", 1).otherwise(0)).alias("enrolled_count"),
            F.sum(F.when(F.col("status") == "WAITLISTED", 1).otherwise(0)).alias("waitlisted_count"),
            F.sum(F.when(F.col("status") == "DROPPED", 1).otherwise(0)).alias("dropped_count"),
            F.sum(F.when(F.col("status") == "FAILED", 1).otherwise(0)).alias("failed_count"),
            F.sum(F.when(F.col("status") == "CANCELLED", 1).otherwise(0)).alias("cancelled_count"),
        )
    )

    # 4. Add a gold load timestamp for lineage.
    summary = summary.withColumn("_gold_loaded_at", F.current_timestamp())

    return summary.select(
        "year", "semester", "major", "college",
        "total_registrations", "unique_students", "unique_classes",
        "enrolled_count", "waitlisted_count", "dropped_count",
        "failed_count", "cancelled_count", "_gold_loaded_at",
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. `gold.instructor_teaching_load`
# MAGIC
# MAGIC **Grain:** one row per `(instructor_id, year, semester)`.
# MAGIC `average_fill_rate` is the mean of each class's `enrolled / capacity`
# MAGIC ratio for that instructor/term.

# COMMAND ----------

def build_instructor_teaching_load(
    silver_registration: DataFrame,
    silver_classes: DataFrame,
    silver_instructors: DataFrame,
) -> DataFrame:
    # 1. Per-class enrolled headcount: only ENROLLED registrations count as
    #    "seats filled" (waitlisted/dropped/failed/cancelled do not).
    enrolled_per_class = (
        silver_registration.filter(F.col("status") == "ENROLLED")
        .groupBy("class_id")
        .agg(F.count("*").alias("enrolled_students"))
    )

    # 2. Per-class registration counts of ALL statuses (useful context metric
    #    alongside enrolled_students).
    registrations_per_class = silver_registration.groupBy("class_id").agg(
        F.count("*").alias("total_registrations")
    )

    # 3. Join class metadata with the per-class metrics, defaulting missing
    #    counts to 0 (a class with zero registrations is still a real class).
    class_metrics = (
        silver_classes.select(
            "class_id", "instructor_id", "year", "semester", "capacity"
        )
        .join(enrolled_per_class, "class_id", "left")
        .join(registrations_per_class, "class_id", "left")
        .withColumn("enrolled_students", F.coalesce(F.col("enrolled_students"), F.lit(0)))
        .withColumn("total_registrations", F.coalesce(F.col("total_registrations"), F.lit(0)))
        # 4. Per-class fill rate = enrolled / capacity (capacity is always > 0
        #    after the silver DQ filters, so no divide-by-zero risk).
        .withColumn("fill_rate", F.col("enrolled_students") / F.col("capacity"))
    )

    # 5. Aggregate per-class metrics up to (instructor_id, year, semester).
    load_summary = class_metrics.groupBy("instructor_id", "year", "semester").agg(
        F.count("*").alias("number_of_classes"),
        F.sum("capacity").alias("total_capacity"),
        F.sum("enrolled_students").alias("total_enrolled_students"),
        F.sum("total_registrations").alias("total_registrations"),
        F.avg("fill_rate").alias("average_fill_rate"),
    )

    # 6. Attach instructor dimensions: name, department, title, college.
    instructor_dims = silver_instructors.select(
        "instructor_id",
        F.concat_ws(" ", "first_name", "last_name").alias("instructor_name"),
        "department",
        "title",
    )
    load_summary = load_summary.join(instructor_dims, "instructor_id", "left")
    load_summary = with_college(load_summary, "department")

    load_summary = load_summary.withColumn("_gold_loaded_at", F.current_timestamp())

    return load_summary.select(
        "instructor_id", "instructor_name", "department", "college", "title",
        "year", "semester",
        "number_of_classes", "total_capacity",
        "total_enrolled_students", "total_registrations",
        "average_fill_rate", "_gold_loaded_at",
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. `gold.student_graduation_outcomes`
# MAGIC
# MAGIC **Grain:** one row per `(expected_grad_year, expected_grad_semester, major)`.
# MAGIC
# MAGIC The bronze/silver data has no degree-conferral table, so "actually
# MAGIC graduated" is **simulated**: a student counts as having graduated in
# MAGIC their expected term if `silver.students.status == 'GRADUATED'`. In a real
# MAGIC warehouse this column would instead be driven by an actual conferral date.

# COMMAND ----------

def build_student_graduation_outcomes(silver_students: DataFrame) -> DataFrame:
    # 1. Split "Spring 2027" -> expected_grad_semester="Spring" (the
    #    expected_grad_year int column already exists in silver).
    df = silver_students.withColumn(
        "expected_grad_semester", F.split(F.col("expected_grad_term"), " ").getItem(0)
    )

    # 2. Drop rows where we couldn't parse a graduation term (defensive -
    #    shouldn't happen given the silver transform, but keeps gold robust).
    df = df.filter(
        F.col("expected_grad_year").isNotNull() & F.col("expected_grad_semester").isNotNull()
    )

    # 3. Add the college roll-up dimension based on major.
    df = with_college(df, "major")

    # 4. Aggregate to (expected_grad_year, expected_grad_semester, major, college):
    #    - students_expected_to_graduate: everyone whose program says they
    #      should graduate this term
    #    - students_actually_graduated: simulated flag, status == 'GRADUATED'
    #    - students_withdrawn / students_still_active: extra context on the
    #      rest of the cohort
    outcomes = df.groupBy(
        "expected_grad_year", "expected_grad_semester", "major", "college"
    ).agg(
        F.count("*").alias("students_expected_to_graduate"),
        F.sum(F.when(F.col("status") == "GRADUATED", 1).otherwise(0)).alias("students_actually_graduated"),
        F.sum(F.when(F.col("status") == "WITHDRAWN", 1).otherwise(0)).alias("students_withdrawn"),
        F.sum(F.when(F.col("status").isin("ACTIVE", "ON_LEAVE"), 1).otherwise(0)).alias("students_still_active"),
    )

    # 5. Derived graduation rate = actually_graduated / expected_to_graduate.
    outcomes = outcomes.withColumn(
        "graduation_rate",
        F.round(F.col("students_actually_graduated") / F.col("students_expected_to_graduate"), 4),
    )

    outcomes = outcomes.withColumn("_gold_loaded_at", F.current_timestamp())

    return outcomes.select(
        "expected_grad_year", "expected_grad_semester", "major", "college",
        "students_expected_to_graduate", "students_actually_graduated",
        "students_withdrawn", "students_still_active",
        "graduation_rate", "_gold_loaded_at",
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. `gold.registration_issue_summary`
# MAGIC
# MAGIC **Grain:** one row per `(year, semester, issue_type, admin_id)`.
# MAGIC `admin_id` may be `NULL` (issue not yet assigned to anyone) - that is a
# MAGIC valid group in this table, representing unassigned issues for that
# MAGIC term/type. `avg_time_to_resolution_hours` is computed only over issues
# MAGIC that have a `resolved_at` timestamp.

# COMMAND ----------

def build_registration_issue_summary(
    silver_registration_issues: DataFrame,
    silver_registration: DataFrame,
    silver_admins: DataFrame,
) -> DataFrame:
    # 1. Issues don't carry year/semester directly - pull them from the
    #    related registration record.
    issues_with_term = silver_registration_issues.join(
        silver_registration.select("registration_id", "year", "semester"),
        "registration_id",
        "inner",  # registration_id FK was already validated in silver
    )

    # 2. Time-to-resolution in hours, only defined when resolved_at is set.
    issues_with_term = issues_with_term.withColumn(
        "time_to_resolution_hours",
        F.when(
            F.col("resolved_at").isNotNull(),
            (F.col("resolved_at").cast("long") - F.col("created_at").cast("long")) / 3600.0,
        ),
    )

    # 3. Aggregate to (year, semester, issue_type, admin_id):
    #    - issue_count: total issues in this bucket
    #    - status breakdown counts
    #    - avg_time_to_resolution_hours over non-null resolution times
    summary = issues_with_term.groupBy("year", "semester", "issue_type", "admin_id").agg(
        F.count("*").alias("issue_count"),
        F.sum(F.when(F.col("status") == "OPEN", 1).otherwise(0)).alias("open_count"),
        F.sum(F.when(F.col("status") == "IN_PROGRESS", 1).otherwise(0)).alias("in_progress_count"),
        F.sum(F.when(F.col("status") == "RESOLVED", 1).otherwise(0)).alias("resolved_count"),
        F.sum(F.when(F.col("status") == "CLOSED", 1).otherwise(0)).alias("closed_count"),
        F.round(F.avg("time_to_resolution_hours"), 2).alias("avg_time_to_resolution_hours"),
    )

    # 4. Attach admin name/role dimensions (left join - admin_id may be NULL
    #    for unassigned issues, which simply yields NULL name/role).
    admin_dims = silver_admins.select(
        "admin_id",
        F.concat_ws(" ", "first_name", "last_name").alias("admin_name"),
        "role",
    )
    summary = summary.join(admin_dims, "admin_id", "left")

    summary = summary.withColumn("_gold_loaded_at", F.current_timestamp())

    return summary.select(
        "year", "semester", "issue_type", "admin_id", "admin_name", "role",
        "issue_count", "open_count", "in_progress_count",
        "resolved_count", "closed_count",
        "avg_time_to_resolution_hours", "_gold_loaded_at",
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Main - read silver, build gold, write

# COMMAND ----------

silver_students = read_silver("students")
silver_instructors = read_silver("instructors")
silver_classes = read_silver("classes")
silver_admins = read_silver("admins")
silver_registration = read_silver("registration")
silver_registration_issues = read_silver("registration_issues")

# COMMAND ----------

gold_registration_summary_by_term = build_registration_summary_by_term(
    silver_registration, silver_students
)
write_gold(gold_registration_summary_by_term, "registration_summary_by_term")

# COMMAND ----------

gold_instructor_teaching_load = build_instructor_teaching_load(
    silver_registration, silver_classes, silver_instructors
)
write_gold(gold_instructor_teaching_load, "instructor_teaching_load")

# COMMAND ----------

gold_student_graduation_outcomes = build_student_graduation_outcomes(silver_students)
write_gold(gold_student_graduation_outcomes, "student_graduation_outcomes")

# COMMAND ----------

gold_registration_issue_summary = build_registration_issue_summary(
    silver_registration_issues, silver_registration, silver_admins
)
write_gold(gold_registration_issue_summary, "registration_issue_summary")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify gold tables

# COMMAND ----------

for table in [
    "registration_summary_by_term",
    "instructor_teaching_load",
    "student_graduation_outcomes",
    "registration_issue_summary",
]:
    df = spark.read.format("delta").load(f"{GOLD_BASE_PATH}/{table}")
    print(f"gold.{table:<28} {df.count():>8,} rows")
    df.show(5, truncate=False)
