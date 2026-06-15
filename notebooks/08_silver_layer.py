# Databricks notebook source
# MAGIC %md
# MAGIC # 08 - Silver Layer
# MAGIC
# MAGIC Reads the raw `bronze.*` Delta tables written to `dbfs:/demo/university/bronze/`
# MAGIC and produces cleaned, conformed `silver.*` Delta tables under
# MAGIC `dbfs:/demo/university/silver/`.
# MAGIC
# MAGIC For each table this notebook:
# MAGIC 1. Standardizes column names to `snake_case`.
# MAGIC 2. Casts columns to proper types (ints, timestamps).
# MAGIC 3. Applies basic data-quality filters (null PKs, impossible years/semesters/status values).
# MAGIC 4. For `registration` (and `registration_issues`), validates foreign keys and
# MAGIC    routes invalid rows to a `_quarantine` area instead of silently dropping them.
# MAGIC
# MAGIC All silver writes use `mode("overwrite")` with `mergeSchema=true` (full-refresh
# MAGIC pattern - re-running this notebook rebuilds the silver layer from bronze).

# COMMAND ----------

from pyspark.sql import DataFrame, functions as F

# ---------------------------------------------------------------------------
# Paths
# ---------------------------------------------------------------------------
BRONZE_BASE_PATH = "dbfs:/demo/university/bronze"
SILVER_BASE_PATH = "dbfs:/demo/university/silver"
QUARANTINE_BASE_PATH = f"{SILVER_BASE_PATH}/_quarantine"

# ---------------------------------------------------------------------------
# Data-quality reference values
# ---------------------------------------------------------------------------
MIN_YEAR = 2015
MAX_YEAR = 2035

VALID_SEMESTERS = ["Fall", "Spring", "Summer"]
VALID_STUDENT_STATUSES = ["ACTIVE", "GRADUATED", "WITHDRAWN", "ON_LEAVE"]
VALID_INSTRUCTOR_STATUSES = ["ACTIVE", "EMERITUS", "ON_LEAVE"]
VALID_REGISTRATION_STATUSES = ["ENROLLED", "WAITLISTED", "DROPPED", "FAILED", "CANCELLED"]
VALID_ISSUE_STATUSES = ["OPEN", "IN_PROGRESS", "RESOLVED", "CLOSED"]

# COMMAND ----------

# MAGIC %md
# MAGIC ## Shared helpers

# COMMAND ----------

def standardize_column_names(df: DataFrame) -> DataFrame:
    """Rename every column to snake_case (lowercase, non-alphanumerics -> '_')."""
    for old_name in df.columns:
        new_name = (
            old_name.strip()
            .lower()
            .replace(" ", "_")
            .replace("-", "_")
        )
        # collapse repeated underscores and strip leading/trailing ones
        while "__" in new_name:
            new_name = new_name.replace("__", "_")
        new_name = new_name.strip("_")
        if new_name != old_name:
            df = df.withColumnRenamed(old_name, new_name)
    return df


def read_bronze(table_name: str) -> DataFrame:
    """Read a raw bronze Delta table."""
    return spark.read.format("delta").load(f"{BRONZE_BASE_PATH}/{table_name}")


def write_silver(df: DataFrame, table_name: str) -> str:
    """Overwrite-write a cleaned DataFrame as a silver Delta table.

    `mergeSchema` is enabled so that adding/changing derived columns in this
    notebook doesn't require manually migrating the target table.
    """
    path = f"{SILVER_BASE_PATH}/{table_name}"
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("mergeSchema", "true")
        .save(path)
    )
    print(f"silver.{table_name:<22} {df.count():>8,} rows -> {path}")
    return path


def write_quarantine(df: DataFrame, table_name: str) -> str:
    """Write rows that failed validation (e.g. bad FKs) for later inspection."""
    path = f"{QUARANTINE_BASE_PATH}/{table_name}"
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("mergeSchema", "true")
        .save(path)
    )
    print(f"quarantine.{table_name:<18} {df.count():>8,} rows -> {path}")
    return path

# COMMAND ----------

# MAGIC %md
# MAGIC ## `silver.students`

# COMMAND ----------

def transform_students(bronze_df: DataFrame) -> DataFrame:
    df = standardize_column_names(bronze_df)

    # 1. Drop rows with a null primary key.
    df = df.filter(F.col("student_id").isNotNull())

    # 2. De-duplicate on the primary key, keeping a single row per student.
    df = df.dropDuplicates(["student_id"])

    # 3. Trim / normalize text columns.
    df = (
        df.withColumn("student_id", F.trim(F.col("student_id")))
        .withColumn("first_name", F.trim(F.col("first_name")))
        .withColumn("last_name", F.trim(F.col("last_name")))
        .withColumn("email", F.lower(F.trim(F.col("email"))))
        .withColumn("major", F.trim(F.col("major")))
    )

    # 4. Cast to proper types: enrollment_year -> int, created_at -> timestamp.
    df = df.withColumn("enrollment_year", F.col("enrollment_year").cast("int"))
    df = df.withColumn("created_at", F.col("created_at").cast("timestamp"))

    # 5. Standardize status casing and drop rows with an unrecognized status.
    df = df.withColumn("status", F.upper(F.trim(F.col("status"))))
    df = df.filter(F.col("status").isin(*VALID_STUDENT_STATUSES))

    # 6. Data-quality filter: enrollment_year must fall in a plausible range.
    df = df.filter(
        F.col("enrollment_year").isNotNull()
        & F.col("enrollment_year").between(MIN_YEAR, MAX_YEAR)
    )

    # 7. Derive expected_grad_year (int) from a "Spring 2027"-style string.
    df = df.withColumn(
        "expected_grad_year",
        F.regexp_extract(F.col("expected_grad_term"), r"(\d{4})", 1).cast("int"),
    )

    # 8. Record when this row was processed into silver.
    df = df.withColumn("_silver_loaded_at", F.current_timestamp())

    return df.select(
        "student_id", "first_name", "last_name", "email", "major",
        "enrollment_year", "expected_grad_term", "expected_grad_year",
        "status", "created_at", "_silver_loaded_at",
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## `silver.instructors`

# COMMAND ----------

def transform_instructors(bronze_df: DataFrame) -> DataFrame:
    df = standardize_column_names(bronze_df)

    # 1. Drop rows with a null primary key.
    df = df.filter(F.col("instructor_id").isNotNull())

    # 2. De-duplicate on the primary key.
    df = df.dropDuplicates(["instructor_id"])

    # 3. Trim / normalize text columns.
    df = (
        df.withColumn("instructor_id", F.trim(F.col("instructor_id")))
        .withColumn("first_name", F.trim(F.col("first_name")))
        .withColumn("last_name", F.trim(F.col("last_name")))
        .withColumn("email", F.lower(F.trim(F.col("email"))))
        .withColumn("department", F.trim(F.col("department")))
        .withColumn("title", F.trim(F.col("title")))
    )

    # 4. Cast hire_year to int.
    df = df.withColumn("hire_year", F.col("hire_year").cast("int"))

    # 5. Standardize status casing and drop unrecognized statuses.
    df = df.withColumn("status", F.upper(F.trim(F.col("status"))))
    df = df.filter(F.col("status").isin(*VALID_INSTRUCTOR_STATUSES))

    # 6. Data-quality filter: hire_year must be plausible.
    df = df.filter(
        F.col("hire_year").isNotNull()
        & F.col("hire_year").between(MIN_YEAR, MAX_YEAR)
    )

    # 7. Record silver load time.
    df = df.withColumn("_silver_loaded_at", F.current_timestamp())

    return df.select(
        "instructor_id", "first_name", "last_name", "email",
        "department", "title", "hire_year", "status", "_silver_loaded_at",
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## `silver.classes`

# COMMAND ----------

def transform_classes(bronze_df: DataFrame) -> DataFrame:
    df = standardize_column_names(bronze_df)

    # 1. Drop rows with a null primary key or missing instructor reference.
    df = df.filter(F.col("class_id").isNotNull() & F.col("instructor_id").isNotNull())

    # 2. De-duplicate on the primary key.
    df = df.dropDuplicates(["class_id"])

    # 3. Trim / normalize text columns; uppercase course codes.
    df = (
        df.withColumn("class_id", F.trim(F.col("class_id")))
        .withColumn("course_code", F.upper(F.trim(F.col("course_code"))))
        .withColumn("course_name", F.trim(F.col("course_name")))
        .withColumn("department", F.trim(F.col("department")))
        .withColumn("instructor_id", F.trim(F.col("instructor_id")))
        .withColumn("room", F.trim(F.col("room")))
    )

    # 4. Cast numeric columns and standardize the semester label (Title Case).
    df = (
        df.withColumn("semester", F.initcap(F.trim(F.col("semester"))))
        .withColumn("year", F.col("year").cast("int"))
        .withColumn("credits", F.col("credits").cast("int"))
        .withColumn("capacity", F.col("capacity").cast("int"))
    )

    # 5. Data-quality filters: valid semester name, plausible year,
    #    and positive credits/capacity (filters out "impossible" classes).
    df = df.filter(
        F.col("semester").isin(*VALID_SEMESTERS)
        & F.col("year").between(MIN_YEAR, MAX_YEAR)
        & (F.col("credits") > 0)
        & (F.col("capacity") > 0)
    )

    # 6. Record silver load time.
    df = df.withColumn("_silver_loaded_at", F.current_timestamp())

    return df.select(
        "class_id", "course_code", "course_name", "department", "credits",
        "instructor_id", "semester", "year", "capacity", "room", "_silver_loaded_at",
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## `silver.admins`

# COMMAND ----------

def transform_admins(bronze_df: DataFrame) -> DataFrame:
    df = standardize_column_names(bronze_df)

    # 1. Drop rows with a null primary key.
    df = df.filter(F.col("admin_id").isNotNull())

    # 2. De-duplicate on the primary key.
    df = df.dropDuplicates(["admin_id"])

    # 3. Trim / normalize text columns. `department` stays nullable (not every
    #    admin role - e.g. IT_SUPPORT - belongs to a department).
    df = (
        df.withColumn("admin_id", F.trim(F.col("admin_id")))
        .withColumn("first_name", F.trim(F.col("first_name")))
        .withColumn("last_name", F.trim(F.col("last_name")))
        .withColumn("email", F.lower(F.trim(F.col("email"))))
        .withColumn("role", F.upper(F.trim(F.col("role"))))
        .withColumn("department", F.trim(F.col("department")))
    )

    # 4. Cast hire_year to int and filter to a plausible range.
    df = df.withColumn("hire_year", F.col("hire_year").cast("int"))
    df = df.filter(
        F.col("hire_year").isNotNull()
        & F.col("hire_year").between(MIN_YEAR, MAX_YEAR)
    )

    # 5. Record silver load time.
    df = df.withColumn("_silver_loaded_at", F.current_timestamp())

    return df.select(
        "admin_id", "first_name", "last_name", "email",
        "role", "department", "hire_year", "_silver_loaded_at",
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## `silver.registration`
# MAGIC
# MAGIC In addition to the standard cleanup, every row must reference a `student_id`
# MAGIC that exists in `silver.students` and a `class_id` that exists in
# MAGIC `silver.classes`. Rows that fail either check are routed to
# MAGIC `silver/_quarantine/registration` along with an `_fk_error` reason instead
# MAGIC of being silently dropped.

# COMMAND ----------

def transform_registration(
    bronze_df: DataFrame,
    silver_students_df: DataFrame,
    silver_classes_df: DataFrame,
):
    df = standardize_column_names(bronze_df)

    # 1. Drop rows missing the primary key or either foreign key column.
    df = df.filter(
        F.col("registration_id").isNotNull()
        & F.col("student_id").isNotNull()
        & F.col("class_id").isNotNull()
    )

    # 2. De-duplicate on the primary key.
    df = df.dropDuplicates(["registration_id"])

    # 3. Trim text columns, standardize semester/status casing, cast types.
    df = (
        df.withColumn("registration_id", F.trim(F.col("registration_id")))
        .withColumn("student_id", F.trim(F.col("student_id")))
        .withColumn("class_id", F.trim(F.col("class_id")))
        .withColumn("semester", F.initcap(F.trim(F.col("semester"))))
        .withColumn("year", F.col("year").cast("int"))
        .withColumn("status", F.upper(F.trim(F.col("status"))))
        .withColumn("created_at", F.col("created_at").cast("timestamp"))
    )

    # 4. Data-quality filters: drop registrations with an impossible
    #    semester/year combination or an unrecognized status.
    df = df.filter(
        F.col("semester").isin(*VALID_SEMESTERS)
        & F.col("year").between(MIN_YEAR, MAX_YEAR)
        & F.col("status").isin(*VALID_REGISTRATION_STATUSES)
        & F.col("created_at").isNotNull()
    )

    # 5. Foreign-key validation: flag whether student_id / class_id exist in
    #    the already-cleaned silver dimension tables.
    valid_student_ids = (
        silver_students_df.select("student_id").distinct()
        .withColumn("_student_ok", F.lit(True))
    )
    valid_class_ids = (
        silver_classes_df.select("class_id").distinct()
        .withColumn("_class_ok", F.lit(True))
    )

    df = (
        df.join(valid_student_ids, "student_id", "left")
        .join(valid_class_ids, "class_id", "left")
        .withColumn("_student_ok", F.coalesce(F.col("_student_ok"), F.lit(False)))
        .withColumn("_class_ok", F.coalesce(F.col("_class_ok"), F.lit(False)))
    )

    # 6. Split into valid rows (both FKs resolve) and invalid rows (quarantine).
    valid_df = (
        df.filter(F.col("_student_ok") & F.col("_class_ok"))
        .drop("_student_ok", "_class_ok")
        .withColumn("_silver_loaded_at", F.current_timestamp())
        .select(
            "registration_id", "student_id", "class_id", "semester", "year",
            "status", "created_at", "_silver_loaded_at",
        )
    )

    invalid_df = (
        df.filter(~(F.col("_student_ok") & F.col("_class_ok")))
        .withColumn(
            "_fk_error",
            F.when(~F.col("_student_ok") & ~F.col("_class_ok"), F.lit("invalid student_id and class_id"))
            .when(~F.col("_student_ok"), F.lit("invalid student_id"))
            .otherwise(F.lit("invalid class_id")),
        )
        .drop("_student_ok", "_class_ok")
        .withColumn("_silver_loaded_at", F.current_timestamp())
    )

    return valid_df, invalid_df

# COMMAND ----------

# MAGIC %md
# MAGIC ## `silver.registration_issues`
# MAGIC
# MAGIC `registration_id` is a hard foreign key into `silver.registration` - rows that
# MAGIC don't resolve are quarantined. `admin_id` is a nullable / soft reference into
# MAGIC `silver.admins`: if it's populated but doesn't match a known admin, the value
# MAGIC is nulled out (and counted) rather than dropping the whole issue row.

# COMMAND ----------

def transform_registration_issues(
    bronze_df: DataFrame,
    silver_registration_df: DataFrame,
    silver_admins_df: DataFrame,
):
    df = standardize_column_names(bronze_df)

    # 1. Drop rows missing the primary key or the registration_id FK.
    df = df.filter(F.col("issue_id").isNotNull() & F.col("registration_id").isNotNull())

    # 2. De-duplicate on the primary key.
    df = df.dropDuplicates(["issue_id"])

    # 3. Trim text columns, standardize casing, cast timestamps.
    df = (
        df.withColumn("issue_id", F.trim(F.col("issue_id")))
        .withColumn("registration_id", F.trim(F.col("registration_id")))
        .withColumn("issue_type", F.upper(F.trim(F.col("issue_type"))))
        .withColumn("status", F.upper(F.trim(F.col("status"))))
        .withColumn("admin_id", F.trim(F.col("admin_id")))
        .withColumn("created_at", F.col("created_at").cast("timestamp"))
        .withColumn("resolved_at", F.col("resolved_at").cast("timestamp"))
    )

    # 4. Data-quality filters: unrecognized status or missing created_at.
    df = df.filter(
        F.col("status").isin(*VALID_ISSUE_STATUSES)
        & F.col("created_at").isNotNull()
    )

    # 5. Hard FK check against silver.registration.
    valid_reg_ids = (
        silver_registration_df.select("registration_id").distinct()
        .withColumn("_reg_ok", F.lit(True))
    )
    df = df.join(valid_reg_ids, "registration_id", "left")
    df = df.withColumn("_reg_ok", F.coalesce(F.col("_reg_ok"), F.lit(False)))

    invalid_df = (
        df.filter(~F.col("_reg_ok"))
        .withColumn("_fk_error", F.lit("invalid registration_id"))
        .drop("_reg_ok")
        .withColumn("_silver_loaded_at", F.current_timestamp())
    )

    valid_df = df.filter(F.col("_reg_ok")).drop("_reg_ok")

    # 6. Soft FK check against silver.admins - null out (don't drop) any
    #    admin_id that doesn't resolve, and log how many were affected.
    valid_admin_ids = (
        silver_admins_df.select("admin_id").distinct()
        .withColumn("_admin_ok", F.lit(True))
    )
    valid_df = valid_df.join(valid_admin_ids, "admin_id", "left")

    bad_admin_count = valid_df.filter(
        F.col("admin_id").isNotNull() & F.col("_admin_ok").isNull()
    ).count()
    if bad_admin_count:
        print(
            f"[silver.registration_issues] nulling out {bad_admin_count:,} "
            f"row(s) with an admin_id not found in silver.admins"
        )

    valid_df = (
        valid_df.withColumn(
            "admin_id",
            F.when(F.col("_admin_ok").isNotNull(), F.col("admin_id")).otherwise(F.lit(None)),
        )
        .drop("_admin_ok")
        .withColumn("_silver_loaded_at", F.current_timestamp())
        .select(
            "issue_id", "registration_id", "issue_type", "created_at",
            "resolved_at", "admin_id", "status", "_silver_loaded_at",
        )
    )

    return valid_df, invalid_df

# COMMAND ----------

# MAGIC %md
# MAGIC ## Main - run all transforms and write the silver layer
# MAGIC
# MAGIC Dimension tables (`students`, `instructors`, `classes`, `admins`) are
# MAGIC transformed first since `registration` and `registration_issues` depend on
# MAGIC their cleaned versions for FK validation.

# COMMAND ----------

# --- Dimension tables -------------------------------------------------------
silver_students = transform_students(read_bronze("students"))
write_silver(silver_students, "students")

silver_instructors = transform_instructors(read_bronze("instructors"))
write_silver(silver_instructors, "instructors")

silver_classes = transform_classes(read_bronze("classes"))
write_silver(silver_classes, "classes")

silver_admins = transform_admins(read_bronze("admins"))
write_silver(silver_admins, "admins")

# COMMAND ----------

# --- registration (depends on silver_students, silver_classes) -------------
silver_registration, invalid_registration = transform_registration(
    read_bronze("registration"), silver_students, silver_classes
)
write_silver(silver_registration, "registration")
write_quarantine(invalid_registration, "registration")

# COMMAND ----------

# --- registration_issues (depends on silver_registration, silver_admins) ---
silver_registration_issues, invalid_registration_issues = transform_registration_issues(
    read_bronze("registration_issues"), silver_registration, silver_admins
)
write_silver(silver_registration_issues, "registration_issues")
write_quarantine(invalid_registration_issues, "registration_issues")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify silver tables

# COMMAND ----------

for table in ["students", "instructors", "classes", "admins", "registration", "registration_issues"]:
    df = spark.read.format("delta").load(f"{SILVER_BASE_PATH}/{table}")
    print(f"silver.{table:<22} {df.count():>8,} rows")

for table in ["registration", "registration_issues"]:
    path = f"{QUARANTINE_BASE_PATH}/{table}"
    df = spark.read.format("delta").load(path)
    print(f"quarantine.{table:<18} {df.count():>8,} rows")
