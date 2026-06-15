# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Generate `students`
# MAGIC
# MAGIC **Schema**
# MAGIC
# MAGIC | column | type | notes |
# MAGIC |---|---|---|
# MAGIC | student_id | string (PK) | `S000001` ... |
# MAGIC | first_name | string | |
# MAGIC | last_name | string | |
# MAGIC | email | string | |
# MAGIC | major | string | one of `MAJORS` |
# MAGIC | enrollment_year | int | year student first enrolled |
# MAGIC | expected_grad_term | string | e.g. `Spring 2027` |
# MAGIC | status | string | `ACTIVE`, `GRADUATED`, `WITHDRAWN`, `ON_LEAVE` |
# MAGIC | created_at | timestamp | record creation / enrollment date |
# MAGIC
# MAGIC ~5,000 students for a medium-sized university.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, TimestampType
)

N_STUDENTS = 5000

# Enrollment years: most students enrolled in the last few years (still active),
# a smaller tail enrolled earlier (likely graduated or withdrawn by now).
ENROLLMENT_YEARS = [2019, 2020, 2021, 2022, 2023, 2024, 2025]
ENROLLMENT_YEAR_WEIGHTS = np.array([0.06, 0.08, 0.12, 0.16, 0.20, 0.22, 0.16])
ENROLLMENT_YEAR_WEIGHTS = ENROLLMENT_YEAR_WEIGHTS / ENROLLMENT_YEAR_WEIGHTS.sum()

# COMMAND ----------

first_names, last_names = random_names(N_STUDENTS)
student_ids = [f"S{idx:06d}" for idx in range(1, N_STUDENTS + 1)]

enrollment_years = np.random.choice(
    ENROLLMENT_YEARS, size=N_STUDENTS, p=ENROLLMENT_YEAR_WEIGHTS
)

majors = np.random.choice(MAJORS, size=N_STUDENTS, p=MAJOR_WEIGHTS)

# Typical undergrad program length 4 years, with some variation (3-6 years).
program_length = np.random.choice([3, 4, 4, 4, 5, 6], size=N_STUDENTS)
grad_years = enrollment_years + program_length
grad_terms = np.random.choice(["Spring", "Fall"], size=N_STUDENTS, p=[0.65, 0.35])
expected_grad_term = [f"{t} {y}" for t, y in zip(grad_terms, grad_years)]

# Status: students who enrolled long enough ago have likely graduated or withdrawn.
CURRENT_YEAR = 2026
status = []
for ey, gy in zip(enrollment_years, grad_years):
    if gy <= CURRENT_YEAR - 1:
        # past expected grad date -> mostly graduated, some withdrew earlier
        status.append(np.random.choice(
            ["GRADUATED", "WITHDRAWN"], p=[0.85, 0.15]
        ))
    else:
        status.append(np.random.choice(
            ["ACTIVE", "ON_LEAVE", "WITHDRAWN"], p=[0.90, 0.05, 0.05]
        ))

emails = [
    make_email(f, l, sid_num)
    for f, l, sid_num in zip(first_names, last_names, range(1, N_STUDENTS + 1))
]

# created_at: enrollment date, around August 1st of enrollment year.
created_at = [
    pd.Timestamp(f"{y}-08-01") + timedelta(days=int(d))
    for y, d in zip(enrollment_years, np.random.randint(-10, 11, size=N_STUDENTS))
]

students_pdf = pd.DataFrame({
    "student_id": student_ids,
    "first_name": first_names,
    "last_name": last_names,
    "email": emails,
    "major": majors,
    "enrollment_year": enrollment_years.astype(int),
    "expected_grad_term": expected_grad_term,
    "status": status,
    "created_at": created_at,
})

display(students_pdf.head())

# COMMAND ----------

students_schema = StructType([
    StructField("student_id", StringType(), False),
    StructField("first_name", StringType(), True),
    StructField("last_name", StringType(), True),
    StructField("email", StringType(), True),
    StructField("major", StringType(), True),
    StructField("enrollment_year", IntegerType(), True),
    StructField("expected_grad_term", StringType(), True),
    StructField("status", StringType(), True),
    StructField("created_at", TimestampType(), True),
])

students_df = spark.createDataFrame(students_pdf, schema=students_schema)
display(students_df.groupBy("status").count())

# COMMAND ----------

write_bronze(students_df, "students")
