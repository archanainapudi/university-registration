# Databricks notebook source
# MAGIC %md
# MAGIC # 05 - Generate `registration`
# MAGIC
# MAGIC **Schema**
# MAGIC
# MAGIC | column | type | notes |
# MAGIC |---|---|---|
# MAGIC | registration_id | string (PK) | `R00000001` ... |
# MAGIC | student_id | string (FK -> students) | |
# MAGIC | class_id | string (FK -> classes) | |
# MAGIC | semester | string | |
# MAGIC | year | int | |
# MAGIC | status | string | `ENROLLED`, `WAITLISTED`, `DROPPED`, `FAILED`, `CANCELLED` |
# MAGIC | created_at | timestamp | when the registration was submitted |
# MAGIC
# MAGIC **Realistic distributions**
# MAGIC - Each active student registers for ~3-5 classes per Fall/Spring term, fewer in Summer
# MAGIC   (driven by each semester's `weight` in `00_config`), producing more registrations
# MAGIC   in Fall/Spring than Summer.
# MAGIC - A small fraction of students skip a term entirely (gap semester).
# MAGIC - Registration `status` is weighted so most registrations succeed (`ENROLLED`), with
# MAGIC   smaller shares `WAITLISTED`, `DROPPED`, `FAILED` (failed registration attempts -
# MAGIC   e.g. capacity/prerequisite issues), and `CANCELLED`.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

# MAGIC %run ./01_generate_students

# COMMAND ----------

# MAGIC %run ./03_generate_classes

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType

STATUS_VALUES = ["ENROLLED", "WAITLISTED", "DROPPED", "FAILED", "CANCELLED"]
STATUS_WEIGHTS = [0.78, 0.06, 0.08, 0.05, 0.03]

GAP_SEMESTER_PROB = 0.05  # chance a student skips an otherwise-active term

# Map an enrollment year to the index of the semester where the student's
# registration history in this dataset begins.
FALL_INDEX_BY_YEAR = {2022: 0, 2023: 3, 2024: 6}


def start_semester_index(enrollment_year: int) -> int:
    if enrollment_year <= 2022:
        return 0
    if enrollment_year in FALL_INDEX_BY_YEAR:
        return FALL_INDEX_BY_YEAR[enrollment_year]
    return 7  # 2025 -> Spring 2025 (last semester in window)


# COMMAND ----------

# Pre-index classes by (semester, year) for fast sampling
classes_by_semester = {
    (sem["semester"], sem["year"]): classes_pdf.loc[
        (classes_pdf["semester"] == sem["semester"]) & (classes_pdf["year"] == sem["year"]),
        "class_id",
    ].values
    for sem in SEMESTERS
}

rows = []
reg_idx = 1

for _, student in students_pdf.iterrows():
    start_idx = start_semester_index(int(student["enrollment_year"]))
    remaining = len(SEMESTERS) - start_idx

    if student["status"] in ("GRADUATED", "WITHDRAWN"):
        # Stopped registering at some point before the end of the window.
        num_active = int(np.random.randint(1, max(remaining, 1) + 1))
        num_active = min(num_active, max(remaining - 1, 1))
    else:
        # ACTIVE / ON_LEAVE - registers through most of the remaining window.
        num_active = remaining

    end_idx = min(start_idx + max(num_active, 1), len(SEMESTERS))

    for sem_idx in range(start_idx, end_idx):
        sem = SEMESTERS[sem_idx]

        # Gap semester (e.g. ON_LEAVE student, or a normal break)
        if np.random.random() < GAP_SEMESTER_PROB:
            continue

        # Number of classes this term scales with the semester's weight,
        # so Summer terms have noticeably fewer registrations than Fall/Spring.
        lam = 4.2 * sem["weight"]
        n_classes = int(np.clip(np.random.poisson(lam), 1, 6))

        available = classes_by_semester[(sem["semester"], sem["year"])]
        if len(available) == 0:
            continue
        n_pick = min(n_classes, len(available))
        chosen_classes = np.random.choice(available, size=n_pick, replace=False)

        created_dates = random_dates_before(sem["start"], 45, n_pick)
        statuses = np.random.choice(STATUS_VALUES, size=n_pick, p=STATUS_WEIGHTS)

        for class_id, status, created in zip(chosen_classes, statuses, created_dates):
            rows.append({
                "registration_id": f"R{reg_idx:08d}",
                "student_id": student["student_id"],
                "class_id": class_id,
                "semester": sem["semester"],
                "year": sem["year"],
                "status": status,
                "created_at": created,
            })
            reg_idx += 1

registrations_pdf = pd.DataFrame(rows)
print(f"Generated {len(registrations_pdf):,} registrations")
display(registrations_pdf.head())

# COMMAND ----------

display(
    registrations_pdf.groupby(["semester", "year"]).size().reset_index(name="count")
)

# COMMAND ----------

display(registrations_pdf["status"].value_counts(normalize=True))

# COMMAND ----------

registrations_schema = StructType([
    StructField("registration_id", StringType(), False),
    StructField("student_id", StringType(), True),
    StructField("class_id", StringType(), True),
    StructField("semester", StringType(), True),
    StructField("year", IntegerType(), True),
    StructField("status", StringType(), True),
    StructField("created_at", TimestampType(), True),
])

registrations_df = spark.createDataFrame(registrations_pdf, schema=registrations_schema)

# COMMAND ----------

write_bronze(registrations_df, "registration")
