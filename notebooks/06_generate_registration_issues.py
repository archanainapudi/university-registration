# Databricks notebook source
# MAGIC %md
# MAGIC # 06 - Generate `registration_issues`
# MAGIC
# MAGIC **Schema**
# MAGIC
# MAGIC | column | type | notes |
# MAGIC |---|---|---|
# MAGIC | issue_id | string (PK) | `ISS0000001` ... |
# MAGIC | registration_id | string (FK -> registration) | |
# MAGIC | issue_type | string | e.g. `CAPACITY_EXCEEDED`, `PREREQUISITE_NOT_MET` |
# MAGIC | created_at | timestamp | when the issue was logged |
# MAGIC | resolved_at | timestamp, nullable | set when `status` is `RESOLVED`/`CLOSED` |
# MAGIC | admin_id | string (FK -> admins), nullable | assigned admin, null while `OPEN` |
# MAGIC | status | string | `OPEN`, `IN_PROGRESS`, `RESOLVED`, `CLOSED` |
# MAGIC
# MAGIC **Realistic distribution**
# MAGIC - Only a subset of registrations generate an issue. The probability depends on the
# MAGIC   registration's `status` - `FAILED`/`CANCELLED`/`WAITLISTED` registrations are far
# MAGIC   more likely to have a logged issue than a normal `ENROLLED` registration.
# MAGIC - Most issues end up `RESOLVED`/`CLOSED`, with a smaller share still `OPEN` or
# MAGIC   `IN_PROGRESS`.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

# MAGIC %run ./04_generate_admins

# COMMAND ----------

# MAGIC %run ./05_generate_registrations

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType, TimestampType

ISSUE_TYPES = [
    "DUPLICATE_REGISTRATION",
    "CAPACITY_EXCEEDED",
    "PREREQUISITE_NOT_MET",
    "SCHEDULE_CONFLICT",
    "PAYMENT_HOLD",
    "FINANCIAL_AID_HOLD",
    "ADVISOR_APPROVAL_PENDING",
    "SYSTEM_ERROR",
    "GRADE_DISPUTE",
]
ISSUE_TYPE_WEIGHTS = [0.12, 0.18, 0.15, 0.12, 0.12, 0.10, 0.10, 0.11, 0.00]
ISSUE_TYPE_WEIGHTS[-1] = max(0.0, 1.0 - sum(ISSUE_TYPE_WEIGHTS[:-1]))

ISSUE_STATUS_VALUES = ["OPEN", "IN_PROGRESS", "RESOLVED", "CLOSED"]
ISSUE_STATUS_WEIGHTS = [0.15, 0.10, 0.55, 0.20]

# Probability a registration generates an issue, based on its own status.
ISSUE_PROB_BY_REG_STATUS = {
    "ENROLLED": 0.015,
    "WAITLISTED": 0.30,
    "DROPPED": 0.18,
    "FAILED": 0.55,
    "CANCELLED": 0.35,
}

# COMMAND ----------

np.random.seed(SEED + 1)  # vary from registration-generation draws

reg_pdf = registrations_pdf.copy()
issue_prob = reg_pdf["status"].map(ISSUE_PROB_BY_REG_STATUS).values
has_issue = np.random.random(len(reg_pdf)) < issue_prob

issues_source = reg_pdf.loc[has_issue, ["registration_id", "status", "created_at"]].reset_index(drop=True)
n_issues = len(issues_source)
print(f"Generating {n_issues:,} registration issues "
      f"({n_issues / len(reg_pdf):.1%} of all registrations)")

# COMMAND ----------

issue_types = np.random.choice(ISSUE_TYPES, size=n_issues, p=ISSUE_TYPE_WEIGHTS)
issue_status = np.random.choice(ISSUE_STATUS_VALUES, size=n_issues, p=ISSUE_STATUS_WEIGHTS)

# Issue created shortly after the registration itself (0-10 days later)
issue_created_at = random_dates_after(issues_source["created_at"].values, 0, 10)

resolved_at = []
admin_ids = []
admin_pool = admins_pdf["admin_id"].values

for status, created in zip(issue_status, issue_created_at):
    if status in ("RESOLVED", "CLOSED"):
        resolved_at.append(random_dates_after([created], 1, 30)[0])
        admin_ids.append(np.random.choice(admin_pool))
    elif status == "IN_PROGRESS":
        resolved_at.append(None)
        admin_ids.append(np.random.choice(admin_pool))
    else:  # OPEN - not yet picked up
        resolved_at.append(None)
        admin_ids.append(None)

issues_pdf = pd.DataFrame({
    "issue_id": [f"ISS{idx:07d}" for idx in range(1, n_issues + 1)],
    "registration_id": issues_source["registration_id"].values,
    "issue_type": issue_types,
    "created_at": issue_created_at,
    "resolved_at": resolved_at,
    "admin_id": admin_ids,
    "status": issue_status,
})

display(issues_pdf.head())

# COMMAND ----------

display(issues_pdf["issue_type"].value_counts(normalize=True))
display(issues_pdf["status"].value_counts(normalize=True))

# COMMAND ----------

issues_schema = StructType([
    StructField("issue_id", StringType(), False),
    StructField("registration_id", StringType(), True),
    StructField("issue_type", StringType(), True),
    StructField("created_at", TimestampType(), True),
    StructField("resolved_at", TimestampType(), True),
    StructField("admin_id", StringType(), True),
    StructField("status", StringType(), True),
])

issues_df = spark.createDataFrame(issues_pdf, schema=issues_schema)

# COMMAND ----------

write_bronze(issues_df, "registration_issues")
