# Databricks notebook source
# MAGIC %md
# MAGIC # 04 - Generate `admins`
# MAGIC
# MAGIC **Schema**
# MAGIC
# MAGIC | column | type | notes |
# MAGIC |---|---|---|
# MAGIC | admin_id | string (PK) | `A001` ... |
# MAGIC | first_name | string | |
# MAGIC | last_name | string | |
# MAGIC | email | string | |
# MAGIC | role | string | `REGISTRAR`, `ACADEMIC_ADVISOR`, `IT_SUPPORT`, `DEPARTMENT_ADMIN`, `FINANCIAL_AID` |
# MAGIC | department | string | nullable - only set for `DEPARTMENT_ADMIN` / `ACADEMIC_ADVISOR` |
# MAGIC | hire_year | int | |
# MAGIC
# MAGIC A small admin/registrar staff (~40 people) who resolve registration issues.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType, IntegerType

N_ADMINS = 40

ROLES = ["REGISTRAR", "ACADEMIC_ADVISOR", "IT_SUPPORT", "DEPARTMENT_ADMIN", "FINANCIAL_AID"]
ROLE_WEIGHTS = [0.20, 0.30, 0.15, 0.25, 0.10]

# COMMAND ----------

first_names, last_names = random_names(N_ADMINS)
admin_ids = [f"A{idx:03d}" for idx in range(1, N_ADMINS + 1)]

roles = np.random.choice(ROLES, size=N_ADMINS, p=ROLE_WEIGHTS)

departments = []
for role in roles:
    if role in ("DEPARTMENT_ADMIN", "ACADEMIC_ADVISOR"):
        departments.append(np.random.choice(DEPARTMENTS))
    else:
        departments.append(None)

hire_years = np.random.randint(2000, 2025, size=N_ADMINS)

emails = [
    make_email(f, l, idx, domain="university.edu")
    for f, l, idx in zip(first_names, last_names, range(1, N_ADMINS + 1))
]

admins_pdf = pd.DataFrame({
    "admin_id": admin_ids,
    "first_name": first_names,
    "last_name": last_names,
    "email": emails,
    "role": roles,
    "department": departments,
    "hire_year": hire_years.astype(int),
})

display(admins_pdf.head())

# COMMAND ----------

admins_schema = StructType([
    StructField("admin_id", StringType(), False),
    StructField("first_name", StringType(), True),
    StructField("last_name", StringType(), True),
    StructField("email", StringType(), True),
    StructField("role", StringType(), True),
    StructField("department", StringType(), True),
    StructField("hire_year", IntegerType(), True),
])

admins_df = spark.createDataFrame(admins_pdf, schema=admins_schema)
display(admins_df.groupBy("role").count())

# COMMAND ----------

write_bronze(admins_df, "admins")
