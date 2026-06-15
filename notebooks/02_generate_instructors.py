# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Generate `instructors`
# MAGIC
# MAGIC **Schema**
# MAGIC
# MAGIC | column | type | notes |
# MAGIC |---|---|---|
# MAGIC | instructor_id | string (PK) | `I00001` ... |
# MAGIC | first_name | string | |
# MAGIC | last_name | string | |
# MAGIC | email | string | |
# MAGIC | department | string | one of `DEPARTMENTS` |
# MAGIC | title | string | `Professor`, `Associate Professor`, etc. |
# MAGIC | hire_year | int | |
# MAGIC | status | string | `ACTIVE`, `EMERITUS`, `ON_LEAVE` |
# MAGIC
# MAGIC ~300 instructors, roughly evenly spread across departments.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType, IntegerType

N_INSTRUCTORS = 300

TITLES = ["Professor", "Associate Professor", "Assistant Professor", "Lecturer", "Adjunct Professor"]
TITLE_WEIGHTS = [0.20, 0.25, 0.25, 0.15, 0.15]

# COMMAND ----------

first_names, last_names = random_names(N_INSTRUCTORS)
instructor_ids = [f"I{idx:05d}" for idx in range(1, N_INSTRUCTORS + 1)]

# Spread instructors across departments with slightly more weight on larger departments
dept_weights = MAJOR_WEIGHTS[:-1] / MAJOR_WEIGHTS[:-1].sum()  # exclude "Undeclared"
departments = np.random.choice(DEPARTMENTS, size=N_INSTRUCTORS, p=dept_weights)

titles = np.random.choice(TITLES, size=N_INSTRUCTORS, p=TITLE_WEIGHTS)
hire_years = np.random.randint(1988, 2025, size=N_INSTRUCTORS)

status = np.where(
    hire_years < 1995,
    np.random.choice(["EMERITUS", "ACTIVE"], size=N_INSTRUCTORS, p=[0.6, 0.4]),
    np.random.choice(["ACTIVE", "ON_LEAVE"], size=N_INSTRUCTORS, p=[0.95, 0.05]),
)

emails = [
    make_email(f, l, idx, domain="university.edu")
    for f, l, idx in zip(first_names, last_names, range(1, N_INSTRUCTORS + 1))
]

instructors_pdf = pd.DataFrame({
    "instructor_id": instructor_ids,
    "first_name": first_names,
    "last_name": last_names,
    "email": emails,
    "department": departments,
    "title": titles,
    "hire_year": hire_years.astype(int),
    "status": status,
})

display(instructors_pdf.head())

# COMMAND ----------

instructors_schema = StructType([
    StructField("instructor_id", StringType(), False),
    StructField("first_name", StringType(), True),
    StructField("last_name", StringType(), True),
    StructField("email", StringType(), True),
    StructField("department", StringType(), True),
    StructField("title", StringType(), True),
    StructField("hire_year", IntegerType(), True),
    StructField("status", StringType(), True),
])

instructors_df = spark.createDataFrame(instructors_pdf, schema=instructors_schema)
display(instructors_df.groupBy("department").count().orderBy("department"))

# COMMAND ----------

write_bronze(instructors_df, "instructors")
