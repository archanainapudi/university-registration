# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Generate `classes`
# MAGIC
# MAGIC **Schema**
# MAGIC
# MAGIC | column | type | notes |
# MAGIC |---|---|---|
# MAGIC | class_id | string (PK) | `C000001` ... |
# MAGIC | course_code | string | e.g. `CS101` |
# MAGIC | course_name | string | |
# MAGIC | department | string | |
# MAGIC | credits | int | 1-4 |
# MAGIC | instructor_id | string (FK -> instructors) | |
# MAGIC | semester | string | `Fall`, `Spring`, `Summer` |
# MAGIC | year | int | |
# MAGIC | capacity | int | seats available |
# MAGIC | room | string | building + room number |
# MAGIC
# MAGIC ~2,000 classes spread across 8 semesters (2022-2025), weighted so Fall/Spring
# MAGIC terms offer more sections than Summer.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

# MAGIC %run ./02_generate_instructors

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType, IntegerType

N_CLASSES_TOTAL = 2000

# Allocate classes per semester proportional to its weight.
total_weight = sum(s["weight"] for s in SEMESTERS)
classes_per_semester = [
    int(round(N_CLASSES_TOTAL * s["weight"] / total_weight)) for s in SEMESTERS
]
print("Classes per semester:", list(zip([semester_label(s) for s in SEMESTERS], classes_per_semester)))

# Lookup: department -> list of instructor_ids in that department
instructors_by_dept = (
    instructors_pdf.groupby("department")["instructor_id"].apply(list).to_dict()
)

BUILDINGS = ["Founders Hall", "Science Center", "Engineering Bldg", "Liberal Arts Hall",
              "Business Annex", "Library Wing", "Performing Arts Center", "Innovation Lab"]

CAPACITIES = [20, 25, 30, 40, 60, 100, 150]
CAPACITY_WEIGHTS = [0.15, 0.20, 0.25, 0.20, 0.10, 0.07, 0.03]

# COMMAND ----------

rows = []
class_idx = 1

for sem in SEMESTERS:
    n = classes_per_semester[SEMESTERS.index(sem)]
    # Departments offering classes this term - sample with replacement, weighted like majors
    depts = np.random.choice(DEPARTMENTS, size=n, p=MAJOR_WEIGHTS[:-1] / MAJOR_WEIGHTS[:-1].sum())

    for dept in depts:
        level = np.random.choice([100, 200, 300, 400], p=[0.35, 0.30, 0.20, 0.15])
        course_num = level + np.random.randint(0, 50)
        course_code = f"{DEPT_ABBR[dept]}{course_num}"

        template = np.random.choice(COURSE_NAME_TEMPLATES)
        course_name = template.format(dept=dept)

        credits = int(np.random.choice([1, 2, 3, 4], p=[0.05, 0.10, 0.70, 0.15]))

        dept_instructors = instructors_by_dept.get(dept)
        if dept_instructors:
            instructor_id = np.random.choice(dept_instructors)
        else:
            instructor_id = np.random.choice(instructors_pdf["instructor_id"].values)

        cap_idx = np.random.choice(len(CAPACITIES), p=CAPACITY_WEIGHTS)
        capacity = CAPACITIES[cap_idx]

        room = f"{np.random.choice(BUILDINGS)} {np.random.randint(100, 400)}"

        rows.append({
            "class_id": f"C{class_idx:06d}",
            "course_code": course_code,
            "course_name": course_name,
            "department": dept,
            "credits": credits,
            "instructor_id": instructor_id,
            "semester": sem["semester"],
            "year": sem["year"],
            "capacity": int(capacity),
            "room": room,
        })
        class_idx += 1

classes_pdf = pd.DataFrame(rows)
display(classes_pdf.head())

# COMMAND ----------

classes_schema = StructType([
    StructField("class_id", StringType(), False),
    StructField("course_code", StringType(), True),
    StructField("course_name", StringType(), True),
    StructField("department", StringType(), True),
    StructField("credits", IntegerType(), True),
    StructField("instructor_id", StringType(), True),
    StructField("semester", StringType(), True),
    StructField("year", IntegerType(), True),
    StructField("capacity", IntegerType(), True),
    StructField("room", StringType(), True),
])

classes_df = spark.createDataFrame(classes_pdf, schema=classes_schema)
display(classes_df.groupBy("semester", "year").count().orderBy("year", "semester"))

# COMMAND ----------

write_bronze(classes_df, "classes")
