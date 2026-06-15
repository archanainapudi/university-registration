# Databricks notebook source
# MAGIC %md
# MAGIC # 00 - Configuration & Shared Helpers
# MAGIC
# MAGIC Shared constants, lookup tables, and helper functions used by every data-generation
# MAGIC notebook in this demo. Each generator notebook starts with:
# MAGIC ```python
# MAGIC %run ./00_config
# MAGIC ```
# MAGIC
# MAGIC All synthetic data is written as raw Delta tables under a **bronze** schema/path:
# MAGIC `dbfs:/demo/university/bronze/<table_name>`

# COMMAND ----------

import numpy as np
import pandas as pd
from datetime import timedelta

SEED = 42
np.random.seed(SEED)

# ---------------------------------------------------------------------------
# Bronze storage location
# ---------------------------------------------------------------------------
BRONZE_BASE_PATH = "dbfs:/demo/university/bronze"


def bronze_path(table_name: str) -> str:
    return f"{BRONZE_BASE_PATH}/{table_name}"


def write_bronze(df, table_name: str, mode: str = "overwrite"):
    """Write a Spark DataFrame as a Delta table under the bronze path."""
    path = bronze_path(table_name)
    (
        df.write.format("delta")
        .mode(mode)
        .option("overwriteSchema", "true")
        .save(path)
    )
    print(f"Wrote {df.count():,} rows to {path}")
    return path


# ---------------------------------------------------------------------------
# Academic calendar
# 8 semesters spanning ~3 academic years (Fall 2022 -> Spring 2025).
# `weight` drives how many classes/registrations are generated for that term:
# Fall and Spring carry a full course load, Summer is lighter.
# ---------------------------------------------------------------------------
SEMESTERS = [
    {"semester": "Fall",   "year": 2022, "weight": 1.00, "start": "2022-08-22"},
    {"semester": "Spring", "year": 2023, "weight": 0.90, "start": "2023-01-16"},
    {"semester": "Summer", "year": 2023, "weight": 0.35, "start": "2023-06-05"},
    {"semester": "Fall",   "year": 2023, "weight": 1.00, "start": "2023-08-21"},
    {"semester": "Spring", "year": 2024, "weight": 0.90, "start": "2024-01-15"},
    {"semester": "Summer", "year": 2024, "weight": 0.35, "start": "2024-06-03"},
    {"semester": "Fall",   "year": 2024, "weight": 1.00, "start": "2024-08-19"},
    {"semester": "Spring", "year": 2025, "weight": 0.90, "start": "2025-01-13"},
]


def semester_index(semester: str, year: int) -> int:
    for i, s in enumerate(SEMESTERS):
        if s["semester"] == semester and s["year"] == year:
            return i
    raise ValueError(f"Unknown semester {semester} {year}")


def semester_label(s: dict) -> str:
    return f"{s['semester']} {s['year']}"


# ---------------------------------------------------------------------------
# Departments / majors
# ---------------------------------------------------------------------------
DEPARTMENTS = [
    "Computer Science", "Mathematics", "Physics", "Biology", "Chemistry",
    "Economics", "Psychology", "English", "History", "Business Administration",
    "Mechanical Engineering", "Electrical Engineering", "Political Science",
    "Art & Design", "Music",
]

DEPT_ABBR = {
    "Computer Science": "CS", "Mathematics": "MATH", "Physics": "PHYS",
    "Biology": "BIO", "Chemistry": "CHEM", "Economics": "ECON",
    "Psychology": "PSYC", "English": "ENGL", "History": "HIST",
    "Business Administration": "BUSN", "Mechanical Engineering": "MENG",
    "Electrical Engineering": "EENG", "Political Science": "POLS",
    "Art & Design": "ART", "Music": "MUS",
}

# A handful of majors are slightly more popular than others - rough weighting.
MAJORS = DEPARTMENTS + ["Undeclared"]
MAJOR_WEIGHTS = np.array(
    [0.16, 0.07, 0.04, 0.07, 0.05, 0.08, 0.09, 0.05, 0.04, 0.12,
     0.06, 0.06, 0.04, 0.04, 0.03, 0.00]
)
# normalize and give "Undeclared" the remainder
MAJOR_WEIGHTS[-1] = max(0.0, 1.0 - MAJOR_WEIGHTS[:-1].sum())
MAJOR_WEIGHTS = MAJOR_WEIGHTS / MAJOR_WEIGHTS.sum()

COURSE_NAME_TEMPLATES = [
    "Introduction to {dept}",
    "Foundations of {dept}",
    "{dept} I",
    "{dept} II",
    "Intermediate {dept}",
    "Advanced {dept}",
    "{dept} Seminar",
    "{dept} Laboratory",
    "Topics in {dept}",
    "Special Studies in {dept}",
    "{dept} Capstone",
    "Research Methods in {dept}",
]

# ---------------------------------------------------------------------------
# Name pools (synthetic, no PII)
# ---------------------------------------------------------------------------
FIRST_NAMES = [
    "James", "Mary", "Robert", "Patricia", "John", "Jennifer", "Michael", "Linda",
    "David", "Elizabeth", "William", "Barbara", "Richard", "Susan", "Joseph", "Jessica",
    "Thomas", "Sarah", "Christopher", "Karen", "Charles", "Nancy", "Daniel", "Lisa",
    "Matthew", "Margaret", "Anthony", "Sandra", "Mark", "Ashley", "Donald", "Kimberly",
    "Steven", "Emily", "Paul", "Donna", "Andrew", "Michelle", "Joshua", "Carol",
    "Kenneth", "Amanda", "Kevin", "Melissa", "Brian", "Deborah", "George", "Stephanie",
    "Edward", "Rebecca", "Ronald", "Sharon", "Timothy", "Laura", "Jason", "Cynthia",
    "Jeffrey", "Kathleen", "Ryan", "Amy", "Jacob", "Shirley", "Gary", "Angela",
    "Nicholas", "Helen", "Eric", "Anna", "Jonathan", "Brenda", "Stephen", "Pamela",
    "Larry", "Nicole", "Justin", "Emma", "Scott", "Samantha", "Brandon", "Katherine",
    "Wei", "Mei", "Hiroshi", "Yuki", "Priya", "Arjun", "Fatima", "Ahmed",
    "Carlos", "Sofia", "Diego", "Valentina", "Olumide", "Chiamaka", "Liam", "Aisha",
]

LAST_NAMES = [
    "Smith", "Johnson", "Williams", "Brown", "Jones", "Garcia", "Miller", "Davis",
    "Rodriguez", "Martinez", "Hernandez", "Lopez", "Gonzalez", "Wilson", "Anderson",
    "Thomas", "Taylor", "Moore", "Jackson", "Martin", "Lee", "Perez", "Thompson",
    "White", "Harris", "Sanchez", "Clark", "Ramirez", "Lewis", "Robinson", "Walker",
    "Young", "Allen", "King", "Wright", "Scott", "Torres", "Nguyen", "Hill",
    "Flores", "Green", "Adams", "Nelson", "Baker", "Hall", "Rivera", "Campbell",
    "Mitchell", "Carter", "Roberts", "Gomez", "Phillips", "Evans", "Turner", "Diaz",
    "Parker", "Cruz", "Edwards", "Collins", "Reyes", "Stewart", "Morris", "Morales",
    "Murphy", "Cook", "Rogers", "Gutierrez", "Ortiz", "Morgan", "Cooper", "Peterson",
    "Bailey", "Reed", "Kelly", "Howard", "Ramos", "Kim", "Cox", "Ward",
    "Patel", "Shah", "Khan", "Singh", "Chen", "Wang", "Zhang", "Tanaka",
    "Okafor", "Mensah", "Silva", "Costa", "Andersson", "Muller", "Dubois", "Rossi",
]


def random_names(n: int):
    first = np.random.choice(FIRST_NAMES, size=n)
    last = np.random.choice(LAST_NAMES, size=n)
    return first, last


def make_email(first: str, last: str, uid: int, domain: str = "university.edu") -> str:
    return f"{first.lower()}.{last.lower()}{uid}@{domain}"


def random_dates_before(anchor_date: str, max_days_before: int, n: int):
    """n random dates within `max_days_before` days before `anchor_date`."""
    anchor = pd.Timestamp(anchor_date)
    offsets = np.random.randint(1, max_days_before + 1, size=n)
    return [anchor - timedelta(days=int(d)) for d in offsets]


def random_dates_after(anchor_dates, min_days: int, max_days: int):
    """For each timestamp in anchor_dates, a random later timestamp."""
    out = []
    for a in anchor_dates:
        d = np.random.randint(min_days, max_days + 1)
        out.append(pd.Timestamp(a) + timedelta(days=int(d)))
    return out


print("Config loaded. Bronze base path:", BRONZE_BASE_PATH)
print("Semesters:", [semester_label(s) for s in SEMESTERS])
