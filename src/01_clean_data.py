"""
PySpark data cleaning stage.

Reads data/raw/job_postings_raw.csv (messy, duplicate-laden, inconsistent
formatting -- see 00_generate_dataset.py for why) and produces a clean,
analysis-ready job postings table plus a skills bridge table.

Cleaning steps:
  1. Trim/normalize text columns, drop fully-empty garbage rows.
  2. Standardize city names (collapse aliases like "NYC" / "New York, NY").
  3. Standardize experience level into Entry / Mid / Senior / Lead.
  4. Standardize employment type and remote type casing.
  5. Parse messy salary strings into salary_min / salary_max / salary_avg (USD).
  6. Parse messy posted_date strings (3 different formats) into a real date.
  7. Extract skills mentioned in the free-text description using a skill
     dictionary, producing an array column and a long/bridge table
     (one row per job-skill pair) for easy Power BI aggregation.
  8. Drop exact and near-duplicate postings (same company, title, city,
     description and salary -- i.e. re-posts that differ only by date),
     keeping the earliest posting.

Run:
    python src/01_clean_data.py
Output:
    data/processed/jobs_clean.csv
    data/processed/job_skills.csv   -- bridge table (job_id, skill)
    data/processed/cleaning_report.csv  -- row counts before/after each step
"""

import re
from pathlib import Path

import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType
from pyspark.sql.window import Window

from spark_utils import get_spark, write_csv

ROOT = Path(__file__).resolve().parent.parent
RAW_PATH = ROOT / "data" / "raw" / "job_postings_raw.csv"
OUT_DIR = ROOT / "data" / "processed"

# ---------------------------------------------------------------------------
# Reference dictionaries (mirrors generator's vocab, but this step only
# relies on them to EXTRACT skills/cities -- it does not assume clean input)
# ---------------------------------------------------------------------------

CITY_ALIASES = {
    "new york": "New York", "nyc": "New York", "new york, ny": "New York",
    "san francisco": "San Francisco", "sf": "San Francisco", "san francisco, ca": "San Francisco",
    "austin": "Austin", "austin, tx": "Austin",
    "seattle": "Seattle", "seattle, wa": "Seattle",
    "chicago": "Chicago", "chicago, il": "Chicago",
    "boston": "Boston", "boston, ma": "Boston",
    "los angeles": "Los Angeles", "la": "Los Angeles", "los angeles, ca": "Los Angeles",
    "denver": "Denver", "denver, co": "Denver",
    "atlanta": "Atlanta", "atlanta, ga": "Atlanta",
    "remote": "Remote", "remote - us": "Remote",
    "toronto": "Toronto", "toronto, on": "Toronto",
    "london": "London", "london, uk": "London",
    "berlin": "Berlin", "berlin, de": "Berlin",
    "karachi": "Karachi", "karachi, pk": "Karachi",
    "lahore": "Lahore", "lahore, pk": "Lahore",
    "bangalore": "Bangalore", "bengaluru": "Bangalore",
}

EXPERIENCE_MAP = {
    "entry level": "Entry", "entry-level": "Entry", "junior": "Entry",
    "0-2 years": "Entry", "entry": "Entry",
    "mid level": "Mid", "mid-level": "Mid", "3-5 years": "Mid",
    "intermediate": "Mid", "mid": "Mid",
    "senior": "Senior", "senior-level": "Senior", "5+ years": "Senior",
    "sr.": "Senior", "senior level": "Senior",
    "lead": "Lead", "lead/principal": "Lead", "8+ years": "Lead", "staff/lead": "Lead",
}

SKILL_VOCAB = [
    "Python", "R", "SQL", "Java", "Scala", "JavaScript", "React", "Node.js",
    "Machine Learning", "Deep Learning", "TensorFlow", "PyTorch", "NLP",
    "Scikit-learn", "Pandas", "Statistics", "A/B Testing",
    "PySpark", "Spark", "Hadoop", "Kafka", "Airflow", "AWS", "Azure", "GCP",
    "ETL", "Snowflake", "dbt", "Excel", "Power BI", "Tableau",
    "Data Visualization", "DAX", "Google Analytics", "Docker", "Kubernetes",
    "REST APIs", "Microservices", "Git", "System Design", "Terraform",
    "CI/CD", "Linux", "Jenkins", "Ansible", "Monitoring", "Figma",
    "User Research", "Agile", "Wireframing", "Roadmapping",
    "Stakeholder Management", "SEO", "Content Strategy", "CRM", "Salesforce",
    "Email Marketing", "Social Media", "Negotiation", "Windows Server",
    "Networking", "Active Directory", "Troubleshooting", "ITIL",
    "Ticketing Systems",
]


def main():
    spark = get_spark("JobMarketAnalysis-DataCleaning")
    report = []

    df = spark.read.option("header", True).option("quote", '"').option("escape", '"').csv(str(RAW_PATH))
    report.append(("Raw rows loaded", df.count()))

    # --- 1. Trim text, drop garbage rows with no title/company/description ---
    for col in ["title", "company", "city", "description", "salary_raw",
                "experience_raw", "employment_type", "remote_type", "industry"]:
        df = df.withColumn(col, F.trim(F.col(col)))

    df = df.withColumn("job_id", F.col("job_id").cast(IntegerType()))
    df = df.filter(
        (F.col("title") != "") & F.col("title").isNotNull()
        & (F.col("description") != "") & F.col("description").isNotNull()
    )
    report.append(("After dropping empty/garbage rows", df.count()))

    # --- 2. Standardize city via alias map ---
    city_map_expr = F.create_map([F.lit(x) for pair in CITY_ALIASES.items() for x in pair])
    df = df.withColumn("city_key", F.lower(F.col("city")))
    df = df.withColumn(
        "city_clean",
        F.coalesce(city_map_expr[F.col("city_key")], F.col("city"))
    ).drop("city_key")

    # --- 3. Standardize experience level ---
    exp_map_expr = F.create_map([F.lit(x) for pair in EXPERIENCE_MAP.items() for x in pair])
    df = df.withColumn("exp_key", F.lower(F.col("experience_raw")))
    df = df.withColumn(
        "experience_level",
        F.coalesce(exp_map_expr[F.col("exp_key")], F.lit("Unknown"))
    ).drop("exp_key")

    # --- 4. Standardize employment type / remote type casing ---
    df = df.withColumn(
        "employment_type_clean",
        F.when(F.lower(F.col("employment_type")).contains("full"), "Full-time")
         .when(F.lower(F.col("employment_type")).contains("part"), "Part-time")
         .when(F.lower(F.col("employment_type")).contains("contract"), "Contract")
         .when(F.lower(F.col("employment_type")).contains("intern"), "Internship")
         .otherwise("Unknown")
    )
    df = df.withColumn(
        "remote_type_clean",
        F.when(F.lower(F.col("remote_type")).contains("remote"), "Remote")
         .when(F.lower(F.col("remote_type")).contains("hybrid"), "Hybrid")
         .when(F.lower(F.col("remote_type")).contains("onsite") | F.lower(F.col("remote_type")).contains("on-site"), "On-site")
         .otherwise("Unknown")
    )

    # --- 5. Parse salary strings ---
    # normalize "120K-150K" -> expand K to thousands; strip $ and commas; find two numbers
    salary_norm = F.regexp_replace(F.col("salary_raw"), r"[\$,]", "")

    # Pull the first and second numeric tokens, honoring a trailing K/k multiplier.
    first_num = F.regexp_extract(salary_norm, r"(\d+\.?\d*)\s*([Kk])?", 1)
    first_mult = F.regexp_extract(salary_norm, r"(\d+\.?\d*)\s*([Kk])?", 2)
    rest = F.regexp_replace(salary_norm, r"^\D*\d+\.?\d*\s*[Kk]?", "")
    second_num = F.regexp_extract(rest, r"(\d+\.?\d*)\s*([Kk])?", 1)
    second_mult = F.regexp_extract(rest, r"(\d+\.?\d*)\s*([Kk])?", 2)

    df = df.withColumn("_n1", F.when(first_num == "", None).otherwise(first_num.cast("double")))
    df = df.withColumn("_n1", F.when(first_mult != "", F.col("_n1") * 1000).otherwise(F.col("_n1")))
    df = df.withColumn("_n2", F.when(second_num == "", None).otherwise(second_num.cast("double")))
    df = df.withColumn("_n2", F.when(second_mult != "", F.col("_n2") * 1000).otherwise(F.col("_n2")))

    df = df.withColumn(
        "salary_min",
        F.when(F.col("_n1").isNull(), None)
         .when(F.col("_n2").isNull(), F.col("_n1"))
         .otherwise(F.least(F.col("_n1"), F.col("_n2")))
    )
    df = df.withColumn(
        "salary_max",
        F.when(F.col("_n1").isNull(), None)
         .when(F.col("_n2").isNull(), F.col("_n1"))
         .otherwise(F.greatest(F.col("_n1"), F.col("_n2")))
    )
    # discard unrealistic parses (e.g. picked up a stray single digit)
    df = df.withColumn(
        "salary_min", F.when(F.col("salary_min") < 15000, None).otherwise(F.col("salary_min"))
    )
    df = df.withColumn(
        "salary_max", F.when(F.col("salary_max") < 15000, None).otherwise(F.col("salary_max"))
    )
    df = df.withColumn(
        "salary_avg",
        F.when(F.col("salary_min").isNotNull() & F.col("salary_max").isNotNull(),
               (F.col("salary_min") + F.col("salary_max")) / 2.0)
         .otherwise(None)
    )
    df = df.drop("_n1", "_n2")

    # --- 6. Parse posted_date (multiple formats) ---
    df = df.withColumn(
        "posted_date",
        F.coalesce(
            F.to_date(F.col("posted_date_raw"), "yyyy-MM-dd"),
            F.to_date(F.col("posted_date_raw"), "MM/dd/yyyy"),
            F.to_date(F.col("posted_date_raw"), "dd-MM-yyyy"),
            F.to_date(F.col("posted_date_raw"), "MMMM d, yyyy"),
        )
    )
    df = df.withColumn("posted_month", F.date_format(F.col("posted_date"), "yyyy-MM"))

    # --- 7. Normalize title casing ---
    df = df.withColumn("title_clean", F.initcap(F.lower(F.trim(F.col("title")))))

    # --- 8. Drop exact + near duplicates (re-posts differing only by date), keep earliest ---
    exact_dupes_removed = df.dropDuplicates()
    report.append(("After removing exact duplicates", exact_dupes_removed.count()))

    w = (Window.partitionBy("company", "title_clean", "city_clean", "description", "salary_raw")
         .orderBy(F.col("posted_date").asc_nulls_last()))
    df = (exact_dupes_removed.withColumn("_rn", F.row_number().over(w))
          .filter(F.col("_rn") == 1).drop("_rn"))
    # a posting id must be unique for Power BI relationships
    df = df.dropDuplicates(["job_id"])
    report.append(("After removing near-duplicate re-posts", df.count()))

    jobs_clean = df.select(
        "job_id", F.col("title_clean").alias("title"), "company",
        F.col("city_clean").alias("city"), "industry",
        F.col("employment_type_clean").alias("employment_type"),
        F.col("remote_type_clean").alias("remote_type"),
        "experience_level", "company_size",
        "salary_min", "salary_max", "salary_avg",
        "posted_date", "posted_month", "description",
    )

    jobs_clean.cache()

    # --- Skill extraction: word-boundary regex match against description text ---
    # Plain substring matching would wrongly count "Java" inside "JavaScript",
    # or the single-letter skill "R" inside "Senior" -- so each skill is matched
    # as a whole word/phrase via \b...\b instead of a naive `contains`.
    skill_flags = [
        F.when(
            F.col("description").rlike(r"(?i)\b" + re.escape(skill) + r"\b"),
            F.lit(skill)
        ).otherwise(F.lit(None))
        for skill in SKILL_VOCAB
    ]
    jobs_with_flags = jobs_clean.select(
        "job_id", F.array(*skill_flags).alias("matched_skills")
    )
    job_skills = (
        jobs_with_flags
        .withColumn("skill", F.explode("matched_skills"))
        .filter(F.col("skill").isNotNull())
        .select("job_id", "skill")
        .distinct()
    )
    job_skills.cache()

    report.append(("Postings with a parsed salary", jobs_clean.filter(F.col("salary_avg").isNotNull()).count()))
    report.append(("Postings with a parsed date", jobs_clean.filter(F.col("posted_date").isNotNull()).count()))
    report.append(("Job-skill pairs extracted", job_skills.count()))

    print("\nCleaning report:")
    for step, n in report:
        print(f"  {step:<40} {n:>7,}")

    write_csv(jobs_clean.drop("description"), OUT_DIR / "jobs_clean.csv")
    write_csv(job_skills.orderBy("job_id", "skill"), OUT_DIR / "job_skills.csv")
    pd.DataFrame(report, columns=["step", "rows"]).to_csv(OUT_DIR / "cleaning_report.csv", index=False)

    print("Cleaning complete.")
    spark.stop()


if __name__ == "__main__":
    main()
