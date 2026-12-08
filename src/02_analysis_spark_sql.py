"""
Spark SQL analysis stage.

Reads the cleaned tables produced by 01_clean_data.py and runs the core
course-required analyses (top skills, top cities, salary trends) plus a
handful of extra cuts that make the eventual Power BI report worth building:
remote-vs-onsite pay gap, experience-level pay progression, and top hiring
companies. Every query is written in Spark SQL (not the DataFrame API) to
satisfy the "Spark SQL" requirement explicitly.

Run:
    python src/02_analysis_spark_sql.py
Output (all under data/powerbi/, ready to load straight into Power BI):
    top_skills_overall.csv
    top_skills_by_city.csv
    top_cities.csv
    salary_by_experience.csv
    salary_trend_monthly.csv
    skill_salary_premium.csv
    remote_vs_onsite_salary.csv
    top_companies.csv
    jobs_fact.csv, job_skills.csv   (copies of the cleaned tables for the data model)
"""

from pathlib import Path

from spark_utils import get_spark, read_csv, write_csv

ROOT = Path(__file__).resolve().parent.parent
PROCESSED = ROOT / "data" / "processed"
OUT_DIR = ROOT / "data" / "powerbi"


def save_csv(df, name):
    write_csv(df, OUT_DIR / f"{name}.csv")


def main():
    spark = get_spark("JobMarketAnalysis-SparkSQL")

    jobs = read_csv(spark, PROCESSED / "jobs_clean.csv")
    job_skills = read_csv(spark, PROCESSED / "job_skills.csv")
    jobs.createOrReplaceTempView("jobs")
    job_skills.createOrReplaceTempView("job_skills")

    print("Running Spark SQL analyses...")

    # 1. Top skills overall
    top_skills_overall = spark.sql("""
        SELECT skill, COUNT(*) AS postings
        FROM job_skills
        GROUP BY skill
        ORDER BY postings DESC
    """)
    save_csv(top_skills_overall, "top_skills_overall")

    # 2. Top skills by city (top 10 skills per city, by postings)
    top_skills_by_city = spark.sql("""
        WITH ranked AS (
            SELECT j.city, s.skill, COUNT(*) AS postings,
                   ROW_NUMBER() OVER (PARTITION BY j.city ORDER BY COUNT(*) DESC) AS rnk
            FROM job_skills s
            JOIN jobs j ON j.job_id = s.job_id
            WHERE j.city IS NOT NULL
            GROUP BY j.city, s.skill
        )
        SELECT city, skill, postings
        FROM ranked
        WHERE rnk <= 10
        ORDER BY city, postings DESC
    """)
    save_csv(top_skills_by_city, "top_skills_by_city")

    # 3. Top cities by job volume and average salary
    top_cities = spark.sql("""
        SELECT city,
               COUNT(*) AS total_postings,
               ROUND(AVG(salary_avg), 0) AS avg_salary,
               ROUND(AVG(CASE WHEN remote_type = 'Remote' THEN 1.0 ELSE 0.0 END) * 100, 1) AS pct_remote
        FROM jobs
        WHERE city IS NOT NULL
        GROUP BY city
        ORDER BY total_postings DESC
    """)
    save_csv(top_cities, "top_cities")

    # 4. Salary by city and experience level
    salary_by_city = spark.sql("""
        SELECT city, experience_level,
               COUNT(*) AS postings,
               ROUND(AVG(salary_avg), 0) AS avg_salary,
               ROUND(MIN(salary_min), 0) AS min_salary,
               ROUND(MAX(salary_max), 0) AS max_salary
        FROM jobs
        WHERE city IS NOT NULL AND salary_avg IS NOT NULL
        GROUP BY city, experience_level
        ORDER BY city, experience_level
    """)
    save_csv(salary_by_city, "salary_by_experience")

    # 5. Salary trend by month
    salary_trend_monthly = spark.sql("""
        SELECT posted_month,
               COUNT(*) AS postings,
               ROUND(AVG(salary_avg), 0) AS avg_salary
        FROM jobs
        WHERE posted_month IS NOT NULL AND salary_avg IS NOT NULL
        GROUP BY posted_month
        ORDER BY posted_month
    """)
    save_csv(salary_trend_monthly, "salary_trend_monthly")

    # 5b. Skill salary premium: avg pay of postings requiring a skill vs. the market average
    skill_salary_premium = spark.sql("""
        WITH market AS (SELECT AVG(salary_avg) AS market_avg FROM jobs WHERE salary_avg IS NOT NULL)
        SELECT s.skill,
               COUNT(*) AS postings,
               ROUND(AVG(j.salary_avg), 0) AS avg_salary,
               ROUND(AVG(j.salary_avg) - MAX(m.market_avg), 0) AS premium_vs_market,
               ROUND((AVG(j.salary_avg) / MAX(m.market_avg) - 1) * 100, 1) AS premium_pct
        FROM job_skills s
        JOIN jobs j ON j.job_id = s.job_id
        CROSS JOIN market m
        WHERE j.salary_avg IS NOT NULL
        GROUP BY s.skill
        HAVING COUNT(*) >= 50
        ORDER BY avg_salary DESC
    """)
    save_csv(skill_salary_premium, "skill_salary_premium")

    # 6. Remote vs hybrid vs on-site pay comparison
    remote_vs_onsite = spark.sql("""
        SELECT remote_type,
               COUNT(*) AS postings,
               ROUND(AVG(salary_avg), 0) AS avg_salary
        FROM jobs
        WHERE salary_avg IS NOT NULL AND remote_type != 'Unknown'
        GROUP BY remote_type
        ORDER BY avg_salary DESC
    """)
    save_csv(remote_vs_onsite, "remote_vs_onsite_salary")

    # 7. Top hiring companies
    top_companies = spark.sql("""
        SELECT company,
               COUNT(*) AS total_postings,
               ROUND(AVG(salary_avg), 0) AS avg_salary,
               COUNT(DISTINCT city) AS cities_hiring_in
        FROM jobs
        GROUP BY company
        ORDER BY total_postings DESC
    """)
    save_csv(top_companies, "top_companies")

    # job-level tables for the Power BI data model (fact + skills bridge)
    save_csv(spark.sql("SELECT * FROM jobs"), "jobs_fact")
    save_csv(spark.sql("SELECT * FROM job_skills"), "job_skills")

    print("Spark SQL analysis complete. CSVs written to data/powerbi/")
    spark.stop()


if __name__ == "__main__":
    main()
