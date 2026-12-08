# Job Market Analysis Dashboard

Big Data Analytics course project.

1. Collect a job postings dataset and clean it with **PySpark**
2. Find top skills, cities and salary trends with **Spark SQL**
3. Cluster job titles with **K-Means** (Spark MLlib) and build a **Power BI** report

Everything runs natively on **Windows with Python**. No Linux, Hadoop or
cluster setup is needed; Spark runs in local mode.

---

## Quick start

```powershell
pip install -r requirements.txt
python run_pipeline.py
```

This takes about 2–3 minutes and fills `data/powerbi/` with the CSVs for the
report. Then build the report by following
[`docs/POWER_BI_GUIDE.md`](docs/POWER_BI_GUIDE.md).

### Java requirement (important)
Spark 3.5 needs **Java 17** (or 11). Java 24+ fails with
`UnsupportedOperationException: getSubject is not supported`. The project
looks for a portable JDK in `tools/jdk-17*/` and uses it automatically, so
your system Java is left untouched. If `tools/` is missing, download the
Windows x64 JDK 17 `.zip` from https://adoptium.net and extract it into
`tools/`.

> `tools/` is about 300 MB. Leave it out when you zip the project for
> submission.

---

## Pipeline

```
src/00_generate_dataset.py    -> data/raw/job_postings_raw.csv          (11,990 messy rows)
src/01_clean_data.py          -> data/processed/jobs_clean.csv           (11,000 clean postings)
                                 data/processed/job_skills.csv           (~50k job-skill pairs)
                                 data/processed/cleaning_report.csv
src/02_analysis_spark_sql.py  -> data/powerbi/*.csv                      (8 Spark SQL analyses)
src/03_clustering_kmeans.py   -> data/powerbi/job_clusters.csv, cluster_profile.csv,
                                 kmeans_k_selection.csv
```

### 0. Dataset (`00_generate_dataset.py`)
No dataset was provided, so a synthetic job board export is generated. It is
messy on purpose, so the cleaning step has real work to do:
- salaries in 6 formats (`"$80,000 - $100,000"`, `"80K-100K"`, `"Not Disclosed"`, …)
- cities spelled several ways (`NYC`, `New York, NY`, `new york`)
- 4 date formats, inconsistent casing, empty garbage rows
- ~5% exact duplicates and ~3% re-posts

It also contains realistic market patterns for the analysis to find. Pay
rises with experience and is higher in tech hubs. Salaries grow ~4%/year.
Data/AI roles gain share while IT support shrinks. Hiring is seasonal, and
some cities specialise in certain job families. All salaries are in USD.

### 1. Cleaning with PySpark (`01_clean_data.py`)
| Step | Rows |
|---|---|
| Raw rows loaded | 11,990 |
| After dropping empty/garbage rows | 11,880 |
| After removing exact duplicates | 11,330 |
| After removing near-duplicate re-posts | 11,000 |
| Postings with a parsed salary | ~9,500 |

- Maps city aliases to one name and experience text to Entry / Mid / Senior / Lead
- Parses salary strings into `salary_min` / `salary_max` / `salary_avg` with regex,
  including the `K` multiplier
- Parses dates in 4 formats into a real date and a `posted_month`
- **Extracts skills** from the description text using **word-boundary regex**,
  so "Java" is not counted inside "JavaScript" and "R" is not counted inside "Senior"
- Removes duplicates with a window function, keeping the earliest posting

### 2. Analysis with Spark SQL (`02_analysis_spark_sql.py`)
All queries are written in SQL (`spark.sql(...)`) against temp views, using
CTEs, joins and window functions:
- top skills overall, and the **top 10 skills per city** (`ROW_NUMBER() OVER (PARTITION BY city …)`)
- top cities by volume, average salary and % remote
- salary by city × experience level
- monthly salary and posting trend
- **skill salary premium**: average pay of jobs requiring a skill vs the market average
- remote vs hybrid vs on-site pay
- top hiring companies

### 3. K-Means clustering (`03_clustering_kmeans.py`)
- **Features:** TF-IDF over job-title words **plus each posting's extracted skills**
  (Tokenizer → StopWordsRemover → CountVectorizer → IDF). Titles alone were
  too weak a signal; adding skills groups related titles together.
- Seniority words (senior, junior, lead, …) are removed so clusters reflect
  *job function*, not level (level has its own column).
- **Cosine distance**, which suits sparse text vectors.
- **k chosen automatically** by silhouette score over k = 5…14. It picks
  **k = 8**, matching the 8 real job families.
- Each cluster is named after its most common title and lists its top skills:

| Cluster | Top skills |
|---|---|
| Software Engineer | Microservices, JavaScript, Git, REST APIs |
| Data Engineer | ETL, Hadoop, dbt, Kafka |
| Data Scientist | Machine Learning, TensorFlow, R, PyTorch |
| Data Analyst | Tableau, DAX, Power BI, Excel |
| DevOps Engineer | GCP, Ansible, CI/CD, Monitoring |
| Product Manager | Agile, Wireframing, User Research, Roadmapping |
| SEO Specialist | SEO, Email Marketing, Social Media, Content Strategy |
| Support Specialist | Troubleshooting, Networking, ITIL, Ticketing Systems |

### 4. Power BI report
[`docs/POWER_BI_GUIDE.md`](docs/POWER_BI_GUIDE.md) gives step-by-step
instructions: data loading, star-schema relationships, DAX measures, and 4
report pages (Market Overview, Skills Demand, Salary Trends, Job Clusters).
A matching colour theme is in `powerbi/job_market_theme.json`.

---

## Key findings
- **SQL** and **Python** are the most-demanded skills.
- ML/AI skills (TensorFlow, Pandas, Deep Learning, Scikit-learn) pay about
  **+20–25%** above the market average.
- Pay roughly **doubles from Entry (~$65K) to Lead (~$125K)**.
- San Francisco (~$123K), Seattle and New York pay the most. Bangalore,
  Karachi and Lahore have large job volumes but much lower USD salaries.
- From 2023 to 2024, postings grew ~10% and average salary rose ~7.5%. That
  is ~4% pay growth plus a shift toward well-paid Data Engineering/Science roles.

## Project structure
```
Job-Market-Analysis-Dashboard/
├── run_pipeline.py            runs all steps in order
├── requirements.txt
├── src/
│   ├── spark_utils.py         Spark session setup for Windows + CSV helpers
│   ├── 00_generate_dataset.py
│   ├── 01_clean_data.py
│   ├── 02_analysis_spark_sql.py
│   └── 03_clustering_kmeans.py
├── data/
│   ├── raw/                   messy input
│   ├── processed/             clean tables + cleaning report
│   └── powerbi/               final CSVs for Power BI
├── powerbi/job_market_theme.json
├── docs/POWER_BI_GUIDE.md
└── tools/                     portable JDK 17 (don't submit)
```

## Windows notes
- Output files are written via pandas (`toPandas().to_csv`) rather than
  Spark's own writers, which on Windows need Hadoop's `winutils.exe`. The
  result tables are small, so this costs nothing.
- `spark.createDataFrame()` from Python lists is avoided because it spawns
  Python worker processes, which crash with Python 3.12 on Windows.
