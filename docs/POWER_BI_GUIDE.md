# Power BI Report — Build Guide

Power BI Desktop is a GUI tool and can't be scripted from Python, so the
pipeline prepares everything the report needs (clean CSVs + a colour theme)
and you put the `.pbix` together in Power BI Desktop by following this guide.
It takes roughly 45–60 minutes.

Install Power BI Desktop for free from the Microsoft Store if you don't have it.

---

## Step 1 — Load the data

**Home → Get Data → Text/CSV**, then load each file in `data/powerbi/`:

| File | Rows | What it is |
|---|---|---|
| `jobs_fact.csv` | 11,000 | **Fact table** — one row per clean job posting |
| `job_skills.csv` | ~50,000 | Bridge table — one row per (job, skill) |
| `job_clusters.csv` | 11,000 | K-Means cluster assigned to each job |
| `cluster_profile.csv` | 8 | One row per cluster: label, top skills, size, avg salary |
| `kmeans_k_selection.csv` | 8 | Silhouette score for each k tried |
| `top_skills_overall.csv` | 65 | Spark SQL: skill demand |
| `top_skills_by_city.csv` | 160 | Spark SQL: top 10 skills per city |
| `top_cities.csv` | 16 | Spark SQL: postings, avg salary, % remote per city |
| `salary_by_experience.csv` | 64 | Spark SQL: salary by city × experience level |
| `salary_trend_monthly.csv` | 24 | Spark SQL: postings + avg salary per month |
| `skill_salary_premium.csv` | 65 | Spark SQL: avg salary per skill vs market average |
| `remote_vs_onsite_salary.csv` | 3 | Spark SQL: pay by work arrangement |
| `top_companies.csv` | 20 | Spark SQL: top hiring companies |

In the load dialog click **Load** (types are detected automatically).
Then, in **Data view**, check:
- `jobs_fact[posted_date]` and `posted_month` are type **Date**
  (`posted_month` is the first day of each month — ideal for time axes).
- Salary columns are **Decimal number**, formatted as **Currency**, 0 decimals.

**Apply the theme:** View → Themes → Browse for themes →
`powerbi/job_market_theme.json`.

## Step 2 — Relationships (Model view)

Drag between columns to create:

| From | To | Cardinality | Cross-filter |
|---|---|---|---|
| `job_skills[job_id]` | `jobs_fact[job_id]` | Many-to-one | **Both** |
| `job_clusters[job_id]` | `jobs_fact[job_id]` | One-to-one | Both |
| `job_clusters[cluster_id]` | `cluster_profile[cluster_id]` | Many-to-one | Single |

Leave the pre-aggregated Spark SQL tables (`top_*`, `salary_*`,
`skill_salary_premium`, `remote_vs_onsite_salary`) **unconnected**. They're
already grouped by Spark and feed their own charts directly. This keeps the
model simple and shows off the Spark SQL output.

The "Both" direction on `job_skills` means a **skill slicer filters the job
postings**: pick "Python" and every jobs-based visual shows Python jobs only.

## Step 3 — DAX measures

Select `jobs_fact` → **New measure**, one at a time:

```DAX
Total Postings = COUNTROWS(jobs_fact)

Avg Salary = AVERAGE(jobs_fact[salary_avg])

Median Salary = MEDIAN(jobs_fact[salary_avg])

Salary Disclosed % =
    DIVIDE(COUNT(jobs_fact[salary_avg]), [Total Postings])

Remote % =
    DIVIDE(CALCULATE([Total Postings], jobs_fact[remote_type] = "Remote"), [Total Postings])

Companies Hiring = DISTINCTCOUNT(jobs_fact[company])

Postings YoY % =
    VAR cur  = CALCULATE([Total Postings], YEAR(jobs_fact[posted_date]) = 2024)
    VAR prev = CALCULATE([Total Postings], YEAR(jobs_fact[posted_date]) = 2023)
    RETURN DIVIDE(cur - prev, prev)

Salary Growth YoY % =
    VAR cur  = CALCULATE([Avg Salary], YEAR(jobs_fact[posted_date]) = 2024)
    VAR prev = CALCULATE([Avg Salary], YEAR(jobs_fact[posted_date]) = 2023)
    RETURN DIVIDE(cur - prev, prev)

Cluster Share % =
    DIVIDE([Total Postings], CALCULATE([Total Postings], ALL(job_clusters[cluster_label])))
```

Format the `%` measures as Percentage (1 decimal) and the salary measures as
Currency (0 decimals).

## Step 4 — Report pages

Use a 16:9 canvas. Put a title text box at the top of each page, and add a
slicer panel on the left of pages 1–3 with `jobs_fact[city]`,
`jobs_fact[experience_level]` and `jobs_fact[remote_type]` (sync slicers via
View → Sync slicers).

### Page 1 — Market Overview
- **5 cards:** Total Postings · Avg Salary · Remote % · Companies Hiring ·
  Postings YoY %
- **Map** (or filled bar if maps are disabled): `top_cities[city]` as
  Location, `total_postings` as Bubble size. Tooltip: `avg_salary`, `pct_remote`.
- **Clustered bar:** `top_cities` — city vs `total_postings`, sorted descending.
- **Donut:** `jobs_fact[employment_type]` by Total Postings.
- **Table:** `top_companies` (company, total_postings, avg_salary, cities_hiring_in).

### Page 2 — Skills Demand
- **Bar chart (top 15):** `top_skills_overall` — skill vs postings
  (Filters pane → Top N = 15 by postings).
- **Bar chart:** `skill_salary_premium` — skill vs `premium_pct`, sorted
  descending. Conditional colouring: green above 0, red below. Title it
  "Which skills pay more than the market average?"
- **Matrix:** `top_skills_by_city` — rows `city`, columns `skill`, values
  `postings`. Add a background-colour gradient (Format → Cell elements) to
  make it a heatmap.
- **Slicer:** `job_skills[skill]` (dropdown) + a card with Avg Salary, so the
  viewer can pick a skill and see its pay.

### Page 3 — Salary Trends
- **Line + column combo:** `salary_trend_monthly` — `posted_month` on the
  x-axis, `postings` as columns, `avg_salary` as the line. Shows salary
  growth and hiring seasonality (Jan/Sep peaks, December dip).
- **Clustered column:** `jobs_fact` — `experience_level` vs Avg Salary.
  Sort the axis Entry → Mid → Senior → Lead (Modelling → Sort by column, or
  add a small order column).
- **Bar chart:** `top_cities` — city vs `avg_salary` (pay gap between tech
  hubs and lower-cost markets).
- **Column chart:** `remote_vs_onsite_salary` — remote_type vs avg_salary.
- **Card:** Salary Growth YoY %.

### Page 4 — Job Clusters (K-Means)
- **Treemap:** `cluster_profile` — Group `cluster_label`, Values `size`.
- **Table:** `cluster_profile` — cluster_label, size, avg_salary,
  top_skills, sample_titles. This shows what each cluster is.
- **100% stacked column:** `jobs_fact[posted_month]` (Year level) on the
  axis, Legend `job_clusters[cluster_label]`, Values Total Postings — shows
  which job families are growing (Data Engineering/Science rise, IT Support
  shrinks).
- **Line chart:** `kmeans_k_selection` — `k` vs `silhouette_score`. This is
  methodology evidence for why k = 8 was chosen.
- **Scatter:** `cluster_profile` — x = `size`, y = `avg_salary`, details
  `cluster_label`. Shows the big, well-paid families at a glance.

## Step 5 — Finishing touches
- Add page navigation buttons (Insert → Buttons → Navigator → Page navigator).
- Add a footnote text box on page 1: "Data: synthetic job postings
  (2023–2024), cleaned with PySpark; analysis in Spark SQL; clustering with
  Spark MLlib K-Means. Salaries in USD."
- Save as `powerbi/Job_Market_Dashboard.pbix`.

## Suggested insights to call out
Check these against your own numbers after running the pipeline:
- SQL and Python are the most-demanded skills across all job families.
- ML/AI skills (Scikit-learn, NLP, TensorFlow, PyTorch) carry the largest
  salary premium, around +20–25% over the market average.
- Pay roughly doubles from Entry to Lead level.
- San Francisco, Seattle and New York pay the most. Bangalore, Karachi and
  Lahore pay far less in USD terms but still have large job volumes.
- Posting volume grew ~10% from 2023 to 2024 and the average salary rose
  ~7–8%. Part of that is pay growth (~4%) and part is mix shift: Data
  Engineering and Data Science, which are well paid, grew their share of
  postings while lower-paid IT Support declined.
