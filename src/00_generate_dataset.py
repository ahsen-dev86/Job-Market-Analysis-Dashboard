"""
Generates a synthetic-but-realistic raw job postings dataset.

Why synthetic: no real dataset was supplied for the course project. This script
builds one that behaves like a real scraped job board export -- inconsistent
casing, messy salary strings, duplicate postings, missing fields, free-text
descriptions with embedded skill keywords -- so the PySpark cleaning stage
(01_clean_data.py) has genuine work to do instead of operating on data that is
already tidy.

It also carries realistic market patterns for the analysis to discover:
pay rises with experience, big tech hubs pay more (all salaries in USD),
salaries grow ~4%/year, data/AI roles grow in share over 2023-2024 while IT
support shrinks, hiring is seasonal, and some cities specialise in certain
job families.

Run:
    python src/00_generate_dataset.py
Output:
    data/raw/job_postings_raw.csv  (~12,000 rows)
"""

import csv
import random
from datetime import date, timedelta
from pathlib import Path

random.seed(42)

ROOT = Path(__file__).resolve().parent.parent
OUT_PATH = ROOT / "data" / "raw" / "job_postings_raw.csv"

# ---------------------------------------------------------------------------
# Reference vocabularies
# ---------------------------------------------------------------------------

ROLE_FAMILIES = {
    "Data Science": {
        "titles": ["Data Scientist", "Senior Data Scientist", "Junior Data Scientist",
                   "Lead Data Scientist", "Applied Scientist", "Machine Learning Scientist"],
        "skills": ["Python", "R", "Machine Learning", "Deep Learning", "TensorFlow", "PyTorch",
                   "Statistics", "SQL", "NLP", "Scikit-learn", "A/B Testing", "Pandas"],
        "salary_band": (85000, 180000),
    },
    "Data Engineering": {
        "titles": ["Data Engineer", "Senior Data Engineer", "Big Data Engineer",
                   "ETL Developer", "Data Platform Engineer", "Analytics Engineer"],
        "skills": ["PySpark", "Spark", "Hadoop", "Kafka", "Airflow", "SQL", "Python", "Scala",
                   "AWS", "Azure", "ETL", "Snowflake", "dbt"],
        "salary_band": (80000, 170000),
    },
    "Data Analytics": {
        "titles": ["Data Analyst", "Senior Data Analyst", "Business Intelligence Analyst",
                   "Reporting Analyst", "Insights Analyst", "Junior Data Analyst"],
        "skills": ["SQL", "Excel", "Power BI", "Tableau", "Python", "Data Visualization",
                   "Statistics", "DAX", "Google Analytics"],
        "salary_band": (55000, 120000),
    },
    "Software Engineering": {
        "titles": ["Software Engineer", "Senior Software Engineer", "Backend Engineer",
                   "Full Stack Developer", "Software Development Engineer", "Principal Engineer"],
        "skills": ["Java", "Python", "JavaScript", "React", "Node.js", "Microservices",
                   "REST APIs", "Docker", "Kubernetes", "Git", "SQL", "System Design"],
        "salary_band": (70000, 190000),
    },
    "DevOps / Cloud": {
        "titles": ["DevOps Engineer", "Site Reliability Engineer", "Cloud Engineer",
                   "Infrastructure Engineer", "Platform Engineer", "Senior DevOps Engineer"],
        "skills": ["AWS", "Azure", "GCP", "Kubernetes", "Docker", "Terraform", "CI/CD",
                   "Linux", "Jenkins", "Ansible", "Monitoring"],
        "salary_band": (75000, 175000),
    },
    "Product & Design": {
        "titles": ["Product Manager", "Senior Product Manager", "UX Designer",
                   "UI/UX Designer", "Product Designer", "Associate Product Manager"],
        "skills": ["Roadmapping", "Figma", "User Research", "Agile", "A/B Testing",
                   "Wireframing", "SQL", "Stakeholder Management"],
        "salary_band": (65000, 165000),
    },
    "Marketing & Sales": {
        "titles": ["Digital Marketing Specialist", "Marketing Analyst", "Sales Development Rep",
                   "Growth Marketing Manager", "SEO Specialist", "Account Executive"],
        "skills": ["SEO", "Google Analytics", "Content Strategy", "CRM", "Salesforce",
                   "Email Marketing", "Social Media", "Negotiation"],
        "salary_band": (45000, 110000),
    },
    "IT & Support": {
        "titles": ["IT Support Specialist", "Systems Administrator", "Network Engineer",
                   "Helpdesk Technician", "IT Project Coordinator"],
        "skills": ["Windows Server", "Networking", "Active Directory", "Troubleshooting",
                   "ITIL", "Linux", "Ticketing Systems"],
        "salary_band": (40000, 100000),
    },
}

CITY_VARIANTS = {
    "New York": ["New York", "new york", "New York, NY", "NYC", "NEW YORK"],
    "San Francisco": ["San Francisco", "san francisco", "San Francisco, CA", "SF"],
    "Austin": ["Austin", "austin", "Austin, TX"],
    "Seattle": ["Seattle", "seattle", "Seattle, WA"],
    "Chicago": ["Chicago", "chicago", "Chicago, IL"],
    "Boston": ["Boston", "boston", "Boston, MA"],
    "Los Angeles": ["Los Angeles", "los angeles", "LA", "Los Angeles, CA"],
    "Denver": ["Denver", "denver", "Denver, CO"],
    "Atlanta": ["Atlanta", "atlanta", "Atlanta, GA"],
    "Remote": ["Remote", "REMOTE", "remote", "Remote - US"],
    "Toronto": ["Toronto", "toronto", "Toronto, ON"],
    "London": ["London", "london", "London, UK"],
    "Berlin": ["Berlin", "berlin", "Berlin, DE"],
    "Karachi": ["Karachi", "karachi", "Karachi, PK"],
    "Lahore": ["Lahore", "lahore", "Lahore, PK"],
    "Bangalore": ["Bangalore", "bangalore", "Bengaluru"],
}
CITY_KEYS = list(CITY_VARIANTS.keys())

COMPANIES = ["Nimbus Analytics", "Vertex Systems", "BluePeak Labs", "Cascade Digital",
             "Northwind Technologies", "Orbit Software", "Clearwater Data", "Ironclad Cloud",
             "Summit Retail Group", "Pulsewave Media", "Granite Financial", "Lumen Health",
             "Anchor Logistics", "Fenwick & Co", "Starling Robotics", "Meridian Bank",
             "Crestline Consulting", "Highline Energy", "Vantage Insurance", "Driftwood Games"]

INDUSTRIES = ["Technology", "Finance", "Healthcare", "Retail", "Media", "Energy",
              "Logistics", "Education", "Gaming", "Insurance"]

COMPANY_SIZES = ["1-50", "51-200", "201-1000", "1001-5000", "5000+", None]

EXPERIENCE_RAW = {
    "Entry": ["Entry Level", "entry-level", "Junior", "0-2 years", "Entry"],
    "Mid": ["Mid Level", "mid-level", "3-5 years", "Intermediate", "Mid"],
    "Senior": ["Senior", "senior-level", "5+ years", "Sr.", "Senior Level"],
    "Lead": ["Lead", "Lead/Principal", "8+ years", "Staff/Lead"],
}
EXPERIENCE_KEYS = list(EXPERIENCE_RAW.keys())

EMPLOYMENT_TYPES = ["Full-time", "Part-time", "Contract", "Internship", "full time", "contract"]
REMOTE_TYPES = ["Remote", "Hybrid", "On-site", "remote", "onsite", None]

DESC_TEMPLATES = [
    "We are looking for a {title} to join our {industry} team. Required skills: {skills}. "
    "{exp} candidates preferred. You will work closely with cross-functional teams.",
    "{company} is hiring a {title}. The ideal candidate has experience with {skills}. "
    "This is a {emp} position based in {city}.",
    "Join {company} as a {title}! Must have hands-on experience in {skills}. "
    "{exp} level role with growth opportunities.",
    "Exciting opportunity for a {title} at {company}. Key skills needed: {skills}. "
    "We value collaboration and continuous learning.",
]


# ---------------------------------------------------------------------------
# Market patterns baked into the data so the analysis has real signal to find
# (all salaries are expressed in USD).
# ---------------------------------------------------------------------------

EXPERIENCE_PAY = {"Entry": 0.72, "Mid": 0.92, "Senior": 1.15, "Lead": 1.35}

# (relative posting volume, pay multiplier)
CITY_PROFILE = {
    "New York": (1.6, 1.20), "San Francisco": (1.5, 1.28), "Seattle": (1.2, 1.18),
    "Boston": (1.0, 1.12), "Austin": (1.1, 1.02), "Chicago": (1.0, 1.00),
    "Los Angeles": (0.9, 1.08), "Denver": (0.7, 0.98), "Atlanta": (0.7, 0.95),
    "Remote": (1.4, 1.00), "Toronto": (0.8, 0.82), "London": (1.0, 0.88),
    "Berlin": (0.7, 0.80), "Bangalore": (1.1, 0.38), "Karachi": (0.6, 0.27),
    "Lahore": (0.5, 0.25),
}

# local tech-industry flavour: these families are over-represented in these cities
CITY_SPECIALITY = {
    "San Francisco": ["Data Science", "Software Engineering", "Product & Design"],
    "Seattle": ["DevOps / Cloud", "Software Engineering"],
    "New York": ["Data Analytics", "Marketing & Sales"],
    "Bangalore": ["Software Engineering", "Data Engineering"],
    "Karachi": ["IT & Support", "Software Engineering"],
    "Lahore": ["IT & Support", "Software Engineering"],
    "London": ["Data Analytics", "Data Engineering"],
}

# share of postings per family; data/AI roles grow over the 2 years, IT support shrinks
FAMILY_TREND = {  # (weight at start of 2023, weight at end of 2024)
    "Data Science": (0.9, 1.6), "Data Engineering": (1.0, 1.5),
    "Data Analytics": (1.2, 1.2), "Software Engineering": (1.6, 1.4),
    "DevOps / Cloud": (1.0, 1.2), "Product & Design": (0.9, 0.9),
    "Marketing & Sales": (1.0, 0.8), "IT & Support": (1.0, 0.6),
}

# hiring seasonality: Jan/Feb and Sep busier, December quiet
MONTH_SEASONALITY = {1: 1.25, 2: 1.15, 3: 1.05, 4: 1.0, 5: 0.95, 6: 0.9, 7: 0.85,
                     8: 0.95, 9: 1.15, 10: 1.05, 11: 0.9, 12: 0.7}

START_DATE, END_DATE = date(2023, 1, 1), date(2024, 12, 31)
ANNUAL_SALARY_GROWTH = 0.04


def pick_date():
    # rejection sampling: overall volume grows ~30% over the period, plus seasonality
    span = (END_DATE - START_DATE).days
    while True:
        d = START_DATE + timedelta(days=random.randint(0, span))
        t = (d - START_DATE).days / span
        weight = (1 + 0.3 * t) * MONTH_SEASONALITY[d.month]
        if random.random() < weight / 1.6:
            return d, t


def pick_family(city, t):
    names = list(ROLE_FAMILIES)
    weights = []
    for name in names:
        start, end = FAMILY_TREND[name]
        w = start + (end - start) * t
        if name in CITY_SPECIALITY.get(city, []):
            w *= 1.8
        weights.append(w)
    return random.choices(names, weights=weights)[0]


def experience_for(title):
    t = title.lower()
    if "junior" in t or "associate" in t:
        return "Entry"
    if "senior" in t:
        return "Senior"
    if "lead" in t or "principal" in t:
        return "Lead"
    return random.choices(EXPERIENCE_KEYS, weights=[0.25, 0.35, 0.28, 0.12])[0]


def messy_salary(lo, hi):
    """Return a salary range string in one of several messy real-world formats, or missing."""
    if random.random() < 0.12:
        return random.choice(["Not Disclosed", "N/A", "Competitive", "", "DOE"])
    fmt = random.choice([
        f"${lo:,} - ${hi:,}",
        f"{lo // 1000}K-{hi // 1000}K",
        f"${lo:,}-${hi:,} per year",
        f"{lo}",
        f"${lo:,} to ${hi:,} annually",
        f"  ${lo:,} - ${hi:,}  ",
    ])
    return fmt


def messy_date(d):
    fmt = random.choice(["%Y-%m-%d", "%m/%d/%Y", "%d-%m-%Y", "%B %d, %Y"])
    return d.strftime(fmt)


def build_row(job_id):
    posted_date, t = pick_date()
    city_key = random.choices(CITY_KEYS, weights=[CITY_PROFILE[c][0] for c in CITY_KEYS])[0]
    city_raw = random.choice(CITY_VARIANTS[city_key])

    family_name = pick_family(city_key, t)
    family = ROLE_FAMILIES[family_name]
    title = random.choice(family["titles"])
    n_skills = random.randint(3, 6)
    skills = random.sample(family["skills"], min(n_skills, len(family["skills"])))

    exp_key = experience_for(title)
    exp_raw = random.choice(EXPERIENCE_RAW[exp_key])

    company = random.choice(COMPANIES)
    industry = random.choice(INDUSTRIES)
    emp_type = random.choices(EMPLOYMENT_TYPES, weights=[0.62, 0.06, 0.12, 0.05, 0.1, 0.05])[0]
    remote = "Remote" if city_key == "Remote" else random.choice(REMOTE_TYPES)
    company_size = random.choice(COMPANY_SIZES)

    low, high = family["salary_band"]
    mid = random.uniform(low, high) * 0.85
    mid *= EXPERIENCE_PAY[exp_key] * CITY_PROFILE[city_key][1]
    mid *= (1 + ANNUAL_SALARY_GROWTH) ** (2 * t)
    if emp_type.lower().startswith("intern"):
        mid *= 0.45
    spread = random.uniform(0.08, 0.2)
    salary_raw = messy_salary(int(mid * (1 - spread)), int(mid * (1 + spread)))
    posted = messy_date(posted_date)

    desc = random.choice(DESC_TEMPLATES).format(
        title=title, industry=industry, skills=", ".join(skills),
        exp=exp_raw, company=company, emp=emp_type, city=city_raw,
    )

    # title casing noise
    title_variant = random.choice([title, title.upper(), title.lower(), f" {title} "])

    return {
        "job_id": job_id,
        "title": title_variant,
        "company": company,
        "city": city_raw,
        "industry": industry,
        "description": desc,
        "salary_raw": salary_raw,
        "experience_raw": exp_raw,
        "employment_type": emp_type,
        "remote_type": remote,
        "company_size": company_size,
        "posted_date_raw": posted,
    }


def main():
    OUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    rows = []
    n_unique = 11000
    for i in range(1, n_unique + 1):
        rows.append(build_row(i))

    # inject exact duplicates (~5%) and near-duplicates with a different posted date (~3%)
    dup_count = int(n_unique * 0.05)
    for _ in range(dup_count):
        src = random.choice(rows).copy()
        rows.append(src)

    near_dup_count = int(n_unique * 0.03)
    for _ in range(near_dup_count):
        src = random.choice(rows).copy()
        src["posted_date_raw"] = messy_date(pick_date()[0])
        rows.append(src)

    # inject some fully missing/garbage rows (~1%) to test cleaning robustness
    garbage_count = int(n_unique * 0.01)
    for _ in range(garbage_count):
        rows.append({
            "job_id": None, "title": "", "company": random.choice(COMPANIES),
            "city": "", "industry": None, "description": "",
            "salary_raw": "", "experience_raw": "", "employment_type": "",
            "remote_type": None, "company_size": None, "posted_date_raw": "",
        })

    random.shuffle(rows)

    # re-sequence job_id for rows with None, but keep duplicates sharing an id scheme realistic:
    # real scraped data reuses posting ids across refreshes, so leave duplicates' ids as-is;
    # only fix the garbage rows which had job_id=None.
    next_id = n_unique + 1
    for r in rows:
        if r["job_id"] is None:
            r["job_id"] = next_id
            next_id += 1

    fieldnames = list(rows[0].keys())
    with open(OUT_PATH, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)

    print(f"Wrote {len(rows)} rows to {OUT_PATH}")


if __name__ == "__main__":
    main()
