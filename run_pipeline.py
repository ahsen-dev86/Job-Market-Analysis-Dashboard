"""Runs the whole pipeline in order: generate -> clean -> Spark SQL -> K-Means."""

import subprocess
import sys
import time
from pathlib import Path

SRC = Path(__file__).resolve().parent / "src"
STEPS = [
    ("Generate raw dataset", "00_generate_dataset.py"),
    ("Clean data (PySpark)", "01_clean_data.py"),
    ("Analyse (Spark SQL)", "02_analysis_spark_sql.py"),
    ("Cluster job titles (K-Means)", "03_clustering_kmeans.py"),
]

for i, (name, script) in enumerate(STEPS, 1):
    print(f"\n=== Step {i}/{len(STEPS)}: {name} ===", flush=True)
    start = time.time()
    result = subprocess.run([sys.executable, str(SRC / script)], cwd=SRC.parent)
    if result.returncode != 0:
        sys.exit(f"Step failed: {script}")
    print(f"({time.time() - start:.0f}s)")

print("\nDone. Load the CSVs in data/powerbi/ into Power BI (see docs/POWER_BI_GUIDE.md).")
