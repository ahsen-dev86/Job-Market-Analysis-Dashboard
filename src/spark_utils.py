"""Shared Spark setup for running natively on Windows (no Linux/Hadoop install needed)."""

import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def _use_bundled_jdk():
    # Spark 3.5 does not run on Java 24+, so prefer a JDK 17 extracted into tools/.
    jdks = sorted((ROOT / "tools").glob("jdk-17*"))
    if jdks:
        os.environ["JAVA_HOME"] = str(jdks[-1])
        os.environ["PATH"] = str(jdks[-1] / "bin") + os.pathsep + os.environ["PATH"]


def get_spark(app_name):
    _use_bundled_jdk()
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.driver.memory", "2g")
        # unparseable dates -> null instead of an exception when trying multiple formats
        .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def write_csv(df, path):
    # Spark's own file writers need Hadoop's winutils.exe on Windows; the result
    # tables here are small, so collect to pandas and write a single clean CSV.
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    df.toPandas().to_csv(path, index=False)
    print(f"  -> {path.relative_to(ROOT)}")


def read_csv(spark, path):
    return spark.read.option("header", True).option("inferSchema", True).csv(str(path))
