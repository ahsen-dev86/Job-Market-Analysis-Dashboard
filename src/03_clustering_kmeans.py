"""
K-Means clustering of job titles into job families.

Features: TF-IDF over (job title words + the posting's extracted skills).
  Tokenizer -> StopWordsRemover (+ seniority words) -> CountVectorizer -> IDF
Model: KMeans with cosine distance (suits sparse TF-IDF vectors).

Titles alone are a weak signal, so skills are added: differently-worded but
related titles ("Data Scientist", "Machine Learning Scientist") share skills
and end up in the same cluster.

k selection: KMeans is fit for a range of k and the k with the best
silhouette score is kept. Each cluster is auto-labeled from its strongest
title words and lists its strongest skills, so the Power BI report shows
e.g. "Data Scientist" with "Python, TensorFlow, ..." instead of "Cluster 4".

Run:
    python src/03_clustering_kmeans.py
Output:
    data/powerbi/job_clusters.csv        (job_id, title, city, cluster_id, cluster_label)
    data/powerbi/cluster_profile.csv     (cluster size, avg salary, sample titles)
    data/powerbi/kmeans_k_selection.csv  (k, silhouette_score) -- methodology evidence
"""

from pathlib import Path

import pandas as pd
from pyspark.ml import Pipeline
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import CountVectorizer, IDF, StopWordsRemover, Tokenizer
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from spark_utils import get_spark, read_csv, write_csv

ROOT = Path(__file__).resolve().parent.parent
PROCESSED = ROOT / "data" / "processed"
OUT_DIR = ROOT / "data" / "powerbi"

K_CANDIDATES = [5, 6, 7, 8, 9, 10, 12, 14]

# Seniority words describe level, not job function, and level is already its own
# column -- leaving them in makes K-Means group "Senior X" with "Senior Y".
SENIORITY_WORDS = ["senior", "sr", "junior", "jr", "lead", "principal", "staff",
                   "associate", "head", "chief", "intern"]
SKILL_PREFIX = "skill_"
ACRONYMS = {"etl": "ETL", "seo": "SEO", "ux": "UX", "ui": "UI", "it": "IT", "bi": "BI",
            "devops": "DevOps", "sql": "SQL"}


def pretty_title(words):
    return " ".join(ACRONYMS.get(w, w.capitalize()) for w in words.split())


def main():
    spark = get_spark("JobMarketAnalysis-KMeansClustering")
    OUT_DIR.mkdir(parents=True, exist_ok=True)

    jobs = read_csv(spark, PROCESSED / "jobs_clean.csv")
    jobs = jobs.select("job_id", "title", "city", "experience_level", "salary_avg").dropna(subset=["title"])
    job_skills = read_csv(spark, PROCESSED / "job_skills.csv")

    # Title words alone are a weak signal (~50 distinct titles, many sharing generic
    # words like "engineer"), so each posting's extracted skills are added as extra
    # tokens: "Data Engineer" + {Spark, Kafka} lands near "Big Data Engineer", not
    # near "Cloud Engineer". Skill tokens get a prefix so they never collide with
    # title words and can be told apart when labeling clusters.
    skill_tokens = (
        job_skills
        .withColumn("tok", F.concat(F.lit(SKILL_PREFIX),
                                    F.regexp_replace(F.lower("skill"), r"[^a-z0-9]+", "_")))
        .groupBy("job_id").agg(F.collect_set("tok").alias("skill_tokens"))
    )
    token_to_skill = {
        SKILL_PREFIX + "".join(c if c.isalnum() else "_" for c in r["skill"].lower()): r["skill"]
        for r in job_skills.select("skill").distinct().collect()
    }

    jobs = (
        jobs.join(skill_tokens, on="job_id", how="left")
        .withColumn("skill_tokens", F.coalesce("skill_tokens", F.array().cast("array<string>")))
        # "UI/UX" or "Full-Stack" should split into separate tokens
        .withColumn("title_text", F.regexp_replace(F.lower("title"), r"[^a-z0-9]+", " "))
    )

    tokenizer = Tokenizer(inputCol="title_text", outputCol="words_raw")
    remover = StopWordsRemover(
        inputCol="words_raw", outputCol="title_words",
        stopWords=StopWordsRemover.loadDefaultStopWords("english") + SENIORITY_WORDS,
    )
    tokens = remover.transform(tokenizer.transform(jobs))
    tokens = tokens.withColumn("tokens", F.concat("title_words", "skill_tokens"))

    cv = CountVectorizer(inputCol="tokens", outputCol="tf", minDF=2.0, vocabSize=1000)
    idf = IDF(inputCol="tf", outputCol="features")
    feature_model = Pipeline(stages=[cv, idf]).fit(tokens)
    featurized = feature_model.transform(tokens).filter(F.size("tokens") > 0).cache()
    vocab = feature_model.stages[0].vocabulary

    # --- k selection via silhouette score ---
    print("Selecting k via silhouette score...")
    # cosine distance suits sparse TF-IDF vectors of short texts better than Euclidean
    evaluator = ClusteringEvaluator(featuresCol="features", predictionCol="cluster_id",
                                    distanceMeasure="cosine")
    scores = []
    for k in K_CANDIDATES:
        km = KMeans(featuresCol="features", predictionCol="cluster_id", k=k, seed=42,
                    maxIter=50, distanceMeasure="cosine")
        model = km.fit(featurized)
        preds = model.transform(featurized)
        score = evaluator.evaluate(preds)
        scores.append((k, score))
        print(f"  k={k:>2}  silhouette={score:.4f}")

    best_k, best_score = max(scores, key=lambda t: t[1])
    print(f"Best k = {best_k} (silhouette={best_score:.4f})")

    pd.DataFrame(
        [(k, round(s, 4), k == best_k) for k, s in scores],
        columns=["k", "silhouette_score", "selected"],
    ).to_csv(OUT_DIR / "kmeans_k_selection.csv", index=False)
    print(f"  -> {(OUT_DIR / 'kmeans_k_selection.csv').relative_to(ROOT)}")

    # --- refit with best k ---
    final_km = KMeans(featuresCol="features", predictionCol="cluster_id", k=best_k, seed=42,
                      maxIter=50, distanceMeasure="cosine")
    final_model = final_km.fit(featurized)
    clustered = final_model.transform(featurized)

    # --- auto-label each cluster ---
    # label      = the cluster's most common title, seniority words removed
    # top_skills = the skill tokens with the highest weight in the cluster center
    centers = final_model.clusterCenters()
    skill_idx = [i for i, t in enumerate(vocab) if t.startswith(SKILL_PREFIX)]
    cluster_skills = {}
    for cluster_id, center in enumerate(centers):
        top_skill = sorted(skill_idx, key=lambda i: center[i], reverse=True)[:4]
        cluster_skills[cluster_id] = [token_to_skill.get(vocab[i], vocab[i]) for i in top_skill]

    base_titles = (
        clustered
        .withColumn("base_title", F.array_join("title_words", " "))
        .groupBy("cluster_id", "base_title").count()
        .withColumn("rn", F.row_number().over(
            Window.partitionBy("cluster_id").orderBy(F.desc("count"), "base_title")))
        .filter("rn = 1")
        .collect()
    )
    cluster_labels = {r["cluster_id"]: pretty_title(r["base_title"]) for r in base_titles}

    # two clusters can share a most-common title (e.g. two Data Scientist flavours);
    # tell them apart by their strongest skill
    counts = {}
    for label in cluster_labels.values():
        counts[label] = counts.get(label, 0) + 1
    for cid, label in cluster_labels.items():
        if counts[label] > 1:
            cluster_labels[cid] = f"{label} ({cluster_skills[cid][0]})"

    cluster_skills = {cid: ", ".join(skills) for cid, skills in cluster_skills.items()}

    for cid in sorted(cluster_labels):
        print(f"  cluster {cid:>2}: {cluster_labels[cid]:<32} skills: {cluster_skills[cid]}")

    label_map = F.create_map([F.lit(x) for pair in cluster_labels.items() for x in pair])
    skills_map = F.create_map([F.lit(x) for pair in cluster_skills.items() for x in pair])
    clustered = (clustered
                 .withColumn("cluster_label", label_map[F.col("cluster_id")])
                 .withColumn("top_skills", skills_map[F.col("cluster_id")]))

    job_clusters = clustered.select(
        "job_id", "title", "city", "experience_level", "cluster_id", "cluster_label"
    )
    write_csv(job_clusters, OUT_DIR / "job_clusters.csv")

    cluster_profile = (
        clustered.groupBy("cluster_id", "cluster_label", "top_skills")
        .agg(
            F.count("*").alias("size"),
            F.round(F.avg("salary_avg"), 0).alias("avg_salary"),
            F.countDistinct("title").alias("distinct_titles"),
            F.concat_ws(" | ", F.slice(F.array_sort(F.collect_set("title")), 1, 5)).alias("sample_titles"),
        )
        .orderBy(F.col("size").desc())
    )
    write_csv(cluster_profile, OUT_DIR / "cluster_profile.csv")

    print("Clustering complete.")
    spark.stop()


if __name__ == "__main__":
    main()
