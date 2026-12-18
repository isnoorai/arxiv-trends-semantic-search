#!/usr/bin/env python3
"""
Queries for the paper. These go past the seven summary tables and ask the
questions a reader of this literature would ask next.

They read the cleaned Parquet in HDFS, so HDFS must be up:

    bash run.sh 10_paper_queries.py

Each query writes one CSV into results/paper/. Nothing here touches the
existing seven tables.

  A  term_trends.csv       which words are rising and falling in titles
  B  solo_by_month.csv     when exactly did single-author papers jump?
  C  solo_by_category.csv  is that jump field-wide, or a few areas?
  D  abstract_by_cat.csv   are abstracts lengthening everywhere?
  E  cooccurrence.csv      which categories are increasingly filed together
  F  team_size_dist.csv    the whole distribution, not just the mean
"""
import csv
import os
import time

from pyspark.sql import SparkSession, functions as F

PROCESSED = "hdfs://localhost:8020/arxiv/processed/papers"
RESULTS = os.path.expanduser("~/Desktop/css439/project/results/paper")

# Deliberately short. The point is to see what rises, and a long stop list is a
# good way to delete the answer by accident.
STOP = [
    "a", "an", "the", "and", "or", "of", "for", "with", "on", "in", "to", "from",
    "by", "via", "using", "use", "based", "towards", "toward", "through", "into",
    "at", "as", "is", "are", "be", "can", "we", "our", "its", "it", "this", "that",
    "these", "those", "new", "novel", "approach", "method", "methods", "study",
    "analysis", "framework", "paper", "problem", "problems", "results", "case",
    "their", "which", "when", "than", "more", "two", "one", "all", "not", "but",
]


def save(df, name, limit=20000):
    """Collect a small result table to the driver and write one plain CSV."""
    os.makedirs(RESULTS, exist_ok=True)
    rows = df.limit(limit).collect()
    path = os.path.join(RESULTS, name)
    with open(path, "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(df.columns)
        for r in rows:
            w.writerow(list(r))
    print(f"  wrote {path}  ({len(rows)} rows)")


def main():
    started = time.time()
    spark = SparkSession.builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    df = spark.read.parquet(PROCESSED).cache()
    print(f"loaded {df.count():,} papers")

    # ---------------------------------------------------------------- A
    print("\nA  term trends in titles")
    words = (df.select("year", F.lower("title").alias("t"))
               .withColumn("w", F.explode(F.split("t", r"[^a-z0-9\-]+")))
               .filter(F.length("w") >= 3)
               .filter(~F.col("w").isin(STOP)))
    per_year = words.groupBy("year").agg(F.count("*").alias("year_words"))
    term = (words.groupBy("year", "w").agg(F.count("*").alias("n"))
                 .join(per_year, "year")
                 .withColumn("per_10k",
                             F.round(F.col("n") / F.col("year_words") * 10000, 2)))
    # keep terms that are common in at least one year, so the file stays small
    keep = (term.groupBy("w").agg(F.max("per_10k").alias("peak"))
                .filter(F.col("peak") >= 8).select("w"))
    save(term.join(keep, "w").select("w", "year", "n", "per_10k")
             .orderBy("w", "year"), "term_trends.csv")

    # ---------------------------------------------------------------- B
    print("\nB  single-author papers by month")
    monthly = (df.groupBy("month")
                 .agg(F.count("*").alias("papers"),
                      F.sum(F.when(F.col("n_authors") == 1, 1).otherwise(0)).alias("solo"))
                 .withColumn("solo_pct",
                             F.round(F.col("solo") / F.col("papers") * 100, 2))
                 .orderBy("month"))
    save(monthly, "solo_by_month.csv")
    monthly.show(60, truncate=False)

    # ---------------------------------------------------------------- C
    print("\nC  single-author papers by category and year")
    cat = (df.select("year", "n_authors", F.explode("cs_categories").alias("category"))
             .groupBy("category", "year")
             .agg(F.count("*").alias("papers"),
                  F.sum(F.when(F.col("n_authors") == 1, 1).otherwise(0)).alias("solo"))
             .withColumn("solo_pct",
                         F.round(F.col("solo") / F.col("papers") * 100, 2))
             .filter(F.col("papers") >= 200)
             .orderBy("category", "year"))
    save(cat, "solo_by_category.csv")

    # ---------------------------------------------------------------- D
    print("\nD  abstract length by category and year")
    ab = (df.select("year", "abstract_len", F.explode("cs_categories").alias("category"))
            .groupBy("category", "year")
            .agg(F.count("*").alias("papers"),
                 F.round(F.avg("abstract_len"), 0).alias("avg_chars"),
                 F.expr("percentile_approx(abstract_len, 0.5)").alias("median_chars"))
            .filter(F.col("papers") >= 200)
            .orderBy("category", "year"))
    save(ab, "abstract_by_cat.csv")

    # ---------------------------------------------------------------- E
    print("\nE  category co-occurrence")
    left = df.select("id", "year", F.explode("cs_categories").alias("c1"))
    right = df.select("id", F.explode("cs_categories").alias("c2"))
    pairs = (left.join(right, "id")
                 .filter(F.col("c1") < F.col("c2"))
                 .groupBy("year", "c1", "c2")
                 .agg(F.count("*").alias("papers"))
                 .filter(F.col("papers") >= 100)
                 .orderBy("year", F.desc("papers")))
    save(pairs, "cooccurrence.csv")

    # ---------------------------------------------------------------- F
    print("\nF  team size distribution")
    bucket = (F.when(F.col("n_authors") == 1, "01")
               .when(F.col("n_authors") == 2, "02")
               .when(F.col("n_authors") == 3, "03")
               .when(F.col("n_authors").between(4, 5), "04-05")
               .when(F.col("n_authors").between(6, 10), "06-10")
               .when(F.col("n_authors").between(11, 20), "11-20")
               .otherwise("21+"))
    dist = (df.withColumn("bucket", bucket)
              .groupBy("year", "bucket").agg(F.count("*").alias("papers")))
    tot = dist.groupBy("year").agg(F.sum("papers").alias("year_total"))
    dist = (dist.join(tot, "year")
                .withColumn("pct",
                            F.round(F.col("papers") / F.col("year_total") * 100, 2))
                .select("year", "bucket", "papers", "pct")
                .orderBy("year", "bucket"))
    save(dist, "team_size_dist.csv")
    dist.show(40, truncate=False)

    print(f"\nall six written under {RESULTS}/  ({time.time() - started:.1f}s)")
    spark.stop()


if __name__ == "__main__":
    main()
