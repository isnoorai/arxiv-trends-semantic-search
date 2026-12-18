"""TASK 3, step 1 — clean the raw harvest with Spark.

Reads   hdfs:///arxiv/raw/*.jsonl        58 monthly JSON Lines files
Writes  hdfs:///arxiv/processed/papers   Parquet, partitioned by publication year
        results/quality_report.json      the counts we quote in the report

Run:    bash run.sh 02_clean.py
        bash run.sh 02_clean.py --fraction 0.1     (for the scaling experiment)
"""

import argparse
import json
import os
import time

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import ArrayType, StringType, StructField, StructType

# The study period. October 2026 is the last complete month, so we stop there:
# a partial month would show up as a fake collapse at the end of every chart.
STUDY_START = "2022-01-01"
STUDY_END = "2026-10-31"

RAW = "hdfs://localhost:8020/arxiv/raw"
OUT = "hdfs://localhost:8020/arxiv/processed/papers"
RESULTS = os.path.expanduser("~/Desktop/css439/project/results")

# Declaring the schema instead of letting Spark infer it saves a full extra
# pass over 1.1 GB of JSON, and guarantees the column types never drift.
SCHEMA = StructType([
    StructField("id", StringType()),
    StructField("title", StringType()),
    StructField("abstract", StringType()),
    StructField("authors", ArrayType(StringType())),
    StructField("categories", ArrayType(StringType())),
    StructField("primary_category", StringType()),
    StructField("created", StringType()),
    StructField("updated", StringType()),
    StructField("datestamp", StringType()),
    StructField("doi", StringType()),
    StructField("journal_ref", StringType()),
    StructField("license", StringType()),
])


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--fraction", type=float, default=1.0,
                    help="use a random sample of the input (scaling experiment)")
    ap.add_argument("--out", default=OUT)
    args = ap.parse_args()

    spark = SparkSession.builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    started = time.time()

    raw = spark.read.schema(SCHEMA).json(RAW)
    if args.fraction < 1.0:
        raw = raw.sample(withReplacement=False, fraction=args.fraction, seed=42)
    raw.cache()

    n_raw = raw.count()
    n_ids = raw.select("id").distinct().count()

    # -- derived columns ----------------------------------------------------
    df = (
        raw
        # created  = when the paper was published  -> every trend uses this
        # datestamp = when the record last changed -> only says which batch it came in
        .withColumn("created_date", F.to_date("created"))
        .withColumn("updated_date", F.to_date("updated"))
        .withColumn("harvest_date", F.to_date("datestamp"))
        .withColumn("year", F.year("created_date"))
        .withColumn("month", F.date_format("created_date", "yyyy-MM"))
        .withColumn("n_authors", F.size("authors"))
        # a paper is "CS" if any of its categories is cs.*, even when its
        # primary category sits in eess, math or stat
        .withColumn("cs_categories", F.expr("filter(categories, c -> c like 'cs.%')"))
        .withColumn("is_cs_primary", F.col("primary_category").startswith("cs."))
        .withColumn("title", F.trim(F.regexp_replace("title", r"\s+", " ")))
        .withColumn("abstract", F.trim(F.regexp_replace("abstract", r"\s+", " ")))
        .withColumn("abstract_len", F.length("abstract"))
    )

    # -- data quality, measured rather than assumed -------------------------
    n_before_study = df.filter(F.col("created_date") < F.lit(STUDY_START)).count()
    n_empty_text = df.filter(
        (F.col("title").isNull()) | (F.col("title") == "")
        | (F.col("abstract").isNull()) | (F.col("abstract") == "")
    ).count()

    clean = (
        df
        .dropDuplicates(["id"])
        .filter(F.col("created_date").between(F.lit(STUDY_START), F.lit(STUDY_END)))
        .filter(F.col("title").isNotNull() & (F.col("title") != ""))
        .filter(F.col("abstract").isNotNull() & (F.col("abstract") != ""))
        .select(
            "id", "title", "abstract", "authors", "categories", "cs_categories",
            "primary_category", "is_cs_primary", "created_date", "updated_date",
            "harvest_date", "year", "month", "n_authors", "abstract_len",
            "doi", "journal_ref", "license",
        )
    )

    (clean.write.mode("overwrite").partitionBy("year").parquet(args.out))
    n_clean = spark.read.parquet(args.out).count()

    elapsed = time.time() - started
    report = {
        "fraction": args.fraction,
        "executors": spark.sparkContext.defaultParallelism,
        "raw_records": n_raw,
        "distinct_ids": n_ids,
        "duplicate_rows": n_raw - n_ids,
        "created_before_study_period": n_before_study,
        "empty_title_or_abstract": n_empty_text,
        "clean_records": n_clean,
        "study_period": f"{STUDY_START} .. {STUDY_END}",
        "seconds": round(elapsed, 1),
    }

    print("\n==== cleaning report ====")
    for k, v in report.items():
        print(f"  {k:30s} {v}")

    if args.fraction == 1.0:
        os.makedirs(RESULTS, exist_ok=True)
        with open(os.path.join(RESULTS, "quality_report.json"), "w") as fh:
            json.dump(report, fh, indent=2)
        print(f"\nwrote {RESULTS}/quality_report.json")

    spark.stop()


if __name__ == "__main__":
    main()
