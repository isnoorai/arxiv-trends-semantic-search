"""TASK 4 — Lakehouse and data management with Apache Iceberg.

Builds the table arxiv.db.papers from the cleaned Parquet and demonstrates
the two data-management features the course asks for:

  FEATURE 1  time travel   - we load the data in two batches, which creates two
                             snapshots, then query the table as it was after the
                             first one. This is what makes an experiment
                             repeatable: the inputs can be pinned to a snapshot.

  FEATURE 2  schema evolution - we add the embedding column to a table that
                             already holds 600k rows, without rewriting any
                             data, because Iceberg tracks columns by id.

Run:    bash run.sh 04_iceberg.py
"""

import os

from pyspark.sql import SparkSession, functions as F

PROCESSED = "hdfs://localhost:8020/arxiv/processed/papers"
TABLE = "arxiv.db.papers"
RESULTS = os.path.expanduser("~/Desktop/css439/project/results")


def banner(text: str) -> None:
    print("\n" + "=" * 70)
    print(text)
    print("=" * 70)


def main() -> None:
    spark = SparkSession.builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    papers = spark.read.parquet(PROCESSED)
    papers.createOrReplaceTempView("src")

    banner("Creating the Iceberg table")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS arxiv.db")
    spark.sql(f"DROP TABLE IF EXISTS {TABLE} PURGE")
    spark.sql(f"""
        CREATE TABLE {TABLE} (
            id               STRING,
            title            STRING,
            abstract         STRING,
            authors          ARRAY<STRING>,
            categories       ARRAY<STRING>,
            cs_categories    ARRAY<STRING>,
            primary_category STRING,
            is_cs_primary    BOOLEAN,
            created_date     DATE,
            updated_date     DATE,
            harvest_date     DATE,
            month            STRING,
            n_authors        INT,
            abstract_len     INT,
            doi              STRING,
            journal_ref      STRING,
            license          STRING
        )
        USING iceberg
        PARTITIONED BY (years(created_date))
    """)
    # Hidden partitioning: we partition by years(created_date) but never store a
    # separate "year" column and never write WHERE year = ... in a query.
    # Iceberg derives the partition itself, so a query filtering on a date range
    # still skips the files it does not need.
    spark.sql(f"DESCRIBE TABLE {TABLE}").show(30, truncate=False)

    cols = [
        "id", "title", "abstract", "authors", "categories", "cs_categories",
        "primary_category", "is_cs_primary", "created_date", "updated_date",
        "harvest_date", "month", "n_authors", "abstract_len",
        "doi", "journal_ref", "license",
    ]

    banner("Load 1 of 2 — papers published 2022 to 2024")
    (papers.filter(F.col("year") <= 2024).select(*cols)
           .writeTo(TABLE).append())
    n1 = spark.table(TABLE).count()
    print(f"rows after first load: {n1}")

    banner("Load 2 of 2 — papers published 2025 to 2026")
    (papers.filter(F.col("year") >= 2025).select(*cols)
           .writeTo(TABLE).append())
    n2 = spark.table(TABLE).count()
    print(f"rows after second load: {n2}")

    # ---------------------------------------------------------------- FEATURE 1
    banner("FEATURE 1 — time travel")
    snaps = spark.sql(f"""
        SELECT snapshot_id, committed_at, operation,
               summary['added-records'] AS added_records
        FROM {TABLE}.snapshots ORDER BY committed_at
    """).collect()
    for s in snaps:
        print(f"  snapshot {s['snapshot_id']}  {s['committed_at']}  "
              f"{s['operation']}  +{s['added_records']} records")

    first_snapshot = snaps[0]["snapshot_id"]
    old = spark.sql(f"SELECT COUNT(*) AS n FROM {TABLE} VERSION AS OF {first_snapshot}").collect()[0]["n"]
    now = spark.sql(f"SELECT COUNT(*) AS n FROM {TABLE}").collect()[0]["n"]
    print(f"\n  the table today                      : {now} rows")
    print(f"  the same table at the first snapshot : {old} rows")
    print(f"  difference                           : {now - old} rows added by load 2")

    # The query that makes the point in the demo: ask an old snapshot for a
    # year that did not exist in it yet.
    y2026_then = spark.sql(f"""
        SELECT COUNT(*) AS n FROM {TABLE} VERSION AS OF {first_snapshot}
        WHERE created_date >= DATE '2026-01-01'
    """).collect()[0]["n"]
    y2026_now = spark.sql(f"""
        SELECT COUNT(*) AS n FROM {TABLE}
        WHERE created_date >= DATE '2026-01-01'
    """).collect()[0]["n"]
    print(f"\n  2026 papers at the first snapshot    : {y2026_then}")
    print(f"  2026 papers now                      : {y2026_now}")

    # ---------------------------------------------------------------- FEATURE 2
    banner("FEATURE 2 — schema evolution")
    before = len(spark.table(TABLE).columns)
    spark.sql(f"ALTER TABLE {TABLE} ADD COLUMN embedding ARRAY<FLOAT>")
    spark.sql(f"ALTER TABLE {TABLE} ADD COLUMN embedded_at TIMESTAMP")
    after = len(spark.table(TABLE).columns)
    print(f"  columns before : {before}")
    print(f"  columns after  : {after}  (embedding, embedded_at)")
    print("  rows rewritten : 0 — Iceberg tracks columns by id, so the existing")
    print("                   data files are untouched and read back as NULL.")
    nulls = spark.sql(f"SELECT COUNT(*) AS n FROM {TABLE} WHERE embedding IS NULL").collect()[0]["n"]
    print(f"  rows where embedding IS NULL: {nulls}  (all of them, as expected)")

    # ------------------------------------------------------------ what we built
    banner("The table")
    spark.sql(f"SELECT COUNT(*) AS papers, MIN(created_date) AS first_paper, "
              f"MAX(created_date) AS last_paper FROM {TABLE}").show(truncate=False)

    print("files on disk, one row per data file:")
    spark.sql(f"""
        SELECT partition, COUNT(*) AS files, SUM(record_count) AS records,
               ROUND(SUM(file_size_in_bytes)/1024/1024, 1) AS mb
        FROM {TABLE}.files GROUP BY partition ORDER BY partition
    """).show(truncate=False)

    os.makedirs(RESULTS, exist_ok=True)
    with open(os.path.join(RESULTS, "iceberg_snapshots.txt"), "w") as fh:
        for s in snaps:
            fh.write(f"{s['snapshot_id']}\t{s['committed_at']}\t{s['operation']}\t{s['added_records']}\n")
        fh.write(f"\nfirst_snapshot={first_snapshot}\n")
        fh.write(f"rows_at_first_snapshot={old}\nrows_now={now}\n")
    print(f"\nwrote {RESULTS}/iceberg_snapshots.txt")
    print(f"\nFirst snapshot id (use it in the demo): {first_snapshot}")

    spark.stop()


if __name__ == "__main__":
    main()
