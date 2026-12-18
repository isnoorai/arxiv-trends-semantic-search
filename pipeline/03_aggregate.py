"""TASK 3, step 2 — aggregate the cleaned data with Spark SQL.

Reads   hdfs:///arxiv/processed/papers
Writes  results/*.csv   small tables the charts and the report are built from

Every number the report quotes comes from here, so the report can be
regenerated from the data instead of being typed by hand.

Run:    bash run.sh 03_aggregate.py
"""

import csv
import os

from pyspark.sql import SparkSession, functions as F

PROCESSED = "hdfs://localhost:8020/arxiv/processed/papers"
RESULTS = os.path.expanduser("~/Desktop/css439/project/results")

# The areas we track by name. Everything else is folded into "other", so the
# charts stay readable and the shares still add up to 100%.
TRACKED = {
    "cs.LG": "Machine learning",
    "cs.AI": "Artificial intelligence",
    "cs.CV": "Computer vision",
    "cs.CL": "Computation and language",
    "cs.RO": "Robotics",
    "cs.CR": "Cryptography and security",
    "cs.SE": "Software engineering",
    "cs.DC": "Distributed computing",
    "cs.IR": "Information retrieval",
    "cs.NI": "Networking",
}


def save(rows, header, name):
    """Write one small result table to results/<name>.csv."""
    os.makedirs(RESULTS, exist_ok=True)
    path = os.path.join(RESULTS, name)
    with open(path, "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(header)
        w.writerows(rows)
    print(f"  wrote {path}  ({len(rows)} rows)")


def main() -> None:
    spark = SparkSession.builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    papers = spark.read.parquet(PROCESSED)
    papers.createOrReplaceTempView("papers")
    total = papers.count()
    print(f"\nloaded {total} cleaned papers\n")

    # 1. Papers per month -- the headline time series.
    rows = spark.sql("""
        SELECT month, COUNT(*) AS papers, ROUND(AVG(n_authors), 2) AS avg_authors
        FROM papers
        GROUP BY month
        ORDER BY month
    """).collect()
    save([(r["month"], r["papers"], r["avg_authors"]) for r in rows],
         ["month", "papers", "avg_authors"], "papers_per_month.csv")

    # 2. Papers per year.
    rows = spark.sql("""
        SELECT year,
               COUNT(*)                        AS papers,
               ROUND(AVG(n_authors), 2)        AS avg_authors,
               ROUND(AVG(abstract_len), 0)     AS avg_abstract_chars,
               SUM(CASE WHEN is_cs_primary THEN 1 ELSE 0 END) AS cs_primary,
               SUM(CASE WHEN doi IS NOT NULL THEN 1 ELSE 0 END) AS with_doi
        FROM papers GROUP BY year ORDER BY year
    """).collect()
    save([tuple(r) for r in rows],
         ["year", "papers", "avg_authors", "avg_abstract_chars", "cs_primary", "with_doi"],
         "papers_per_year.csv")

    # 3. Category by year, as a SHARE of that year's papers.
    #    Shares, not raw counts: arXiv as a whole is growing, so counting
    #    papers makes every single area look like it is expanding.
    #    One paper sits in several categories, so we explode first.
    exploded = (papers
                .select("id", "year", F.explode("cs_categories").alias("category"))
                .dropDuplicates(["id", "year", "category"]))
    exploded.createOrReplaceTempView("paper_category")

    rows = spark.sql("""
        WITH per_year AS (SELECT year, COUNT(DISTINCT id) AS year_papers
                          FROM paper_category GROUP BY year),
             counts   AS (SELECT year, category, COUNT(*) AS papers
                          FROM paper_category GROUP BY year, category)
        SELECT c.year, c.category, c.papers,
               ROUND(100.0 * c.papers / p.year_papers, 2) AS pct_of_year
        FROM counts c JOIN per_year p ON c.year = p.year
        WHERE c.papers >= 100
        ORDER BY c.year, c.papers DESC
    """).collect()
    save([tuple(r) for r in rows],
         ["year", "category", "papers", "pct_of_year"], "category_by_year.csv")

    # 4. Which areas grew and which shrank, first year against last.
    rows = spark.sql("""
        WITH per_year AS (SELECT year, COUNT(DISTINCT id) AS year_papers
                          FROM paper_category GROUP BY year),
             counts   AS (SELECT year, category, COUNT(*) AS papers
                          FROM paper_category GROUP BY year, category),
             shares   AS (SELECT c.year, c.category,
                                 100.0 * c.papers / p.year_papers AS pct
                          FROM counts c JOIN per_year p ON c.year = p.year)
        SELECT a.category,
               ROUND(a.pct, 2)            AS pct_2022,
               ROUND(b.pct, 2)            AS pct_2026,
               ROUND(b.pct - a.pct, 2)    AS change_pp
        FROM shares a JOIN shares b
          ON a.category = b.category AND a.year = 2022 AND b.year = 2026
        WHERE a.pct >= 0.5
        ORDER BY change_pp DESC
    """).collect()
    save([tuple(r) for r in rows],
         ["category", "pct_2022", "pct_2026", "change_pp"], "category_growth.csv")

    # 5. Collaboration: how team size changes over time.
    rows = spark.sql("""
        SELECT year,
               ROUND(AVG(n_authors), 2) AS mean_authors,
               PERCENTILE_APPROX(n_authors, 0.5)  AS median_authors,
               PERCENTILE_APPROX(n_authors, 0.9)  AS p90_authors,
               MAX(n_authors)                     AS max_authors,
               SUM(CASE WHEN n_authors = 1 THEN 1 ELSE 0 END) AS solo_papers
        FROM papers GROUP BY year ORDER BY year
    """).collect()
    save([tuple(r) for r in rows],
         ["year", "mean_authors", "median_authors", "p90_authors", "max_authors", "solo_papers"],
         "authors_per_year.csv")

    # 6. Cross-listing: how much of "CS" is not primarily CS.
    rows = spark.sql("""
        SELECT year,
               COUNT(*) AS papers,
               SUM(CASE WHEN is_cs_primary THEN 1 ELSE 0 END) AS cs_primary,
               ROUND(100.0 * SUM(CASE WHEN NOT is_cs_primary THEN 1 ELSE 0 END)
                     / COUNT(*), 2) AS pct_cross_listed
        FROM papers GROUP BY year ORDER BY year
    """).collect()
    save([tuple(r) for r in rows],
         ["year", "papers", "cs_primary", "pct_cross_listed"], "cross_listing.csv")

    # 7. Overall top categories, for the report's summary table.
    rows = spark.sql("""
        SELECT category, COUNT(*) AS papers
        FROM paper_category GROUP BY category
        ORDER BY papers DESC LIMIT 20
    """).collect()
    save([(r["category"], r["papers"], TRACKED.get(r["category"], "")) for r in rows],
         ["category", "papers", "name"], "top_categories.csv")

    print(f"\ndone. {total} papers summarised into {RESULTS}/")
    spark.stop()


if __name__ == "__main__":
    main()
