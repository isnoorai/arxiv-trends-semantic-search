# Research Trend Analytics and Semantic Search on arXiv Scientific Papers

**What this project shows:** an end-to-end big data pipeline on a real two-node Hadoop cluster,
from collecting 645K research papers through a public API to trend analytics and semantic search.

![Share of top CS categories by year](results/figures/02_category_share.png)

## Highlights

- **Data collection:** 682,154 records harvested from the arXiv OAI-PMH API (58 monthly files, 3.2 GB), 645,872 clean computer-science papers, Jan 2022 – Oct 2026.
- **Storage:** HDFS on two laptops with replication factor 2. When one DataNode failed mid-job, Spark finished from the surviving replica with no data loss.
- **Processing:** cleaning and aggregation in Apache Spark (DataFrames, Spark SQL); tables in Apache Iceberg with snapshots, time travel and schema evolution.
- **Finding:** cs.AI grew from 17.5% to 30.8% of CS papers between 2022 and 2026, while machine learning and computer vision lost share despite growing in absolute numbers.
- **Semantic search:** Word2Vec trained inside Spark on our own abstracts, 734 papers/sec vs 7/sec for MiniLM (~15 min vs ~25 h for the full corpus). For the query *"can we trust what a model says about its own reasoning"*, keyword search finds 0 papers; semantic search returns on-topic papers (cosine 0.70–0.72).
- **Scaling experiment:** up to 2.08× speed-up with 4 executors on the full dataset.

Tech: Python, Apache Spark 4.1, Hadoop HDFS 3.4+, Apache Iceberg, Spark MLlib (Word2Vec), Hugging Face transformers (MiniLM), pandas, Matplotlib.

The raw data (`raw/`, 3.2 GB) is not in this repository; `harvest_arxiv.py` downloads it again.

---

CSS 439 Distributed Big Data Systems, SDU, Fall 2026.
Authors: Nuraiym Aidaraly, Rauza Ramazanova. Instructor: Kamila Orynbekova.

End-to-end pipeline:

    arXiv OAI-PMH API -> HDFS (2 DataNodes) -> Spark -> Iceberg -> Word2Vec embeddings / semantic search -> results

Corpus: 682,154 records harvested, 645,872 clean computer-science papers,
January 2022 - October 2026.

The full write-up is in `report/report.pdf` (LaTeX source: `report/report.tex`).

## Layout

    project/
      harvest_arxiv.py        harvester (arXiv OAI-PMH, standard library only)
      pipeline/               the numbered pipeline steps, run in order
      results/                CSV tables, JSON reports and figures/ (12 PNG)
      report/                 report.tex / report.pdf
    cluster/
      cluster_master.sh       NameNode + DataNode machine (laptop A)
      cluster_worker.sh       second DataNode (laptop B)

## What each step does, and which course task it covers

| Step | Script | Reads -> writes | Task |
|---|---|---|---|
| harvest | `harvest_arxiv.py` | arXiv API -> `raw/arxiv/*.jsonl` (58 files) | 2 |
| 01 | `01_ingest.sh` | local files -> `hdfs:///arxiv/raw` | 2 |
| 02 | `02_clean.py` | `raw` -> `hdfs:///arxiv/processed/papers` (Parquet by year) | 3 |
| 03 | `03_aggregate.py` | `papers` -> 7 summary CSV tables in `results/` | 3 |
| 04 | `04_iceberg.py` | `papers` -> Iceberg table; snapshots, time travel, schema evolution | 4 |
| 05 | `05_embed.py` | `papers` -> `processed/embeddings`, `processed/word2vec_model` | 5 |
| 06 | `06_search.py` | `embeddings` -> semantic vs keyword search | 5 |
| 07 | `07_experiment.sh` | nine timed runs -> `results/scaling_experiment.csv` | 3, 6 |
| 08 | `08_charts.py` | the CSV tables -> figures 01-06 | 6 |
| 09 | `09_paper_figures.py` | the CSV tables -> figures 07-12 | 6 |
| 10 | `10_paper_queries.py` | `papers` -> extra CSV tables in `results/paper/` (optional) | 6 |

All core processing is Apache Spark (DataFrames and Spark SQL). Pandas and
Matplotlib are used only in steps 08 and 09 to draw the final figures from the
small result CSV files.

The seven summary tables (step 03): `papers_per_year`, `papers_per_month`,
`top_categories`, `category_by_year`, `category_growth`, `authors_per_year`,
`cross_listing`.

## Requirements

Tested on macOS (Apple silicon).

- Java 17 (Temurin)
- Apache Spark 4.1.2 (prebuilt for Hadoop 3)
- Hadoop 3.5.0 (laptop A) and 3.4.1 (laptop B); any 3.4+ works, the versions may differ
- Python 3 with `pyspark`-compatible environment, `matplotlib`, `numpy`, `pandas`
- For the MiniLM comparison only: `torch` and `transformers`

Paths: the scripts assume the project lives at `~/Desktop/css439/project` and
Spark at `~/Desktop/css439/spark/spark-4.1.2-bin-hadoop3`. They are set in one
place, `pipeline/00_env.sh`; edit `SPARK_HOME` and `PROJECT_DIR` there if yours
differ. Step 08 has the results path as a constant at the top of the file.

`00_env.sh` also sets `SPARK_LOCAL_IP=127.0.0.1` (so a Wi-Fi change cannot kill a
long job) and `USE_TF=0` (so `transformers` does not import a crashing
TensorFlow build). The HDFS address is read from the live Hadoop configuration.

## Running it

### 1. Bring up HDFS

Single machine: start HDFS as usual (`hdfs namenode`, `hdfs datanode`).

Two machines (what we ran): put both laptops on the **same** network. University
Wi-Fi blocks device-to-device traffic, so we used a phone hotspot.

    # laptop A (NameNode, DataNode, Spark driver)
    bash cluster/cluster_master.sh up
    bash cluster/cluster_master.sh report         # note this machine's IP

    # laptop B (DataNode only), using laptop A's IP
    MASTER_IP=<ip of laptop A> bash cluster/cluster_worker.sh up

    # back on laptop A
    bash cluster/cluster_master.sh spread         # a copy of every block on both
    bash cluster/cluster_master.sh report         # expect: Live datanodes (2)
    hdfs fsck /                                   # expect: Average block replication 2.0

Turn off sleep on both laptops, otherwise a DataNode drops out mid-run. Neither
script uses SSH: they start only the daemons that run on their own machine.
`cluster_master.sh down` returns HDFS to localhost-only.

### 2. Harvest (about one night; skip if `raw/arxiv/` is already filled)

    cd project
    python3 harvest_arxiv.py 2022-01 2026-10

One month per file; finished months are skipped, so it can be stopped and
resumed. Three seconds between requests, as arXiv asks.

### 3. Run the pipeline

    cd project/pipeline
    bash 01_ingest.sh
    bash run.sh 02_clean.py
    bash run.sh 03_aggregate.py
    bash run.sh 04_iceberg.py
    bash run.sh 05_embed.py --method word2vec      # all 645,872 papers, ~15 min
    bash run.sh 06_search.py --method word2vec
    bash 07_experiment.sh                          # the nine timed runs
    python3 08_charts.py
    cd .. && python3 pipeline/09_paper_figures.py  # run from project/

Steps 02-06 and 10 go through `run.sh`, which builds the `spark-submit` command
(Iceberg package, catalog, memory). Parallelism is set with `EXECUTORS`, for
example `EXECUTORS=2 bash run.sh 02_clean.py --fraction 0.5`.

The MiniLM comparison: `bash run.sh 05_embed.py --method minilm --limit 5000`.
It is a quality comparison on a sample; on a laptop CPU it runs at about 7
papers per second, so the full corpus would take about 25 hours.

A live demo query:

    bash run.sh 06_search.py --method word2vec \
      --query "can we trust what a model says about its own reasoning"

## The experiment (step 07)

The same cleaning job is run on 10%, 50% and 100% of the data with 1, 2 and 4
executors, writing to a scratch path in HDFS so the real data is never touched.
Result (clean stage, seconds):

| Data | 1 executor | 2 executors | 4 executors |
|---|---|---|---|
| 10% (64,527 records) | 11.4 | 8.4 | 7.8 |
| 50% (323,267 records) | 28.5 | 17.9 | 15.5 |
| 100% (645,872 records) | 51.6 | 31.5 | 24.8 |

Speed-up at 4 executors: 1.46x, 1.84x, 2.08x. The executors share one laptop,
so this measures multi-core parallelism; HDFS itself spans both machines.

## Where things are in HDFS

| Path | Contents |
|---|---|
| `/arxiv/raw` | 58 monthly JSON Lines files, unmodified |
| `/arxiv/processed/papers` | cleaned Parquet, partitioned by year |
| `/arxiv/processed/embeddings` | `id`, `embedding` for every paper |
| `/arxiv/processed/word2vec_model` | the trained Word2Vec pipeline |
| `/arxiv/warehouse` | Iceberg tables |

Load the trained model:

    from pyspark.ml import PipelineModel
    m = PipelineModel.load("hdfs://localhost:8020/arxiv/processed/word2vec_model")
    m.stages[-1].findSynonyms("transformer", 5).show()

## Known limitations

arXiv is preprints, not peer-reviewed publications. 2026 covers January to
October only. Category tags are chosen by authors. The cluster has two nodes and
the Spark executors all run on one of them. Search quality was shown by example,
not measured against a labelled relevance set. See the report, Section 6.
