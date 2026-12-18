"""TASK 5 — semantic search, executed as a Spark job.

The search itself is distributed, not something collected onto one machine:

  1. the query is embedded once on the driver
  2. the query vector is BROADCAST to every executor
  3. each executor computes cosine similarity for its own partition
  4. only the top matches come back to the driver

Every query is also run as plain keyword search, so the difference between
matching words and matching meaning is visible side by side.

Run:  bash run.sh 06_search.py
      bash run.sh 06_search.py --query "training models when labelled data is scarce"
"""

import argparse
import os
import textwrap

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import FloatType

PROCESSED = "hdfs://localhost:8020/arxiv/processed/papers"
EMB = "hdfs://localhost:8020/arxiv/processed/embeddings"
RESULTS = os.path.expanduser("~/Desktop/css439/project/results")
MODEL_NAME = "sentence-transformers/all-MiniLM-L6-v2"
W2V_MODEL = "hdfs://localhost:8020/arxiv/processed/word2vec_model"

# Queries chosen so that the words in the question do NOT appear in the
# papers we hope to find. That is the whole point of semantic search.
DEMO_QUERIES = [
    "training models when labelled data is scarce",
    "making neural networks run on phones and small devices",
    "can we trust what a model says about its own reasoning",
]


def embed_query(spark, text: str, method: str, device: str = "cpu"):
    """Turn the question into a vector with the SAME model the papers used."""
    if method == "word2vec":
        from pyspark.ml import PipelineModel
        model = PipelineModel.load(W2V_MODEL)
        row = spark.createDataFrame([(text,)], ["text"])
        vec = model.transform(row).select("vec").first()["vec"]
        return [float(x) for x in vec]

    import os
    os.environ["USE_TF"] = "0"
    os.environ["TRANSFORMERS_NO_TF"] = "1"
    import torch
    from transformers import AutoModel, AutoTokenizer
    tok = AutoTokenizer.from_pretrained(MODEL_NAME)
    mdl = AutoModel.from_pretrained(MODEL_NAME).to(device).eval()
    with torch.no_grad():
        enc = tok([text], padding=True, truncation=True,
                  max_length=256, return_tensors="pt").to(device)
        hidden = mdl(**enc).last_hidden_state
        mask = enc["attention_mask"].unsqueeze(-1).float()
        pooled = (hidden * mask).sum(1) / mask.sum(1).clamp(min=1e-9)
        pooled = torch.nn.functional.normalize(pooled, p=2, dim=1)
    return [float(x) for x in pooled[0]]


def semantic_search(spark, joined, query_vec, k: int):
    """Cosine similarity computed inside every partition."""
    from pyspark.sql.functions import pandas_udf

    # Broadcast: the vector is shipped to each executor once, not once per row.
    bc = spark.sparkContext.broadcast(query_vec)

    @pandas_udf(FloatType())
    def cosine(embeddings):
        import numpy as np
        import pandas as pd
        q = np.asarray(bc.value, dtype=np.float32)
        qn = float(np.linalg.norm(q)) or 1.0
        out = []
        for v in embeddings:
            if v is None:
                out.append(0.0)
                continue
            a = np.asarray(v, dtype=np.float32)
            an = float(np.linalg.norm(a))
            # Dividing by both norms works whichever method produced the
            # vectors: MiniLM's are already unit length, Word2Vec's are not.
            out.append(float(a @ q) / (an * qn) if an else 0.0)
        return pd.Series(out)

    return (joined
            .withColumn("score", cosine(F.col("embedding")))
            .orderBy(F.col("score").desc())
            .limit(k))


def keyword_search(papers, query: str, k: int):
    """The baseline: papers containing the query's words."""
    words = [w for w in query.lower().split() if len(w) > 3]
    cond = None
    for w in words:
        c = F.lower(F.concat_ws(" ", F.col("title"), F.col("abstract"))).contains(w)
        cond = c if cond is None else (cond & c)
    hits = papers.filter(cond) if cond is not None else papers.limit(0)
    return hits.limit(k), words


def show(rows, title, fh):
    line = "\n" + "=" * 78 + f"\n{title}\n" + "=" * 78
    print(line); fh.write(line + "\n")
    if not rows:
        print("  (nothing found)"); fh.write("  (nothing found)\n"); return
    for i, r in enumerate(rows, 1):
        score = f"{r['score']:.3f}  " if "score" in r.asDict() else ""
        head = f"{i:2d}. {score}{r['title'][:90]}"
        cats = f"      {r['primary_category']}   {r['created_date']}"
        body = textwrap.fill(r["abstract"][:220] + "...", 76,
                             initial_indent="      ", subsequent_indent="      ")
        for t in (head, cats, body, ""):
            print(t); fh.write(t + "\n")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--query", action="append", help="repeatable")
    ap.add_argument("--k", type=int, default=5)
    ap.add_argument("--device", default="cpu")
    ap.add_argument("--method", choices=["minilm", "word2vec"],
                    default="word2vec")
    args = ap.parse_args()
    queries = args.query or DEMO_QUERIES

    spark = SparkSession.builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    papers = spark.read.parquet(PROCESSED)
    emb = spark.read.parquet(EMB)
    joined = (papers.join(emb, "id")
                    .select("id", "title", "abstract", "primary_category",
                            "created_date", "embedding"))
    joined.cache()
    n = joined.count()
    print(f"searching over {n} papers that have an embedding")

    os.makedirs(RESULTS, exist_ok=True)
    with open(os.path.join(RESULTS, "search_examples.txt"), "w") as fh:
        fh.write(f"Semantic search over {n} arXiv papers\n")
        for q in queries:
            fh.write("\n\n" + "#" * 78 + f"\nQUERY: {q}\n" + "#" * 78 + "\n")
            print("\n\n" + "#" * 78 + f"\nQUERY: {q}\n" + "#" * 78)

            qvec = embed_query(spark, q, args.method, args.device)
            sem = semantic_search(spark, joined, qvec, args.k).collect()
            show(sem, "SEMANTIC SEARCH — matches by meaning", fh)

            kw, words = keyword_search(papers, q, args.k)
            kw_rows = kw.select("title", "abstract", "primary_category",
                                "created_date").collect()
            show(kw_rows,
                 f"KEYWORD SEARCH — papers containing all of: {', '.join(words)}", fh)

            total_kw = papers.filter(
                F.lower(F.concat_ws(" ", F.col("title"), F.col("abstract")))
                 .contains(words[0]) if words else F.lit(False)).count() if words else 0
            note = (f"\n  keyword search found {len(kw_rows)} papers containing every "
                    f"query word; semantic search ranked all {n} by meaning.")
            print(note); fh.write(note + "\n")

    print(f"\nwrote {RESULTS}/search_examples.txt")
    spark.stop()


if __name__ == "__main__":
    main()
