"""TASK 5 — the AI component: turn every abstract into a vector, inside Spark.

This is distributed batch inference. The model is loaded once per executor and
each executor embeds its own partition; nothing is collected onto the driver.

Two methods, so the pipeline does not depend on one library working:

  --method minilm    a pretrained sentence-transformer (all-MiniLM-L6-v2).
                     Better search quality. Needs torch.
  --method word2vec  Spark MLlib's own Word2Vec, trained on these abstracts.
                     No external dependency, trains and runs entirely in Spark.

Reads   hdfs:///arxiv/processed/papers
Writes  hdfs:///arxiv/processed/embeddings   (id, embedding)
        and fills the embedding column of arxiv.db.papers with MERGE INTO

Run:    bash run.sh 05_embed.py --method minilm --limit 20000
        bash run.sh 05_embed.py --method minilm
"""

import argparse
import json
import os
import time

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import ArrayType, FloatType

PROCESSED = "hdfs://localhost:8020/arxiv/processed/papers"
EMB_OUT = "hdfs://localhost:8020/arxiv/processed/embeddings"
W2V_MODEL = "hdfs://localhost:8020/arxiv/processed/word2vec_model"
TABLE = "arxiv.db.papers"
RESULTS = os.path.expanduser("~/Desktop/css439/project/results")

MODEL_NAME = "sentence-transformers/all-MiniLM-L6-v2"


def embed_with_minilm(df, device: str, batch_size: int):
    """A pandas UDF: each executor loads the model once, then embeds its own rows.

    We call transformers directly rather than sentence-transformers. The library
    pulls in torchvision, whose build does not match this torch, and the import
    segfaults. The model and the maths are identical: run MiniLM, average the
    token vectors using the attention mask, normalise to unit length.
    """
    from pyspark.sql.functions import pandas_udf

    @pandas_udf(ArrayType(FloatType()))
    def encode(texts):
        import os as _os
        # Must be set before transformers is imported: otherwise it pulls in
        # TensorFlow, whose build on this machine segfaults on import.
        _os.environ["USE_TF"] = "0"
        _os.environ["TRANSFORMERS_NO_TF"] = "1"
        _os.environ["USE_FLAX"] = "0"

        import pandas as pd
        import torch
        from transformers import AutoModel, AutoTokenizer

        # Spark already runs several executors; letting each one spawn its own
        # thread pool would oversubscribe the CPU and make everything slower.
        torch.set_num_threads(1)

        if not hasattr(encode, "_model"):
            encode._tok = AutoTokenizer.from_pretrained(MODEL_NAME)
            encode._model = AutoModel.from_pretrained(MODEL_NAME).to(device).eval()

        tok, model = encode._tok, encode._model
        items = texts.fillna("").tolist()
        vectors = []

        with torch.no_grad():
            for i in range(0, len(items), batch_size):
                chunk = items[i:i + batch_size]
                enc = tok(chunk, padding=True, truncation=True,
                          max_length=256, return_tensors="pt").to(device)
                hidden = model(**enc).last_hidden_state
                # Mean pooling over real tokens only -- padding must not count.
                mask = enc["attention_mask"].unsqueeze(-1).float()
                pooled = (hidden * mask).sum(1) / mask.sum(1).clamp(min=1e-9)
                # Unit length, so cosine similarity is a plain dot product later.
                pooled = torch.nn.functional.normalize(pooled, p=2, dim=1)
                vectors.extend(pooled.cpu().tolist())

        return pd.Series(vectors)

    return df.withColumn("embedding", encode(F.col("text")))


def embed_with_word2vec(spark, df, dim: int):
    """Spark MLlib Word2Vec: trained on our own abstracts, fully distributed."""
    from pyspark.ml import Pipeline
    from pyspark.ml.feature import Tokenizer, StopWordsRemover, Word2Vec

    tok = Tokenizer(inputCol="text", outputCol="words_raw")
    stop = StopWordsRemover(inputCol="words_raw", outputCol="words")
    w2v = Word2Vec(vectorSize=dim, minCount=5, inputCol="words",
                   outputCol="vec", maxIter=1, seed=42)

    print("  training Word2Vec on the abstracts...")
    model = Pipeline(stages=[tok, stop, w2v]).fit(df)
    # The same pipeline has to embed the search query later, so keep it.
    model.write().overwrite().save(W2V_MODEL)
    print(f"  saved the trained pipeline to {W2V_MODEL}")
    out = model.transform(df)
    # Word2Vec's output is a Vector; the rest of the pipeline wants a plain array.
    to_array = F.udf(lambda v: [float(x) for x in v], ArrayType(FloatType()))
    return out.withColumn("embedding", to_array(F.col("vec")))


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--method", choices=["minilm", "word2vec"], default="minilm")
    ap.add_argument("--limit", type=int, default=0,
                    help="embed only the N most recent papers (0 = all)")
    ap.add_argument("--device", default="cpu", help="cpu or mps")
    ap.add_argument("--batch-size", type=int, default=64)
    ap.add_argument("--dim", type=int, default=384)
    ap.add_argument("--merge", action="store_true",
                    help="also write the vectors into the Iceberg table")
    args = ap.parse_args()

    spark = SparkSession.builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    started = time.time()

    papers = spark.read.parquet(PROCESSED)
    # The model sees title and abstract together: the title carries a lot of
    # signal in a short text, and MiniLM truncates long inputs anyway.
    df = papers.select(
        "id", "created_date",
        F.concat_ws(". ", F.col("title"), F.col("abstract")).alias("text"),
    )
    if args.limit:
        # limit() collapses the result into a single partition, which would run
        # the model on one thread. Spread it back out before embedding.
        df = (df.orderBy(F.col("created_date").desc())
                .limit(args.limit)
                .repartition(spark.sparkContext.defaultParallelism * 2))

    n = df.count()
    print(f"\nembedding {n} papers with {args.method} on {args.device}")

    if args.method == "minilm":
        out = embed_with_minilm(df, args.device, args.batch_size)
    else:
        out = embed_with_word2vec(spark, df, args.dim)

    (out.select("id", "embedding")
        .write.mode("overwrite").parquet(EMB_OUT))

    elapsed = time.time() - started
    written = spark.read.parquet(EMB_OUT).count()
    dim = len(spark.read.parquet(EMB_OUT).first()["embedding"])

    print(f"\n==== embedding report ====")
    print(f"  method        {args.method}")
    print(f"  papers        {written}")
    print(f"  dimensions    {dim}")
    print(f"  seconds       {elapsed:.1f}")
    print(f"  per second    {written / max(elapsed, 1):.0f}")

    if args.merge:
        print("\nwriting the vectors into the Iceberg table (MERGE INTO)...")
        spark.read.parquet(EMB_OUT).createOrReplaceTempView("new_embeddings")
        spark.sql(f"""
            MERGE INTO {TABLE} t
            USING new_embeddings s ON t.id = s.id
            WHEN MATCHED THEN UPDATE SET t.embedding = s.embedding,
                                         t.embedded_at = current_timestamp()
        """)
        filled = spark.sql(
            f"SELECT COUNT(*) AS n FROM {TABLE} WHERE embedding IS NOT NULL"
        ).collect()[0]["n"]
        print(f"  rows in the Iceberg table with an embedding: {filled}")

    os.makedirs(RESULTS, exist_ok=True)
    with open(os.path.join(RESULTS, "embedding_report.json"), "w") as fh:
        json.dump({"method": args.method, "papers": written, "dimensions": dim,
                   "seconds": round(elapsed, 1),
                   "per_second": round(written / max(elapsed, 1), 1),
                   "device": args.device}, fh, indent=2)

    spark.stop()


if __name__ == "__main__":
    main()
