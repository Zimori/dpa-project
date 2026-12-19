"""Part 3 - graph algorithms on the repaired artist graph.

  PageRank           centrality of each artist (reset probability 0.15, 20 iterations).
                     GraphFrames' PageRank ignores edge weights: weak co-credits were
                     removed before (min 2 recordings), so every kept edge is a link
                     supported by several records.
  Label propagation  communities of artists that mostly work with each other
                     (10 iterations); we measure how much a community is one country.
  Bridge score       for each artist: number of foreign countries among its neighbours
                     and share of its neighbours in another community.
Input: data/processed/graph/{vertices_repaired,edges_repaired}
Output: data/processed/graph/artist_scores (one row per artist) and algorithms/*.csv
Usage: python part3_algorithms.py [--reset 0.15] [--iter 20] [--lpa-iter 10]
"""
import argparse
import shutil
from pathlib import Path

from graphframes import GraphFrame
from pyspark.sql import Window
from pyspark.sql import functions as F

from spark_session import get_spark

ROOT = Path(__file__).resolve().parents[2]
G = ROOT / "data" / "processed" / "graph"
OUT = G / "algorithms"


def to_csv(df, name):
    df.toPandas().to_csv(OUT / f"{name}.csv", index=False)


def symmetric_graph(spark, vertices_dir="vertices_repaired", edges_dir="edges_repaired"):
    """Undirected graph as a GraphFrame: one edge in each direction per linked pair."""
    v = spark.read.parquet(str(G / vertices_dir)).select("id", "name", "country", "listens", "listeners")
    pairs = spark.read.parquet(str(G / edges_dir)).groupBy("src", "dst").agg(F.sum("weight").alias("weight"))
    sym = pairs.union(pairs.select(F.col("dst").alias("src"), F.col("src").alias("dst"), "weight"))
    return GraphFrame(v.cache(), sym.cache())


def scores(spark, g, reset, iters, lpa_iter):
    """PageRank, community and bridge measures, one row per artist."""
    pr = g.pageRank(resetProbability=reset, maxIter=iters).vertices.select("id", "pagerank")
    com = g.labelPropagation(maxIter=lpa_iter).select("id", F.col("label").alias("community"))
    v = g.vertices.join(pr, "id").join(com, "id")
    nb = (g.edges.join(v.select(F.col("id").alias("src"), F.col("country").alias("c_src"),
                                F.col("community").alias("k_src")), "src")
          .join(v.select(F.col("id").alias("dst"), F.col("country").alias("c_dst"),
                         F.col("community").alias("k_dst")), "dst"))
    foreign = F.col("c_src").isNotNull() & F.col("c_dst").isNotNull() & (F.col("c_src") != F.col("c_dst"))
    per = nb.groupBy(F.col("src").alias("id")).agg(
        F.count("*").alias("degree"),
        F.sum(F.when(foreign, 1).otherwise(0)).alias("foreign_neighbours"),
        F.countDistinct(F.when(foreign, F.col("c_dst"))).alias("foreign_countries"),
        F.sum(F.when(F.col("k_src") != F.col("k_dst"), 1).otherwise(0)).alias("other_community_neighbours"))
    return (v.join(per, "id")
            .withColumn("foreign_share", F.col("foreign_neighbours") / F.col("degree"))
            .withColumn("cross_community_share", F.col("other_community_neighbours") / F.col("degree")))


def main():
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    p.add_argument("--reset", type=float, default=0.15, help="PageRank reset probability")
    p.add_argument("--iter", type=int, default=20, help="PageRank iterations")
    p.add_argument("--lpa-iter", type=int, default=10, help="label propagation iterations")
    args = p.parse_args()

    spark = get_spark("DPA-Part3-algorithms", graphframes=True)
    spark.sparkContext.setLogLevel("WARN")
    spark.sparkContext.setCheckpointDir(str(G / "tmp_checkpoints"))
    shutil.rmtree(OUT, ignore_errors=True)
    OUT.mkdir(parents=True)

    g = symmetric_graph(spark)
    s = scores(spark, g, args.reset, args.iter, args.lpa_iter)
    shutil.rmtree(G / "artist_scores", ignore_errors=True)
    s.write.parquet(str(G / "artist_scores"))
    s = spark.read.parquet(str(G / "artist_scores")).cache()
    n = s.count()
    print(f"artists scored: {n:,}  (PageRank reset {args.reset}, {args.iter} iterations; "
          f"label propagation {args.lpa_iter} iterations)")

    cols = ["name", "country", "degree", "foreign_countries", "foreign_share", "cross_community_share", "listens"]
    top_pr = s.orderBy(F.desc("pagerank")).select(F.round("pagerank", 2).alias("pagerank"), *cols).limit(20)
    print("\nPageRank - most central artists:")
    top_pr.show(truncate=False)
    to_csv(top_pr, "top_pagerank")

    # ---------------- communities ----------------
    sizes = s.groupBy("community").agg(F.count("*").alias("size"))
    big = sizes.filter("size >= 20")
    dom = (s.filter(F.col("country").isNotNull()).groupBy("community", "country").count()
           .withColumn("r", F.row_number().over(Window.partitionBy("community").orderBy(F.desc("count"), "country"))))
    known = s.filter(F.col("country").isNotNull()).groupBy("community").agg(
        F.count("*").alias("with_country"), F.countDistinct("country").alias("countries"))
    purity = (dom.filter("r = 1").select("community", F.col("country").alias("main_country"),
                                          F.col("count").alias("main_count"))
              .join(known, "community").join(sizes, "community")
              .withColumn("purity", F.round(F.col("main_count") / F.col("with_country"), 3)))
    n_com = sizes.count()
    print(f"\nlabel propagation: {n_com:,} communities, {big.count():,} with 20+ artists "
          f"({big.agg(F.sum('size')).first()[0]:,} artists)")
    tot = purity.agg(F.sum("main_count"), F.sum("with_country")).first()
    big_p = purity.filter("size >= 20").agg(F.sum("main_count"), F.sum("with_country")).first()
    print(f"artists in their community's main country: {tot[0] / tot[1]:.1%} overall, "
          f"{big_p[0] / big_p[1]:.1%} in communities of 20+ artists")
    print(f"communities of 20+ artists that are 90%+ one country: "
          f"{purity.filter('size >= 20 AND purity >= 0.9').count()} of {big.count()}")
    top_com = purity.orderBy(F.desc("size")).limit(20).select("community", "size", "main_country", "purity", "countries")
    top_com.show(truncate=False)
    to_csv(purity.orderBy(F.desc("size")), "communities")

    # ---------------- bridges ----------------
    print("bridge artists - most foreign countries among their neighbours:")
    top_b = (s.filter("foreign_countries >= 1")
             .orderBy(F.desc("foreign_countries"), F.desc("pagerank"))
             .select("name", "country", "foreign_countries", "degree", F.round("foreign_share", 2).alias("foreign_share"),
                     F.round("cross_community_share", 2).alias("cross_community_share"),
                     F.round("pagerank", 2).alias("pagerank"))
             .limit(20))
    top_b.show(truncate=False)
    to_csv(top_b, "top_bridges")
    nb = s.filter("foreign_countries >= 3").count()
    print(f"artists linked to 3+ foreign countries: {nb:,} ({nb / n:.1%})")
    print(f"correlation PageRank / foreign countries: {s.stat.corr('pagerank', 'foreign_countries'):.3f}, "
          f"PageRank / degree: {s.stat.corr('pagerank', 'degree'):.3f}")
    # are the central artists also bridges?
    k = 100
    top_k = s.orderBy(F.desc("pagerank")).limit(k)
    print(f"among the top {k} PageRank artists: {top_k.filter('foreign_countries >= 3').count()} "
          f"are linked to 3+ foreign countries; mean foreign share "
          f"{top_k.agg(F.avg('foreign_share')).first()[0]:.2f} vs {s.agg(F.avg('foreign_share')).first()[0]:.2f} overall")

    shutil.rmtree(G / "tmp_checkpoints", ignore_errors=True)
    print(f"Written to {G / 'artist_scores'} and {OUT}")
    spark.stop()


if __name__ == "__main__":
    main()
