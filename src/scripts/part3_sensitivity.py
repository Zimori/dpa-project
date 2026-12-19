"""Part 3 - sensitivity of the results to two modelling choices.

1. weak edge threshold: a co_credit edge needs at least 1, 2 (main model) or 3 recordings
2. edge types: co_credit + mb_relation (main model), co_credit only, mb_relation only

Every variant is built from edges_all (before the threshold) with the same steps
as the main graph: R1 merges, threshold, isolated vertices and components of
fewer than 3 artists removed. Then PageRank, label propagation and bridge scores
are computed as in part3_algorithms.py and compared with the main model.
Output: data/processed/graph/sensitivity.csv
"""
import shutil
from pathlib import Path

from graphframes import GraphFrame
from pyspark.sql import functions as F

from part3_algorithms import scores
from spark_session import get_spark

ROOT = Path(__file__).resolve().parents[2]
G = ROOT / "data" / "processed" / "graph"
TOP = 20

VARIANTS = [  # name, min co_credit weight, edge labels
    ("main: weight >= 2, both labels", 2, ["co_credit", "mb_relation"]),
    ("weight >= 1, both labels", 1, ["co_credit", "mb_relation"]),
    ("weight >= 3, both labels", 3, ["co_credit", "mb_relation"]),
    ("weight >= 2, co_credit only", 2, ["co_credit"]),
    ("mb_relation only", 2, ["mb_relation"]),
]


def base_tables(spark):
    """Vertices with the repairs of the main graph, and edges_all redirected by the R1 merges."""
    rep = spark.read.parquet(str(G / "vertices_repaired"))
    merged = (rep.filter(F.col("merged_ids").isNotNull())
              .select(F.col("id").alias("rep"), F.explode("merged_ids").alias("id")))
    allv = spark.read.parquet(str(G / "vertices_all"))
    cols = ["id", "name", "country", "listens", "listeners"]
    # artists outside the main graph keep their Part 1 attributes
    others = allv.join(rep.select("id"), "id", "left_anti").join(merged.select("id"), "id", "left_anti")
    vertices = rep.select(*cols).unionByName(others.select(*cols))
    m = merged.filter(F.col("id") != F.col("rep"))
    e = (spark.read.parquet(str(G / "edges_all"))
         .join(m.select(F.col("id").alias("src"), F.col("rep").alias("rs")), "src", "left")
         .join(m.select(F.col("id").alias("dst"), F.col("rep").alias("rd")), "dst", "left")
         .select(F.coalesce("rs", "src").alias("a"), F.coalesce("rd", "dst").alias("b"), "label", "weight"))
    edges = (e.filter(F.col("a") != F.col("b"))
             .select(F.least("a", "b").alias("src"), F.greatest("a", "b").alias("dst"), "label", "weight")
             .groupBy("src", "dst", "label").agg(F.sum("weight").alias("weight")))
    return vertices, edges


def variant_graph(spark, vertices, edges, min_w, labels, tmp):
    e = edges.filter(F.col("label").isin(labels)
                     & ((F.col("label") != "co_credit") | (F.col("weight") >= min_w)))
    pairs = e.groupBy("src", "dst").agg(F.sum("weight").alias("weight"))
    ends = pairs.select(F.col("src").alias("id")).union(pairs.select(F.col("dst").alias("id"))).distinct()
    v = vertices.join(ends, "id", "left_semi")
    cc = GraphFrame(v, pairs).connectedComponents()
    size = cc.groupBy("component").agg(F.count("*").alias("size"))
    kept = cc.join(size, "component").filter("size >= 3").select(*vertices.columns)
    pairs = pairs.join(kept.select(F.col("id").alias("src")), "src", "left_semi")
    shutil.rmtree(tmp, ignore_errors=True)
    kept.write.parquet(str(tmp / "v"))
    pairs.write.parquet(str(tmp / "e"))
    v = spark.read.parquet(str(tmp / "v")).cache()
    p = spark.read.parquet(str(tmp / "e"))
    sym = p.union(p.select(F.col("dst").alias("src"), F.col("src").alias("dst"), "weight")).cache()
    return GraphFrame(v, sym)


def summary(spark, g, s):
    n_v, n_e = g.vertices.count(), g.edges.count() // 2
    giant = g.connectedComponents().groupBy("component").count().agg(F.max("count")).first()[0]
    dom = (s.filter(F.col("country").isNotNull()).groupBy("community", "country").count()
           .groupBy("community").agg(F.max("count").alias("main"), F.sum("count").alias("known")))
    t = dom.agg(F.sum("main"), F.sum("known")).first()
    pairs = g.edges.filter(F.col("src") < F.col("dst"))
    c = g.vertices.select("id", "country")
    cp = (pairs.join(c.withColumnRenamed("id", "src").withColumnRenamed("country", "c1"), "src")
          .join(c.withColumnRenamed("id", "dst").withColumnRenamed("country", "c2"), "dst")
          .filter(F.col("c1").isNotNull() & F.col("c2").isNotNull()))
    cross = cp.filter(F.col("c1") != F.col("c2")).count() / cp.count()
    return {"vertices": n_v, "edges": n_e, "giant_share": round(giant / n_v, 3),
            "communities_20plus": s.groupBy("community").count().filter("count >= 20").count(),
            "community_main_country": round(t[0] / t[1], 3),
            "cross_country_edges": round(cross, 3),
            "bridges_3plus": s.filter("foreign_countries >= 3").count(),
            "corr_pagerank_foreign": round(s.stat.corr("pagerank", "foreign_countries"), 3)}


def main():
    spark = get_spark("DPA-Part3-sensitivity", graphframes=True)
    spark.sparkContext.setLogLevel("WARN")
    spark.sparkContext.setCheckpointDir(str(G / "tmp_checkpoints"))
    vertices, edges = base_tables(spark)
    tmp = G / "tmp_sensitivity"
    shutil.rmtree(tmp, ignore_errors=True)
    vertices.write.parquet(str(tmp / "base_v"))
    edges.write.parquet(str(tmp / "base_e"))
    vertices = spark.read.parquet(str(tmp / "base_v")).cache()
    edges = spark.read.parquet(str(tmp / "base_e")).cache()

    rows, tops = [], {}
    for name, min_w, labels in VARIANTS:
        print(f"\n=== {name}")
        g = variant_graph(spark, vertices, edges, min_w, labels, tmp / "variant")
        s = scores(spark, g, 0.15, 20, 10).cache()
        row = {"variant": name, **summary(spark, g, s)}
        top_pr = [r["name"] for r in s.orderBy(F.desc("pagerank")).limit(TOP).collect()]
        top_br = [r["name"] for r in s.orderBy(F.desc("foreign_countries"), F.desc("pagerank")).limit(TOP).collect()]
        if not tops:
            tops = {"pr": set(top_pr), "br": set(top_br)}
        row[f"top{TOP}_pagerank_same_as_main"] = len(tops["pr"] & set(top_pr))
        row[f"top{TOP}_bridges_same_as_main"] = len(tops["br"] & set(top_br))
        row["top5_pagerank"] = ", ".join(top_pr[:5])
        row["top5_bridges"] = ", ".join(top_br[:5])
        for k, val in row.items():
            print(f"  {k:<32} {val}")
        rows.append(row)
        s.unpersist()

    import pandas as pd
    df = pd.DataFrame(rows)
    df.to_csv(G / "sensitivity.csv", index=False)
    with pd.option_context("display.width", 250, "display.max_columns", 30):
        print("\n", df.drop(columns=["top5_pagerank", "top5_bridges"]).to_string(index=False))
    shutil.rmtree(tmp, ignore_errors=True)
    shutil.rmtree(G / "tmp_checkpoints", ignore_errors=True)
    print(f"Written to {G / 'sensitivity.csv'}")
    spark.stop()


if __name__ == "__main__":
    main()
