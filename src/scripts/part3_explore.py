"""Part 3 - exploration of the repaired artist graph.

The graph is undirected: each pair is stored once (src < dst). For GraphFrames
it is made symmetric (one edge in each direction), so in-degree = out-degree =
number of neighbours. Computed here:
  - in/out degrees and the degree distribution, most connected artists
  - connected components (sizes, giant component, countries it covers)
  - motifs: international triangles, and bridge chains (a)-(b)-(c) where a and c
    come from two different countries and are not linked to each other
  - the country pairs linked most often
Input: data/processed/graph/{vertices_repaired,edges_repaired}
Output: data/processed/graph/explore/*.csv
"""
import shutil
from pathlib import Path

from graphframes import GraphFrame
from pyspark.sql import functions as F

from spark_session import get_spark

ROOT = Path(__file__).resolve().parents[2]
G = ROOT / "data" / "processed" / "graph"
OUT = G / "explore"


def to_csv(df, name):
    df.toPandas().to_csv(OUT / f"{name}.csv", index=False)


def main():
    spark = get_spark("DPA-Part3-explore", graphframes=True)
    spark.sparkContext.setLogLevel("WARN")
    spark.sparkContext.setCheckpointDir(str(G / "tmp_checkpoints"))
    shutil.rmtree(OUT, ignore_errors=True)
    OUT.mkdir(parents=True)

    v = spark.read.parquet(str(G / "vertices_repaired")).select("id", "name", "country", "listens").cache()
    e = spark.read.parquet(str(G / "edges_repaired")).cache()
    # one undirected edge per pair (a pair can have both labels), then both directions
    pairs = e.groupBy("src", "dst").agg(F.collect_set("label").alias("labels"), F.sum("weight").alias("weight"))
    sym = pairs.union(pairs.select(F.col("dst").alias("src"), F.col("src").alias("dst"), "labels", "weight")).cache()
    g = GraphFrame(v, sym)
    n_v, n_pairs = v.count(), pairs.count()
    print(f"graph: {n_v:,} vertices, {e.count():,} labelled edges, {n_pairs:,} linked pairs "
          f"({sym.count():,} directed edges in the symmetric GraphFrame)")

    # ---------------- degrees ----------------
    deg = g.inDegrees.join(g.outDegrees, "id")
    same = deg.filter(F.col("inDegree") != F.col("outDegree")).count()
    print(f"\nin-degree = out-degree for every vertex: {same == 0}")
    deg = deg.select("id", F.col("inDegree").alias("degree"))
    q = deg.approxQuantile("degree", [0.25, 0.5, 0.75, 0.9, 0.99], 0.0)
    print(f"degree: mean {deg.agg(F.avg('degree')).first()[0]:.2f}, quartiles {q[0]:.0f}/{q[1]:.0f}/{q[2]:.0f}, "
          f"p90 {q[3]:.0f}, p99 {q[4]:.0f}, max {deg.agg(F.max('degree')).first()[0]}")
    dist = (deg.withColumn("bucket", F.when(F.col("degree") <= 5, F.col("degree").cast("string"))
                           .when(F.col("degree") <= 10, F.lit("6-10"))
                           .when(F.col("degree") <= 20, F.lit("11-20"))
                           .when(F.col("degree") <= 50, F.lit("21-50")).otherwise(F.lit(">50")))
            .groupBy("bucket").agg(F.count("*").alias("artists"))
            .withColumn("share", F.round(F.col("artists") / n_v * 100, 2)))
    order = ["1", "2", "3", "4", "5", "6-10", "11-20", "21-50", ">50"]
    in_order = ", ".join(f"'{x}'" for x in order)
    dist = dist.withColumn("o", F.expr(f"array_position(array({in_order}), bucket)")).orderBy("o").drop("o")
    print("degree distribution:")
    dist.show()
    to_csv(dist, "degree_distribution")

    # foreign neighbours = neighbours with a known country different from the artist's own
    nb = (sym.join(v.select(F.col("id").alias("src"), F.col("country").alias("c_src")), "src")
          .join(v.select(F.col("id").alias("dst"), F.col("country").alias("c_dst")), "dst"))
    foreign = (nb.groupBy("src").agg(
        F.sum(F.when(F.col("c_src").isNotNull() & F.col("c_dst").isNotNull()
                     & (F.col("c_src") != F.col("c_dst")), 1).otherwise(0)).alias("foreign_neighbours"),
        F.countDistinct(F.when(F.col("c_dst") != F.col("c_src"), F.col("c_dst"))).alias("foreign_countries"))
        .withColumnRenamed("src", "id"))
    top = (deg.join(v, "id").join(foreign, "id")
           .orderBy(F.desc("degree"), F.desc("listens")).limit(15)
           .select("name", "country", "degree", "foreign_neighbours", "foreign_countries", "listens"))
    print("most connected artists:")
    top.show(truncate=False)
    to_csv(top, "top_degree")

    # ---------------- connected components ----------------
    cc = g.connectedComponents().select("id", "component").cache()
    sizes = cc.groupBy("component").agg(F.count("*").alias("size")).cache()
    n_cc = sizes.count()
    giant = sizes.orderBy(F.desc("size")).first()
    in_giant = cc.filter(F.col("component") == giant["component"]).join(v, "id")
    print(f"\nconnected components: {n_cc:,}; giant component {giant['size']:,} artists "
          f"({giant['size'] / n_v:.1%}), {in_giant.select('country').distinct().count() - 1} countries "
          f"(second largest: {sizes.orderBy(F.desc('size')).collect()[1]['size']:,} artists)")
    comp = (sizes.withColumn("size_class", F.when(F.col("size") == giant["size"], F.lit("giant"))
                             .when(F.col("size") >= 10, F.lit("10+")).otherwise(F.col("size").cast("string")))
            .groupBy("size_class").agg(F.count("*").alias("components"), F.sum("size").alias("artists"))
            .orderBy(F.desc("artists")))
    comp.show()
    to_csv(comp, "components")
    cc.write.mode("overwrite").parquet(str(OUT / "components"))

    # ---------------- motifs ----------------
    # international triangle: three artists linked two by two, from three different countries
    tri = (g.find("(a)-[]->(b); (b)-[]->(c); (c)-[]->(a)")
           .filter((F.col("a.id") < F.col("b.id")) & (F.col("b.id") < F.col("c.id"))).cache())
    n_tri = tri.count()
    known = tri.filter(F.col("a.country").isNotNull() & F.col("b.country").isNotNull() & F.col("c.country").isNotNull())
    n_known = known.count()
    intl = known.filter((F.col("a.country") != F.col("b.country")) & (F.col("b.country") != F.col("c.country"))
                        & (F.col("a.country") != F.col("c.country")))
    mixed = known.filter(~((F.col("a.country") == F.col("b.country")) & (F.col("b.country") == F.col("c.country"))))
    print(f"\ntriangles: {n_tri:,} ({n_known:,} with 3 known countries: {mixed.count():,} with 2+ countries, "
          f"{intl.count():,} with 3 different countries)")
    intl.select(F.col("a.name").alias("a"), F.col("a.country").alias("a_country"),
                F.col("b.name").alias("b"), F.col("b.country").alias("b_country"),
                F.col("c.name").alias("c"), F.col("c.country").alias("c_country")).show(8, truncate=False)

    # bridge chain: b links a and c from two different countries, and a, c are not linked
    chain = (g.find("(a)-[]->(b); (b)-[]->(c); !(a)-[]->(c)")
             .filter((F.col("a.id") < F.col("c.id")) & F.col("a.country").isNotNull() & F.col("c.country").isNotNull()
                     & (F.col("a.country") != F.col("c.country"))).cache())
    n_chain = chain.count()
    bridges = (chain.groupBy(F.col("b.id").alias("id"), F.col("b.name").alias("name"), F.col("b.country").alias("country"))
               .agg(F.count("*").alias("bridge_chains"),
                    F.countDistinct(F.concat_ws("|", F.least("a.country", "c.country"),
                                                F.greatest("a.country", "c.country"))).alias("country_pairs"))
               .orderBy(F.desc("bridge_chains")).cache())
    print(f"bridge chains (a)-(b)-(c), a and c from different countries and not linked: {n_chain:,}, "
          f"through {bridges.count():,} middle artists")
    to_csv(bridges.limit(50), "top_bridge_chains")
    bridges.show(15, truncate=False)

    # ---------------- country pairs ----------------
    cp = (pairs.join(v.select(F.col("id").alias("src"), F.col("country").alias("c1")), "src")
          .join(v.select(F.col("id").alias("dst"), F.col("country").alias("c2")), "dst")
          .filter(F.col("c1").isNotNull() & F.col("c2").isNotNull())
          .withColumn("x", F.least("c1", "c2")).withColumn("y", F.greatest("c1", "c2"))
          .groupBy("x", "y").agg(F.count("*").alias("pairs")).cache())
    total = cp.agg(F.sum("pairs")).first()[0]
    inside = cp.filter(F.col("x") == F.col("y")).agg(F.sum("pairs")).first()[0]
    print(f"\nlinked pairs with two known countries: {total:,}, same country {inside / total:.1%}, "
          f"cross-country {1 - inside / total:.1%}")
    cross = cp.filter(F.col("x") != F.col("y")).orderBy(F.desc("pairs")).limit(15)
    print("most frequent country pairs across borders:")
    cross.show(truncate=False)
    to_csv(cross, "cross_country_pairs")

    shutil.rmtree(G / "tmp_checkpoints", ignore_errors=True)
    print(f"Written to {OUT}")
    spark.stop()


if __name__ == "__main__":
    main()
