"""Part 3 - data quality rules on the artist graph (graph entity dependencies).

The rules use the MusicBrainz artist-artist relations of Part 1 (l_artist_artist)
as directed, labelled pattern edges between the vertices of the graph.

R1  pattern  (a)-[e]->(b), e.relation in {"is person", "artist rename"}
    condition  a.id != b.id
    consequence  a and b are the same artist  ->  repair: merge the vertices
R2  pattern  (m)-[e]->(b), e.relation = "member of band"
    condition  m.country is NULL and b.country is not NULL
    consequence  m.country = b.country  ->  repair: change the property value

Violations are found with motif queries, repaired, then searched again (0 left).
Input: data/processed/graph/{vertices,edges} (part3_build_graph.py).
Output: data/processed/graph/{vertices_repaired,edges_repaired,quality_rules.csv}
"""
import csv
import shutil
from pathlib import Path

from graphframes import GraphFrame
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from spark_session import get_spark

ROOT = Path(__file__).resolve().parents[2]
MBDUMP = ROOT / "data" / "raw" / "mb" / "mbdump"
PROCESSED = ROOT / "data" / "processed"
G = PROCESSED / "graph"

IDENTITY = ["is person", "artist rename"]
MEMBER = "member of band"

L_ARTIST_ARTIST_SCHEMA = StructType([StructField(c, IntegerType()) for c in
                                     ["id", "link", "entity0", "entity1"]])
LINK_SCHEMA = StructType([StructField("id", IntegerType()), StructField("link_type", IntegerType())])
LINK_TYPE_SCHEMA = StructType([
    StructField("id", IntegerType()), StructField("parent", IntegerType()),
    StructField("child_order", IntegerType()), StructField("gid", StringType()),
    StructField("entity_type0", StringType()), StructField("entity_type1", StringType()),
    StructField("name", StringType()),
])

report = []


def log(rule, measure, value):
    report.append({"rule": rule, "measure": measure, "value": value})
    print(f"  {rule:<4} {measure:<52} {value:>8,}")


def read_tsv(spark, name, schema):
    return (spark.read.schema(schema).option("sep", "\t").option("nullValue", "\\N")
            .csv(str(MBDUMP / name)))


def pattern_edges(spark, vertices):
    """Directed MusicBrainz relations (entity0 -> entity1) between graph vertices."""
    link_type = (read_tsv(spark, "link_type", LINK_TYPE_SCHEMA)
                 .filter((F.col("entity_type0") == "artist") & (F.col("entity_type1") == "artist")
                         & F.col("name").isin(IDENTITY + [MEMBER]))
                 .select(F.col("id").alias("link_type"), F.col("name").alias("relation")))
    link = (read_tsv(spark, "link", LINK_SCHEMA).join(F.broadcast(link_type), "link_type")
            .select(F.col("id").alias("link"), "relation"))
    ids = vertices.select(F.col("mb_id"), F.col("id"))
    return (read_tsv(spark, "l_artist_artist", L_ARTIST_ARTIST_SCHEMA).join(link, "link")
            .join(ids.withColumnRenamed("mb_id", "entity0").withColumnRenamed("id", "src"), "entity0")
            .join(ids.withColumnRenamed("mb_id", "entity1").withColumnRenamed("id", "dst"), "entity1")
            .select("src", "dst", "relation"))


def save(df, name):
    shutil.rmtree(G / name, ignore_errors=True)
    df.write.parquet(str(G / name))
    return df.sparkSession.read.parquet(str(G / name))


def r1_violations(vertices, rel):
    g = GraphFrame(vertices.select("id"), rel)
    return g.find("(a)-[e]->(b)").filter(F.col("e.relation").isin(IDENTITY) & (F.col("a.id") != F.col("b.id")))


def r2_violations(vertices, rel):
    g = GraphFrame(vertices.select("id", "name", "country", "listens"), rel)
    return g.find("(m)-[e]->(b)").filter(
        (F.col("e.relation") == MEMBER) & F.col("m.country").isNull() & F.col("b.country").isNotNull())


def main():
    spark = get_spark("DPA-Part3-quality", graphframes=True)
    spark.sparkContext.setLogLevel("WARN")
    spark.sparkContext.setCheckpointDir(str(G / "_checkpoints"))

    vertices = spark.read.parquet(str(G / "vertices")).cache()
    edges = spark.read.parquet(str(G / "edges")).cache()
    n_v, n_e = vertices.count(), edges.count()
    print(f"graph: {n_v:,} vertices, {n_e:,} edges")
    rel = save(pattern_edges(spark, vertices), "tmp_pattern_edges").cache()
    print("pattern edges between graph vertices:")
    rel.groupBy("relation").count().show()

    # ---------------- R1: same artist -> merge the vertices ----------------
    print("R1  (a)-[is person | artist rename]->(b)  =>  a and b are the same artist")
    v1 = r1_violations(vertices, rel).cache()
    log("R1", "violations (matched pairs)", v1.count())
    print("  examples:")
    v1.select(F.col("a.id").alias("a"), F.col("e.relation").alias("relation"), F.col("b.id").alias("b")) \
      .join(vertices.select(F.col("id").alias("a"), F.col("name").alias("a_name")), "a") \
      .join(vertices.select(F.col("id").alias("b"), F.col("name").alias("b_name")), "b") \
      .select("a_name", "relation", "b_name").show(8, truncate=False)

    # groups of vertices that are the same artist (chains a -> b -> c are one group)
    same = v1.select(F.col("a.id").alias("src"), F.col("b.id").alias("dst"))
    ends = same.select(F.col("src").alias("id")).union(same.select(F.col("dst").alias("id"))).distinct()
    groups = GraphFrame(ends, same).connectedComponents().select("id", "component")
    # representative = the most listened vertex of the group
    w = Window.partitionBy("component").orderBy(F.desc("listens"), "id")
    rep = (groups.join(vertices.select("id", "listens"), "id")
           .withColumn("rep", F.first("id").over(w)).select("id", "rep"))
    rep = save(rep, "tmp_r1_representative")
    log("R1", "vertices involved", rep.count())
    log("R1", "groups (one artist each)", rep.select("rep").distinct().count())

    mapping = vertices.select("id").join(rep, "id", "left").withColumn("rep", F.coalesce("rep", "id"))
    merged = (vertices.join(mapping, "id")
              .withColumn("is_rep", F.col("id") == F.col("rep"))
              .groupBy(F.col("rep").alias("id"))
              .agg(F.max(F.when(F.col("is_rep"), F.col("mb_id"))).alias("mb_id"),
                   F.max(F.when(F.col("is_rep"), F.col("name"))).alias("name"),
                   # country of the representative, else the one of another member of the group
                   F.coalesce(F.max(F.when(F.col("is_rep"), F.col("country"))), F.max("country")).alias("country"),
                   F.max(F.when(F.col("is_rep"), F.col("area_name"))).alias("area_name"),
                   F.sum("listens").alias("listens"),
                   # listeners of two names may overlap: the max is a lower bound
                   F.max("listeners").alias("listeners"),
                   F.collect_list("id").alias("merged_ids")))
    merged = merged.withColumn("merged_ids", F.when(F.size("merged_ids") > 1, F.col("merged_ids")))
    log("R1", "vertices removed by the merge", n_v - merged.count())

    m_src = mapping.select(F.col("id").alias("src"), F.col("rep").alias("rs"))
    m_dst = mapping.select(F.col("id").alias("dst"), F.col("rep").alias("rd"))
    redirected = (edges.join(m_src, "src").join(m_dst, "dst")
                  .select(F.least("rs", "rd").alias("src"), F.greatest("rs", "rd").alias("dst"),
                          "label", "weight", "listens"))
    loops = redirected.filter(F.col("src") == F.col("dst")).count()
    redirected = redirected.filter(F.col("src") != F.col("dst"))
    edges1 = (redirected.groupBy("src", "dst", "label")
              .agg(F.sum("weight").alias("weight"), F.sum("listens").alias("listens")))
    log("R1", "edges that became self-loops (dropped)", loops)
    log("R1", "parallel edges merged after the merge", redirected.count() - edges1.count())

    vertices1 = save(merged, "tmp_r1_vertices").cache()
    edges1 = save(edges1, "tmp_r1_edges").cache()
    rel1 = (rel.join(m_src, "src").join(m_dst, "dst")
            .select(F.col("rs").alias("src"), F.col("rd").alias("dst"), "relation"))
    rel1 = save(rel1.filter(F.col("src") != F.col("dst")), "tmp_r1_pattern_edges").cache()
    log("R1", "violations left after the repair", r1_violations(vertices1, rel1).count())

    # ---------------- R2: a member gets the country of its band ----------------
    print("\nR2  (m)-[member of band]->(b), m.country NULL, b.country not NULL  =>  m.country = b.country")
    v2 = r2_violations(vertices1, rel1).cache()
    log("R2", "violations (member-band pairs)", v2.count())
    log("R2", "members without country", v2.select("m.id").distinct().count())
    cand = (v2.select(F.col("m.id").alias("id"), F.col("b.country").alias("band_country"),
                      F.col("b.listens").alias("band_listens"))
            .groupBy("id", "band_country").agg(F.count("*").alias("bands"),
                                               F.sum("band_listens").alias("band_listens")))
    conflicts = cand.groupBy("id").count().filter("count > 1").count()
    log("R2", "members whose bands have several countries", conflicts)
    # most frequent band country, ties broken by the most listened bands
    w2 = Window.partitionBy("id").orderBy(F.desc("bands"), F.desc("band_listens"), "band_country")
    fix = cand.withColumn("r", F.row_number().over(w2)).filter("r = 1").select("id", "band_country")
    vertices2 = (vertices1.join(fix, "id", "left")
                 .withColumn("country_source", F.when(F.col("band_country").isNotNull(), F.lit("R2 band"))
                             .when(F.col("country").isNotNull(), F.lit("MusicBrainz area")))
                 .withColumn("country", F.coalesce("country", "band_country")).drop("band_country"))
    vertices2 = save(vertices2, "vertices_repaired").cache()
    log("R2", "countries filled", vertices2.filter(F.col("country_source") == "R2 band").count())
    log("R2", "violations left after the repair", r2_violations(vertices2, rel1).count())

    # not a violation: a member and its band can come from different countries
    g = GraphFrame(vertices2.select("id", "country"), rel1)
    diff = g.find("(m)-[e]->(b)").filter((F.col("e.relation") == MEMBER) & F.col("m.country").isNotNull()
                                         & F.col("b.country").isNotNull()
                                         & (F.col("m.country") != F.col("b.country"))).count()
    print(f"\n  (kept as is: {diff:,} member-band pairs with two different known countries,"
          f" e.g. a foreign member of a band)")

    edges1.write.mode("overwrite").parquet(str(G / "edges_repaired"))
    n_v2, n_e2 = vertices2.count(), edges1.count()
    print(f"\nrepaired graph: {n_v2:,} vertices ({n_v - n_v2:,} merged), {n_e2:,} edges, "
          f"{vertices2.filter(F.col('country').isNull()).count():,} vertices without country "
          f"(before: {vertices.filter(F.col('country').isNull()).count():,})")

    with open(G / "quality_rules.csv", "w", newline="", encoding="utf-8") as f:
        wr = csv.DictWriter(f, fieldnames=["rule", "measure", "value"])
        wr.writeheader()
        wr.writerows(report)
    for d in ("_checkpoints", "tmp_pattern_edges", "tmp_r1_representative", "tmp_r1_vertices",
              "tmp_r1_edges", "tmp_r1_pattern_edges"):
        shutil.rmtree(G / d, ignore_errors=True)
    print(f"Written to {G}")
    spark.stop()


if __name__ == "__main__":
    main()
