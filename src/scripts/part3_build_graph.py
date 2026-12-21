"""Part 3 - builds the artist graph from the Part 1 tables and cleans its structure.

Vertices: the artists listened in Part 1 (MBID, as in artist_clean), with their
origin country, number of listens and number of listeners.
Edges (undirected, stored once with src < dst, label column):
  co_credit    two artists credited together on a listened recording,
               weight = number of distinct recordings
  mb_relation  MusicBrainz artist-artist relation (collaboration, member of band,
               subgroup, supporting musician), weight = number of relations
Cleaning steps (each one counted): dangling edges, self-loops, duplicate and
parallel edges, weak edges, isolated vertices, small components.

Output in data/processed/graph/: vertices, edges, edges_all and vertices_all (before the weak
edge threshold) and cleaning_steps.csv.
Usage: python part3_build_graph.py [--min-weight 2] [--min-component 3]
"""
import argparse
import csv
import glob
import shutil
from pathlib import Path

from graphframes import GraphFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (ArrayType, IntegerType, LongType, StringType,
                               StructField, StructType, TimestampType)

from part2_baseline import PART1_DUMPS
from spark_session import get_spark

ROOT = Path(__file__).resolve().parents[2]
RAW = ROOT / "data" / "raw" / "mb"
MBDUMP = RAW / "mbdump"
PROCESSED = ROOT / "data" / "processed"
OUT = PROCESSED / "graph"
LISTENS = PROCESSED / "listens_clean_part3"    # not listens_clean: Part 1 writes its 12 dumps there

# MusicBrainz artist-artist relations that are musical links between two artists
# (family, teacher, tribute, rename... are not used as edges)
MUSICAL_LINKS = ["collaboration", "member of band", "subgroup", "supporting musician",
                 "instrumental supporting musician", "vocal supporting musician"]

# Same explicit schema as Part 1 for the ListenBrainz dumps
LB_SCHEMA = StructType([
    StructField("listened_at", TimestampType()),
    StructField("created", TimestampType()),
    StructField("user_id", LongType()),
    StructField("recording_msid", StringType()),
    StructField("artist_name", StringType()),
    StructField("artist_credit_id", LongType()),
    StructField("release_name", StringType()),
    StructField("release_mbid", StringType()),
    StructField("recording_name", StringType()),
    StructField("recording_mbid", StringType()),
    StructField("artist_credit_mbids", ArrayType(StringType())),
])
# MusicBrainz TSV dumps: only the first columns are needed
L_ARTIST_ARTIST_SCHEMA = StructType([StructField(c, IntegerType()) for c in
                                     ["id", "link", "entity0", "entity1"]])
LINK_SCHEMA = StructType([StructField("id", IntegerType()), StructField("link_type", IntegerType())])
LINK_TYPE_SCHEMA = StructType([
    StructField("id", IntegerType()), StructField("parent", IntegerType()),
    StructField("child_order", IntegerType()), StructField("gid", StringType()),
    StructField("entity_type0", StringType()), StructField("entity_type1", StringType()),
    StructField("name", StringType()),
])

steps = []          # rows of cleaning_steps.csv


def log_step(step, removed, vertices, edges, note):
    steps.append({"step": step, "removed": removed, "vertices": vertices, "edges": edges, "note": note})
    print(f"  {step:<28} removed {removed:>9,}  ->  {vertices:>9,} vertices  {edges:>9,} edges   ({note})")


def read_tsv(spark, name, schema):
    return (spark.read.schema(schema).option("sep", "\t").option("nullValue", "\\N")
            .csv(str(MBDUMP / name)))


def load_listens_clean(spark):
    """Listens of the 6-8 Oct dumps (same period as the Part 2 history), with the Part 1
    cleaning. After get_data.sh --latest, all the dumps of data/raw/mb are used."""
    path = LISTENS
    if not glob.glob(str(path / "*.parquet")):
        dumps = [str(RAW / d) for d in PART1_DUMPS if (RAW / d).is_dir()]
        if len(dumps) < len(PART1_DUMPS):
            dumps = sorted(glob.glob(str(RAW / "listenbrainz-spark-dump-*")))
        if not dumps:
            raise SystemExit("No ListenBrainz dump in data/raw/mb - run ./get_data.sh first.")
        print(f"listens read from {len(dumps)} dumps with the Part 1 cleaning")
        (spark.read.schema(LB_SCHEMA).parquet(*[d + "/*.parquet" for d in dumps])
         .filter(F.col("artist_credit_mbids").isNotNull() & (F.size("artist_credit_mbids") > 0))
         .select("listened_at", "user_id", "artist_credit_id", "artist_name",
                 "recording_mbid", "artist_credit_mbids")
         .write.mode("overwrite").parquet(str(path)))
    return spark.read.parquet(str(path))


def build_vertices(listens, artist_clean, area_clean):
    """One row per listened artist that is in artist_clean (same MBID as Part 1)."""
    per_artist = (listens
                  .select("user_id", F.explode(F.array_distinct(
                      F.transform("artist_credit_mbids", lambda x: F.lower(F.trim(x))))).alias("id"))
                  .groupBy("id")
                  .agg(F.count("*").alias("listens"), F.countDistinct("user_id").alias("listeners")))
    areas = area_clean.select(F.col("id").alias("area"), F.col("name").alias("area_name"),
                              F.col("type").alias("area_type"))
    vertices = (per_artist
                .join(artist_clean.select(F.col("gid").alias("id"), F.col("id").alias("mb_id"),
                                          "name", "area"), "id")
                .join(areas, "area", "left")
                .withColumn("country", F.when(F.col("area_type") == 1, F.col("area_name")))
                .select("id", "mb_id", "name", "country", "area_name", "listens", "listeners"))
    return per_artist, vertices


def co_credit_records(listens):
    """One row per (recording, pair of credited artists). A recording without
    MBID is identified by its artist credit."""
    credits = (listens
               .withColumn("artists", F.transform("artist_credit_mbids", lambda x: F.lower(F.trim(x))))
               .filter(F.size("artists") >= 2)
               .withColumn("record", F.coalesce("recording_mbid",
                                                F.concat(F.lit("credit:"), F.col("artist_credit_id").cast("string"))))
               .groupBy("record", "artists").agg(F.count("*").alias("listens")))
    # every pair (i < j) of positions in the credit list
    pairs = F.expr("""flatten(transform(sequence(0, size(artists) - 2),
                       i -> transform(sequence(i + 1, size(artists) - 1),
                       j -> named_struct('a', artists[i], 'b', artists[j]))))""")
    return (credits.select("record", "listens", F.explode(pairs).alias("p"))
            .select(F.least("p.a", "p.b").alias("src"), F.greatest("p.a", "p.b").alias("dst"),
                    F.lit("co_credit").alias("label"), "record", "listens"))


def relation_records(spark, artist_clean):
    """One row per MusicBrainz musical relation between two artists."""
    link_type = (read_tsv(spark, "link_type", LINK_TYPE_SCHEMA)
                 .filter((F.col("entity_type0") == "artist") & (F.col("entity_type1") == "artist")
                         & F.col("name").isin(MUSICAL_LINKS))
                 .select(F.col("id").alias("link_type"), F.col("name").alias("relation")))
    link = read_tsv(spark, "link", LINK_SCHEMA).join(F.broadcast(link_type), "link_type")
    gid = artist_clean.select(F.col("id").alias("mb"), F.col("gid"))
    rel = (read_tsv(spark, "l_artist_artist", L_ARTIST_ARTIST_SCHEMA)
           .join(link.select(F.col("id").alias("link"), "relation"), "link")
           .join(gid.withColumnRenamed("mb", "entity0").withColumnRenamed("gid", "g0"), "entity0", "left")
           .join(gid.withColumnRenamed("mb", "entity1").withColumnRenamed("gid", "g1"), "entity1", "left"))
    # an artist that is not in artist_clean keeps its integer id, so the edge becomes dangling
    a = F.coalesce("g0", F.concat(F.lit("mb:"), F.col("entity0").cast("string")))
    b = F.coalesce("g1", F.concat(F.lit("mb:"), F.col("entity1").cast("string")))
    return rel.select(F.least(a, b).alias("src"), F.greatest(a, b).alias("dst"),
                      F.lit("mb_relation").alias("label"),
                      F.concat(F.lit("rel:"), F.col("id").cast("string")).alias("record"),
                      F.lit(0).cast("long").alias("listens"))


def finish(spark, vertices, edges_all, min_weight, min_component, log=True):
    """Weak edges, isolated vertices and small components."""
    def say(*a):
        if log:
            log_step(*a)

    n_e = edges_all.count()
    edges = edges_all.filter((F.col("label") != "co_credit") | (F.col("weight") >= min_weight)).cache()
    n_v = vertices.count()
    say("weak edges", n_e - edges.count(), n_v, edges.count(),
        f"co_credit edges seen on fewer than {min_weight} recordings")

    ends = edges.select(F.col("src").alias("id")).union(edges.select(F.col("dst").alias("id"))).distinct()
    v = vertices.join(ends, "id", "left_semi").cache()
    say("isolated vertices", n_v - v.count(), v.count(), edges.count(), "artists without any edge")

    cc = GraphFrame(v, edges).connectedComponents()
    sizes = cc.groupBy("component").agg(F.count("*").alias("component_size"))
    cc = cc.join(sizes, "component")
    if log:
        print("\n  component sizes (number of components):")
        (sizes.withColumn("size", F.when(F.col("component_size") >= 10, F.lit(">=10"))
                          .otherwise(F.col("component_size").cast("string")))
         .groupBy("size").agg(F.count("*").alias("components"), F.sum("component_size").alias("vertices"))
         .orderBy(F.length("size"), "size").show(truncate=False))
    kept = cc.filter(F.col("component_size") >= min_component).cache()
    edges = edges.join(kept.select(F.col("id").alias("src")), "src", "left_semi")
    say("small components", v.count() - kept.count(), kept.count(), edges.count(),
        f"components with fewer than {min_component} artists")
    return kept, edges


def describe(vertices, edges):
    n_v, n_e = vertices.count(), edges.count()
    deg = (edges.select(F.col("src").alias("id")).union(edges.select(F.col("dst").alias("id")))
           .groupBy("id").count())
    q = deg.approxQuantile("count", [0.5, 0.9, 0.99], 0.001)
    print(f"\nGraph: {n_v:,} vertices, {n_e:,} undirected edges, "
          f"density {2 * n_e / (n_v * (n_v - 1)):.2e}")
    print(f"degree: median {q[0]:.0f}, p90 {q[1]:.0f}, p99 {q[2]:.0f}, "
          f"max {deg.agg(F.max('count')).first()[0]:,}")
    edges.groupBy("label").agg(F.count("*").alias("edges"), F.sum("weight").alias("records")).show()
    print("cross-country edges (both ends with a known, different country):")
    c = vertices.select("id", "country")
    (edges.join(c.withColumnRenamed("id", "src").withColumnRenamed("country", "c1"), "src")
     .join(c.withColumnRenamed("id", "dst").withColumnRenamed("country", "c2"), "dst")
     .filter(F.col("c1").isNotNull() & F.col("c2").isNotNull())
     .groupBy("label").agg(F.count("*").alias("edges with 2 countries"),
                           F.sum(F.when(F.col("c1") != F.col("c2"), 1).otherwise(0)).alias("cross-country"))
     .show())


def main():
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    p.add_argument("--min-weight", type=int, default=2, help="min recordings for a co_credit edge")
    p.add_argument("--min-component", type=int, default=3, help="min artists in a kept component")
    args = p.parse_args()

    spark = get_spark("DPA-Part3-build", graphframes=True)
    spark.sparkContext.setLogLevel("WARN")
    spark.sparkContext.setCheckpointDir(str(OUT / "_checkpoints"))

    listens = load_listens_clean(spark)
    artist_clean = spark.read.parquet(str(PROCESSED / "artist_clean"))
    area_clean = spark.read.parquet(str(PROCESSED / "area_clean"))

    per_artist, vertices = build_vertices(listens, artist_clean, area_clean)
    vertices = vertices.cache()
    n_listened, n_v = per_artist.count(), vertices.count()
    print(f"\nlistens_clean: {listens.count():,} listens, {n_listened:,} distinct artists")
    print(f"vertices: {n_v:,} artists also in artist_clean "
          f"({n_listened - n_v:,} listened artists have no area in MusicBrainz), "
          f"{vertices.filter(F.col('country').isNotNull()).count():,} with a country")

    records = co_credit_records(listens).unionByName(relation_records(spark, artist_clean)).cache()
    n_rec = records.count()
    print("\nedge records:")
    records.groupBy("label").count().show()

    print("Cleaning steps:")
    ids = vertices.select("id")
    ok = (records.join(ids.withColumnRenamed("id", "src"), "src", "left_semi")
          .join(ids.withColumnRenamed("id", "dst"), "dst", "left_semi"))
    log_step("dangling edges", n_rec - ok.count(), n_v, ok.count(),
             "an end is not a vertex (artist without area, or not listened)")

    loops = ok.filter(F.col("src") == F.col("dst"))
    n_loops = loops.count()
    ok = ok.filter(F.col("src") != F.col("dst"))
    log_step("self-loops", n_loops, n_v, ok.count(), "same artist twice in a credit or a relation")

    dedup = ok.dropDuplicates(["src", "dst", "label", "record"])
    log_step("duplicate edges", ok.count() - dedup.count(), n_v, dedup.count(),
             "same pair, label and recording")

    edges_all = (dedup.groupBy("src", "dst", "label")
                 .agg(F.count("*").alias("weight"), F.sum("listens").alias("listens"))).cache()
    log_step("parallel edges merged", dedup.count() - edges_all.count(), n_v, edges_all.count(),
             "records of the same pair and label summed into the weight")
    both = edges_all.groupBy("src", "dst").count().filter("count > 1").count()
    print(f"  ({both:,} pairs have both labels: kept as two edges, one per label)")

    print("\n  co_credit weight distribution (recordings per pair):")
    (edges_all.filter("label = 'co_credit'")
     .withColumn("weight", F.when(F.col("weight") >= 6, F.lit("6+"))
                 .when(F.col("weight") >= 3, F.lit("3-5")).otherwise(F.col("weight").cast("string")))
     .groupBy("weight").count().orderBy("weight").show())

    # save and re-read: the next steps start from short query plans (less driver memory)
    for d in ("vertices", "edges", "edges_all", "vertices_all"):
        shutil.rmtree(OUT / d, ignore_errors=True)
    edges_all.write.parquet(str(OUT / "edges_all"))
    vertices.write.parquet(str(OUT / "vertices_all"))
    spark.catalog.clearCache()
    edges_all = spark.read.parquet(str(OUT / "edges_all")).cache()
    vertices = spark.read.parquet(str(OUT / "vertices_all")).cache()

    # effect of the weak edge threshold: same steps without it
    if args.min_weight > 1:
        v1, e1 = finish(spark, vertices, edges_all, 1, args.min_component, log=False)
        print(f"  without the threshold (min weight 1): {v1.count():,} vertices, {e1.count():,} edges")

    kept, edges = finish(spark, vertices, edges_all, args.min_weight, args.min_component)
    describe(kept, edges)

    kept.drop("component_size").write.mode("overwrite").parquet(str(OUT / "vertices"))
    edges.write.mode("overwrite").parquet(str(OUT / "edges"))
    with open(OUT / "cleaning_steps.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["step", "removed", "vertices", "edges", "note"])
        w.writeheader()
        w.writerows(steps)
    shutil.rmtree(OUT / "_checkpoints", ignore_errors=True)
    print(f"\nWritten to {OUT}")
    spark.stop()


if __name__ == "__main__":
    main()
