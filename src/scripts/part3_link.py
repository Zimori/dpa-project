"""Part 3 - link the graph results with Part 1 (user diversity) and Part 2 (stream lifts).

Bridge classes of the artists of the graph (part3_algorithms.py, artist_scores):
  local       no neighbour from another country
  some        neighbours from 1 or 2 foreign countries
  bridge      neighbours from 3 or more foreign countries

Part 1  diversity of a user = number of distinct artist countries he listens to.
        Do listeners of bridge artists listen to more countries? Users are compared
        inside groups of similar activity (deciles of distinct artists listened),
        because heavy users listen to more of everything.
Part 2  lift of the followed artists in the stream windows (artists.csv) and the
        spikes (artist_spikes.csv): are the artists that rise in the stream bridges?
Input: data/processed/{listens_clean_part3,artist_country}, data/processed/graph/{artist_scores,
       vertices_repaired}, data/stream/pipeline/analysis/{artists,artist_spikes}.csv
Output: data/processed/graph/link/*.csv
"""
import shutil
from pathlib import Path

import pandas as pd
from pyspark.sql import Window
from pyspark.sql import functions as F

from part3_build_graph import LISTENS
from spark_session import get_spark

ROOT = Path(__file__).resolve().parents[2]
PROCESSED = ROOT / "data" / "processed"
G = PROCESSED / "graph"
PART2 = ROOT / "data" / "stream" / "pipeline" / "analysis"
OUT = G / "link"


def bridge_class(col):
    return (F.when(F.col(col) >= 3, F.lit("bridge")).when(F.col(col) >= 1, F.lit("some"))
            .otherwise(F.lit("local")))


def main():
    spark = get_spark("DPA-Part3-link", graphframes=False)
    spark.sparkContext.setLogLevel("WARN")
    shutil.rmtree(OUT, ignore_errors=True)
    OUT.mkdir(parents=True)

    # every MBID of the graph, merged names (R1) included, points to its vertex
    rep = spark.read.parquet(str(G / "vertices_repaired")).select("id", "merged_ids")
    alias = (rep.select(F.col("id").alias("mbid"), "id")
             .union(rep.filter(F.col("merged_ids").isNotNull())
                    .select(F.explode("merged_ids").alias("mbid"), "id")).distinct())
    s = (spark.read.parquet(str(G / "artist_scores"))
         .select("id", "name", "country", "degree", "foreign_countries", "foreign_share", "pagerank",
                 "listeners")
         .withColumn("bridge_class", bridge_class("foreign_countries")))
    s_by_mbid = alias.join(s, "id").cache()
    print("artists of the graph by bridge class:")
    s.groupBy("bridge_class").agg(F.count("*").alias("artists"),
                                  F.round(F.avg("listeners"), 1).alias("mean_listeners")).orderBy("bridge_class").show()

    # ---------------- Part 1: user diversity ----------------
    listens = spark.read.parquet(str(LISTENS))
    ua = (listens.select("user_id", F.explode(F.array_distinct(
        F.transform("artist_credit_mbids", lambda x: F.lower(F.trim(x))))).alias("mbid")).distinct())
    country = spark.read.parquet(str(PROCESSED / "artist_country")).select(F.col("artist_mbid").alias("mbid"), "country")
    ua = ua.join(country, "mbid", "left").join(s_by_mbid.select("mbid", "bridge_class"), "mbid", "left")
    users = ua.groupBy("user_id").agg(
        F.countDistinct("mbid").alias("artists"),
        F.countDistinct("country").alias("countries"),
        F.max(F.when(F.col("bridge_class") == "bridge", 1).otherwise(0)).alias("hears_bridge"))
    users = users.withColumn("activity_decile", F.ntile(10).over(Window.orderBy("artists")))
    users.write.mode("overwrite").parquet(str(OUT / "tmp_users"))
    users = spark.read.parquet(str(OUT / "tmp_users")).cache()
    n_u = users.count()
    hb = users.filter("hears_bridge = 1").count()
    print(f"\nPart 1 - users: {n_u:,}; {hb:,} ({hb / n_u:.1%}) listen to at least one bridge artist")
    users.groupBy("hears_bridge").agg(F.count("*").alias("users"), F.round(F.avg("artists"), 1).alias("mean_artists"),
                                      F.round(F.avg("countries"), 2).alias("mean_countries"),
                                      F.expr("percentile(countries, 0.5)").alias("median_countries")).show()
    dec = (users.groupBy("activity_decile", "hears_bridge")
           .agg(F.count("*").alias("users"), F.avg("countries").alias("mean_countries"))
           .groupBy("activity_decile")
           .pivot("hears_bridge", [0, 1]).agg(F.first("users").alias("users"), F.first("mean_countries").alias("countries"))
           .orderBy("activity_decile").toPandas())
    dec.columns = ["activity_decile", "users_no_bridge", "countries_no_bridge", "users_bridge", "countries_bridge"]
    dec["difference"] = dec["countries_bridge"] - dec["countries_no_bridge"]
    print("same activity (decile of distinct artists): mean countries listened, without vs with a bridge artist")
    print(dec.round(2).to_string(index=False))
    dec.to_csv(OUT / "part1_users_by_activity.csv", index=False)
    w = dec.dropna()
    print(f"weighted mean difference: {(w['difference'] * w['users_bridge']).sum() / w['users_bridge'].sum():+.2f} "
          f"countries, positive in {(w['difference'] > 0).sum()} of {len(w)} deciles")

    # per artist: diversity of its listeners, by bridge class
    per_artist = (ua.join(users.select("user_id", "countries"), "user_id")
                  .filter(F.col("bridge_class").isNotNull())
                  .join(s_by_mbid.select("mbid", "id"), "mbid")
                  .groupBy("id").agg(F.avg("countries").alias("listener_countries")))
    pa = per_artist.join(s, "id").cache()
    print("graph artists: mean number of countries listened by their listeners")
    tab = pa.groupBy("bridge_class").agg(F.count("*").alias("artists"),
                                         F.round(F.avg("listener_countries"), 2).alias("mean_listener_countries"),
                                         F.round(F.avg("listeners"), 1).alias("mean_listeners")).orderBy("bridge_class")
    tab.show()
    tab.toPandas().to_csv(OUT / "part1_artists_by_class.csv", index=False)
    print(f"correlation foreign countries / listener diversity: "
          f"{pa.stat.corr('foreign_countries', 'listener_countries'):.3f}")

    # ---------------- Part 2: stream lifts ----------------
    art = spark.createDataFrame(pd.read_csv(PART2 / "artists.csv")[["artist_mbid", "artist_name", "country", "listens_stream", "expected", "lift"]]
                                .rename(columns={"artist_mbid": "mbid", "country": "country_p2"}))
    a2 = art.join(s_by_mbid, "mbid", "left").withColumn("name", F.coalesce("name", "artist_name"))
    a2 = a2.withColumn("country", F.coalesce("country", "country_p2")).withColumn(
        "bridge_class", F.coalesce("bridge_class", F.lit("not in graph"))).cache()
    print(f"\nPart 2 - followed artists: {a2.count():,}, in the graph: {a2.filter(F.col('id').isNotNull()).count():,}")
    t2 = (a2.groupBy("bridge_class").agg(
        F.count("*").alias("artists"),
        F.round(F.expr("percentile(lift, 0.5)"), 2).alias("median_lift"),
        F.round(F.sum("listens_stream") / F.sum("expected"), 2).alias("pooled_lift"),
        F.sum(F.when(F.col("lift") >= 1.5, 1).otherwise(0)).alias("risers_1_5x"))
        .orderBy("bridge_class"))
    t2.show()
    t2.toPandas().to_csv(OUT / "part2_lift_by_class.csv", index=False)
    g2 = a2.filter(F.col("id").isNotNull() & (F.col("expected") >= 5))
    print(f"correlation lift / foreign countries (graph artists, expected >= 5 listens): "
          f"{g2.stat.corr('lift', 'foreign_countries'):.3f}; lift / pagerank: {g2.stat.corr('lift', 'pagerank'):.3f}")

    spikes = pd.read_csv(PART2 / "artist_spikes.csv").rename(columns={"artist_mbid": "mbid"})
    sp = (spark.createDataFrame(spikes[["window_start", "mbid", "artist_name", "country", "listens", "lift"]]
                                .rename(columns={"country": "country_p2"}))
          .join(s_by_mbid, "mbid", "left")
          .select("window_start", "artist_name", F.round("lift", 1).alias("lift"),
                  F.coalesce("country", "country_p2").alias("country"), "degree",
                  "foreign_countries", F.round("pagerank", 2).alias("pagerank"),
                  F.coalesce("bridge_class", F.lit("not in graph")).alias("bridge_class")))
    print("Part 2 spikes and their place in the graph:")
    sp.show(truncate=False)
    sp.toPandas().to_csv(OUT / "part2_spikes.csv", index=False)

    rise = (a2.filter(F.col("listens_stream") >= 50).orderBy(F.desc("lift")).limit(10)
            .select("name", "country", F.round("lift", 2).alias("lift"), "degree", "foreign_countries", "bridge_class"))
    print("top stream risers (>= 50 listens) and their place in the graph:")
    rise.show(truncate=False)
    rise.toPandas().to_csv(OUT / "part2_risers.csv", index=False)

    shutil.rmtree(OUT / "tmp_users", ignore_errors=True)
    print(f"Written to {OUT}")
    spark.stop()


if __name__ == "__main__":
    main()
