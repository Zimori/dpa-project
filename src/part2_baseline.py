"""Part 2 - historical reference: share of listens per artist origin country.

This is the Part 1 analysis ("top countries whose artists are listened to")
recomputed in the exact form needed to compare with the stream:

  Part 1 inputs : ListenBrainz Spark dumps (data/raw/mb/listenbrainz-spark-dump-*)
                  + Part 1 Parquet table artist_country (artist MBID -> country)
  Part 1 rules  : explicit schema, listens without artist MBID dropped,
                  only artists whose area is a country (area.type = 1)
  Same rules as the stream, so both sides are comparable:
    - only "live" listens: played less than 24 h before ListenBrainz received
      them (bulk imports of old histories removed, as in the replay sample)
    - the 4 h used as the replay sample are EXCLUDED (no overlap)
    - a listen credited to n artists counts 1/n for each artist's country
    - listens whose artists are not in the Part 1 table -> 'Unknown'

Outputs (Parquet, small)
  data/processed/country_baseline  country, listens_hist, share_hist, rank_hist
  data/processed/artist_baseline   candidate artists followed in the stream:
                                   artist_mbid, artist_name, country, listens_hist,
                                   listeners_hist (>= 100), share_hist

Run (inside the jupyter container):
    python work/src/part2_baseline.py
"""
import glob
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import (ArrayType, LongType, StringType, StructField,
                               StructType, TimestampType)

from spark_light import get_spark

ROOT = Path(__file__).resolve().parents[1]
RAW = ROOT / "data" / "raw" / "mb"
PROCESSED = ROOT / "data" / "processed"
SAMPLE_START, SAMPLE_END = "2026-10-05 18:00:00", "2026-10-05 22:00:00"
MIN_LISTENERS = 100        # an artist is followed in the stream if >= 100 distinct listeners

LB_SCHEMA = StructType([                      # same explicit schema as Part 1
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


def main():
    spark = get_spark("DPA-Part2-baseline")
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.shuffle.partitions", "32")   # batch job: smaller tasks, less memory each

    dumps = sorted(glob.glob(str(RAW / "listenbrainz-spark-dump-*")))
    if not dumps:
        raise SystemExit(f"No ListenBrainz dump in {RAW} - run ./get_data.sh first.")
    listens = spark.read.schema(LB_SCHEMA).parquet(*[d + "/*.parquet" for d in dumps])
    n_raw = listens.count()

    live = listens.filter(F.col("listened_at") >= F.col("created") - F.expr("INTERVAL 24 HOURS"))
    outside_sample = live.filter(~F.col("created").between(SAMPLE_START, SAMPLE_END))
    with_mbid = outside_sample.filter(F.size("artist_credit_mbids") > 0)
    n_live, n_out, n_mbid = live.count(), outside_sample.count(), with_mbid.count()

    exploded = with_mbid.select(
        "user_id",
        F.explode(F.array_distinct(F.transform("artist_credit_mbids", lambda x: F.lower(F.trim(x)))))
         .alias("artist_mbid"),
        (F.lit(1.0) / F.size(F.array_distinct("artist_credit_mbids"))).alias("weight"))

    artist_country = spark.read.parquet(str(PROCESSED / "artist_country"))
    joined = (exploded.join(artist_country.select("artist_mbid", "country"), "artist_mbid", "left")
              .withColumn("country", F.coalesce("country", F.lit("Unknown")))
              .persist())
    by_country = joined.groupBy("country").agg(F.sum("weight").alias("listens_hist"))

    total = by_country.agg(F.sum("listens_hist")).collect()[0][0]
    baseline = (by_country
                .withColumn("share_hist", F.col("listens_hist") / F.lit(total))
                .withColumn("rank_hist", F.dense_rank().over(Window.orderBy(F.desc("listens_hist")))))
    baseline.coalesce(1).write.mode("overwrite").parquet(str(PROCESSED / "country_baseline"))

    print(f"raw listens (3 daily dumps, Part 1)      : {n_raw:>11,}")
    print(f"  live (played < 24 h before reception)  : {n_live:>11,}")
    print(f"  outside the replay sample window       : {n_out:>11,}")
    print(f"  with at least one artist MBID          : {n_mbid:>11,}")
    print(f"countries (incl. Unknown)                : {baseline.count():>11,}")
    spark.read.parquet(str(PROCESSED / "country_baseline")).orderBy("rank_hist") \
        .select("rank_hist", "country", F.round("listens_hist").cast("long").alias("listens_hist"),
                F.round(F.col("share_hist") * 100, 2).alias("share_%")).show(15, truncate=False)
    print(f"Written to {PROCESSED / 'country_baseline'}")

    # ---- per artist: historical popularity of the "candidate" artists
    # (artists with a known origin country and at least MIN_LISTENERS distinct
    #  listeners in the Part 1 data, same idea as the bridge candidates of
    #  src/part2.ipynb). share_hist is relative to the listens of KNOWN countries.
    known_total = joined.filter("country <> 'Unknown'").agg(F.sum("weight")).collect()[0][0]
    artists = (joined.filter("country <> 'Unknown'")
               .groupBy("artist_mbid", "country")
               .agg(F.sum("weight").alias("listens_hist"),
                    F.countDistinct("user_id").alias("listeners_hist"))
               .filter(F.col("listeners_hist") >= MIN_LISTENERS)
               .join(artist_country.select("artist_mbid", "artist_name"), "artist_mbid")
               .withColumn("share_hist", F.col("listens_hist") / F.lit(known_total)))
    artists.coalesce(1).write.mode("overwrite").parquet(str(PROCESSED / "artist_baseline"))
    ab = spark.read.parquet(str(PROCESSED / "artist_baseline"))
    print(f"\ncandidate artists (>= {MIN_LISTENERS} listeners, known country): {ab.count():,} "
          f"covering {ab.agg(F.sum('share_hist')).collect()[0][0]:.1%} of the known-country listens")
    ab.orderBy(F.desc("listens_hist")).select(
        "artist_name", "country", "listeners_hist",
        F.round("listens_hist").cast("long").alias("listens_hist"),
        F.round(F.col("share_hist") * 100, 3).alias("share_%")).show(10, truncate=False)
    print(f"Written to {PROCESSED / 'artist_baseline'}")
    joined.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
