"""Part 2 - final streaming pipeline: Kafka -> Spark -> join with Part 1 -> Parquet sink.

  Kafka topic `listens`
    -> parse with explicit schema                       (part2_stream)
    -> validate + quarantine rules                      (part2_clean.validate)
    -> withWatermark(event_time, 3 h)
       + dropDuplicatesWithinWatermark                  (stateful operator 1)
    -> explode the artist MBIDs, LEFT JOIN with the Part 1 Parquet table
       data/processed/artist_country (static, cached)   -> origin country
       (no MBID / MBID unknown in Part 1 -> 'Unknown'; a listen with n artists
        counts 1/n for each, so the totals stay equal to the number of listens)
    -> groupBy(10-min event-time window, country)       (stateful operator 2)
    -> Parquet sink data/stream/<run>/windows (per window, country, followed artist)
       output mode APPEND + checkpoint data/checkpoints/<run>/pipeline

Output mode: append. The Parquet file sink only supports append; with the
watermark, each (window, country) row is written once, when the window is
final (watermark > window end). Results therefore appear 3 h (watermark) after
the end of a window, but they never change afterwards and never need merging.

Checkpoint / restart: the checkpoint stores the Kafka offsets of every
micro-batch (offsets/, commits/) and the state of both stateful operators
(state/: de-duplication keys and open windows). After a stop, the same
command with --keep resumes from the last committed micro-batch: nothing is
read twice, nothing is lost, and the file sink's own log (_spark_metadata)
makes sure files of an interrupted batch are ignored -> exactly-once output.
Test: --stop-after-batches N, then rerun with --keep, then
      --compare-with <run of an uninterrupted execution>.

Run (inside the jupyter container):
  python work/src/part2_pipeline.py                                   # whole topic, then stop
  python work/src/part2_pipeline.py --run restart --stop-after-batches 20
  python work/src/part2_pipeline.py --run restart --keep --compare-with pipeline
  python work/src/part2_pipeline.py --run-seconds 600                 # continuous, 10 min
"""
import argparse
import shutil
import time
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from part2_clean import clean_listens, validate
from part2_stream import parse_listens
from part2_window import StateMonitor
from spark_light import get_spark, read_kafka

ROOT = Path(__file__).resolve().parents[1]
PROCESSED = ROOT / "data" / "processed"


def with_country(clean: DataFrame, artist_country: DataFrame, candidates: DataFrame) -> DataFrame:
    """One row per (listen, artist) with the artist's origin country (Part 1)
    and, if the artist is one of the followed candidates, its MBID and name."""
    exploded = clean.select(
        "event_time", "user",
        F.explode_outer("artist_mbids").alias("artist_mbid"),
        (F.lit(1.0) / F.greatest(F.size("artist_mbids"), F.lit(1))).alias("weight"))
    return (exploded.join(artist_country, "artist_mbid", "left")
            .withColumn("country", F.coalesce("country", F.lit("Unknown")))
            .join(F.broadcast(candidates), "artist_mbid", "left")
            .withColumn("followed_mbid", F.when(F.col("artist_name").isNotNull(), F.col("artist_mbid"))))


def windows_by_country_artist(rows: DataFrame, window: str) -> DataFrame:
    """One stateful aggregation for both questions: per (window, country,
    followed artist). Rows of artists that are not followed are grouped with
    followed_mbid = NULL, so country totals = sum over all rows of the country,
    and the rows with a followed_mbid give the popularity of each artist."""
    return (rows.groupBy(F.window("event_time", window).alias("w"), "country",
                         "followed_mbid", "artist_name")
            .agg(F.sum("weight").alias("listens"),
                 F.approx_count_distinct("user").alias("listeners"))
            .select(F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"),
                    "country", F.col("followed_mbid").alias("artist_mbid"), "artist_name",
                    "listens", "listeners"))


def checkpoint_info(ckpt: Path) -> str:
    def count(sub):
        d = ckpt / sub
        return len([f for f in d.iterdir() if f.name.isdigit()]) if d.exists() else 0
    return f"offsets logged: {count('offsets')}, batches committed: {count('commits')}"


def compare(spark, out: Path, other: Path):
    a = spark.read.parquet(str(out)).alias("a")
    b = spark.read.parquet(str(other)).alias("b")
    # artist_mbid is NULL for the "other artists" rows -> null-safe equality
    cond = [F.col("a.window_start") == F.col("b.window_start"),
            F.col("a.country") == F.col("b.country"),
            F.col("a.artist_mbid").eqNullSafe(F.col("b.artist_mbid"))]
    j = a.join(b, cond, "full_outer")
    same = j.filter(F.abs(F.col("a.listens") - F.col("b.listens")) < 1e-6).count()
    only_a = j.filter(F.col("b.listens").isNull()).count()
    only_b = j.filter(F.col("a.listens").isNull()).count()
    diff = j.filter(F.abs(F.col("a.listens") - F.col("b.listens")) >= 1e-6).count()
    print(f"\n=========== comparison with {other.parent.name} ===========")
    print(f"  rows here: {a.count():,} | rows there: {b.count():,}")
    print(f"  identical (window, country, artist, listens): {same:,}")
    print(f"  only here: {only_a:,} | only there: {only_b:,} | different counts: {diff:,}")
    print("  -> IDENTICAL results" if only_a == only_b == diff == 0 else "  -> results differ")


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--topic", default="listens")
    p.add_argument("--run", default="pipeline", help="output folder under data/stream/")
    p.add_argument("--window", default="10 minutes")
    p.add_argument("--watermark", default="3 hours")
    p.add_argument("--max-offsets", type=int, default=5000)
    p.add_argument("--trigger-seconds", type=int, default=10)
    p.add_argument("--run-seconds", type=int, default=0,
                   help="0 = process what is in the topic, then stop; >0 = run that long")
    p.add_argument("--stop-after-batches", type=int, default=0,
                   help="stop the query after N micro-batches (restart test)")
    p.add_argument("--keep", action="store_true",
                   help="restart from the existing checkpoint instead of starting fresh")
    p.add_argument("--compare-with", default="", help="run name to compare the output with")
    a = p.parse_args()

    out = ROOT / "data" / "stream" / a.run
    ckpt = ROOT / "data" / "checkpoints" / a.run
    if not a.keep:
        shutil.rmtree(out, ignore_errors=True)
        shutil.rmtree(ckpt, ignore_errors=True)
    elif ckpt.exists():
        print(f"restarting from checkpoint ({checkpoint_info(ckpt / 'pipeline')})")
    out.mkdir(parents=True, exist_ok=True)

    spark = get_spark("DPA-Part2-pipeline")
    spark.sparkContext.setLogLevel("WARN")

    # Part 1 table, static side of the join (read once, kept in memory)
    artist_country = spark.read.parquet(str(PROCESSED / "artist_country")) \
        .select("artist_mbid", "country").cache()
    print(f"Part 1 table artist_country: {artist_country.count():,} artists with a country")
    candidates = spark.read.parquet(str(PROCESSED / "artist_baseline")) \
        .select("artist_mbid", "artist_name").cache()
    print(f"followed artists (>= 100 listeners in Part 1 data): {candidates.count():,}")

    validated = validate(parse_listens(read_kafka(spark, a.topic, "earliest", a.max_offsets)))
    result = windows_by_country_artist(
        with_country(clean_listens(validated, a.watermark), artist_country, candidates), a.window)
    trigger = {"availableNow": True} if a.run_seconds == 0 and not a.stop_after_batches \
        else {"processingTime": f"{a.trigger_seconds} seconds"}

    t0 = time.monotonic()
    q = (result.writeStream.queryName("pipeline")
         .format("parquet")
         .option("path", str(out / "windows"))
         .option("checkpointLocation", str(ckpt / "pipeline"))
         .outputMode("append")
         .trigger(**trigger).start())
    monitor = StateMonitor(q, out)
    monitor.start()

    if a.stop_after_batches:
        while q.isActive:
            lp = q.lastProgress
            done = len(monitor.seen) if lp is None else lp["batchId"] + 1
            if lp is not None and lp["numInputRows"] == 0 and done > 1:
                break                                   # topic fully read
            if done >= a.stop_after_batches:
                print(f"\n>>> stopping the query after {done} micro-batches (simulated stop)")
                break
            time.sleep(0.5)
        q.stop()
    elif a.run_seconds == 0:
        q.awaitTermination()
    else:
        q.awaitTermination(a.run_seconds)
        q.stop()
    monitor.stop_flag = True
    monitor.join()

    path = out / "windows"
    print("\n=========== pipeline summary ===========")
    print(f"  checkpoint: {checkpoint_info(ckpt / 'pipeline')}")
    if path.exists() and (path / "_spark_metadata").exists():
        res = spark.read.parquet(str(path))
        n_rows, n_win = res.count(), res.select("window_start").distinct().count()
        total = res.agg(F.sum("listens")).collect()[0][0] or 0
        print(f"  rows written: {n_rows:,} ({n_win} final windows x countries x followed artists), "
              f"listens {total:,.0f}")
        (res.filter("window_start >= '2026-10-05 18:00'")
            .groupBy("window_start").agg(F.round(F.sum("listens")).cast("long").alias("listens"),
                                         F.countDistinct("country").alias("countries"),
                                         F.countDistinct("artist_mbid").alias("followed_artists"))
            .orderBy("window_start").show(20, truncate=False))
        if a.compare_with:
            compare(spark, path, ROOT / "data" / "stream" / a.compare_with / "windows")
    else:
        print("  no final window written yet")
    print(f"test duration: {time.monotonic() - t0:.0f}s | outputs in {out}")
    spark.stop()


if __name__ == "__main__":
    main()
