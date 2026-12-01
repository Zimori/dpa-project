"""Part 2 - Spark Structured Streaming: read the `listens` Kafka topic.

Step 1 (this file for now): Spark reads KAFKA (never the sample file or the
API directly) and parses each message with an EXPLICIT schema.

Kafka record                       -> columns kept
  key        (bytes)               -> kafka_key   (string, the user)
  value      (bytes, JSON)         -> raw_value   (string) + parsed fields
  partition, offset                -> kafka_partition, kafka_offset
  timestamp  (send time)           -> arrival_ts  (when the event reached Kafka)

JSON fields (same names as the ListenBrainz dump of Part 1):
  listened_at  -> event_time (timestamp, UTC)   <- EVENT TIME
  created      -> created_ts (timestamp, UTC)   time ListenBrainz received it
  everything else as in Part 1 (ids as long, MBIDs as string, list of artist MBIDs)

Timestamps are read as strings and converted with an explicit format, so a
badly formatted date gives NULL instead of silently guessing.
A message that is not valid JSON is kept, flagged parse_status = 'malformed'
(the raw text is in _corrupt_record); cleaning comes in the next step.

Demo / check (inside the jupyter container):
    python work/src/part2_stream.py                       # whole `listens` topic, then stop
    python work/src/part2_stream.py --topic listens-test  # another topic
    python work/src/part2_stream.py --run-seconds 120     # keep listening for new events
"""
import argparse
import shutil
import time
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (ArrayType, LongType, StringType, StructField,
                               StructType)

from spark_light import get_spark, read_kafka

ROOT = Path(__file__).resolve().parents[1]
CHECKPOINTS = ROOT / "data" / "checkpoints"

# Explicit schema of one message (all fields nullable: we decide what to do
# with missing values in the cleaning step, not at parse time)
LISTEN_SCHEMA = StructType([
    StructField("listened_at", StringType()),          # ISO-8601 UTC, parsed below
    StructField("created", StringType()),              # ISO-8601 UTC, parsed below
    StructField("user_id", LongType()),                # replay (dump)
    StructField("user_name", StringType()),            # live (API)
    StructField("recording_msid", StringType()),
    StructField("artist_name", StringType()),
    StructField("artist_credit_id", LongType()),
    StructField("release_name", StringType()),
    StructField("release_mbid", StringType()),
    StructField("recording_name", StringType()),
    StructField("recording_mbid", StringType()),
    StructField("artist_credit_mbids", ArrayType(StringType())),
    StructField("_corrupt_record", StringType()),      # filled only for invalid JSON
])

TS_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSSX"               # e.g. 2026-10-05T17:37:18.000Z


def parse_listens(raw: DataFrame) -> DataFrame:
    """Kafka rows -> one typed row per message, nothing dropped."""
    parsed = raw.select(
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value").cast("string").alias("raw_value"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("arrival_ts"),
        F.from_json(F.col("value").cast("string"), LISTEN_SCHEMA,
                    {"mode": "PERMISSIVE",
                     "columnNameOfCorruptRecord": "_corrupt_record"}).alias("j"),
    )
    return parsed.select(
        "kafka_key", "raw_value", "kafka_partition", "kafka_offset", "arrival_ts",
        F.to_timestamp("j.listened_at", TS_FORMAT).alias("event_time"),
        F.to_timestamp("j.created", TS_FORMAT).alias("created_ts"),
        F.coalesce(F.col("j.user_id").cast("string"), F.col("j.user_name")).alias("user"),
        "j.user_id", "j.user_name", "j.recording_msid", "j.artist_name",
        "j.artist_credit_id", "j.release_name", "j.release_mbid",
        "j.recording_name", "j.recording_mbid", "j.artist_credit_mbids",
        "j._corrupt_record",
    ).withColumn(
        "parse_status",
        F.when(F.col("_corrupt_record").isNotNull(), "malformed").otherwise("parsed"),
    )


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--topic", default="listens")
    p.add_argument("--max-offsets", type=int, default=5000, help="messages per micro-batch")
    p.add_argument("--run-seconds", type=int, default=0,
                   help="0 = read what is in the topic then stop (availableNow); "
                        ">0 = keep reading new events for that many seconds")
    a = p.parse_args()

    spark = get_spark("DPA-Part2-read")
    spark.sparkContext.setLogLevel("WARN")

    listens = parse_listens(read_kafka(spark, a.topic, "earliest", a.max_offsets))
    print("Schema of the parsed stream:")
    listens.printSchema()

    totals = {"batches": 0, "parsed": 0, "malformed": 0}

    def report(batch: DataFrame, batch_id: int):
        counts = {r["parse_status"]: r["n"] for r in
                  batch.groupBy("parse_status").agg(F.count("*").alias("n")).collect()}
        n_ok, n_bad = counts.get("parsed", 0), counts.get("malformed", 0)
        totals["batches"] += 1
        totals["parsed"] += n_ok
        totals["malformed"] += n_bad
        print(f"batch {batch_id:>3}: parsed={n_ok:>6,}  malformed={n_bad:>4,}", flush=True)
        if batch_id == 0:
            batch.select("event_time", "created_ts", "arrival_ts", "user", "artist_name",
                         "artist_credit_mbids").show(5, truncate=40)
            bad = batch.filter("parse_status = 'malformed'").select("raw_value")
            if n_bad:
                print("examples of malformed messages:")
                bad.show(3, truncate=80)

    ckpt = CHECKPOINTS / f"read_demo_{a.topic}"
    shutil.rmtree(ckpt, ignore_errors=True)        # demo: always re-read the topic from the start
    writer = (listens.writeStream
              .foreachBatch(report)
              .option("checkpointLocation", str(ckpt)))
    writer = writer.trigger(availableNow=True) if a.run_seconds == 0 \
        else writer.trigger(processingTime="5 seconds")

    t0 = time.monotonic()
    q = writer.start()
    if a.run_seconds == 0:
        q.awaitTermination()
    else:
        q.awaitTermination(a.run_seconds)
        q.stop()
    print(f"\n{totals['batches']} micro-batches in {time.monotonic() - t0:.0f}s | "
          f"parsed {totals['parsed']:,} | malformed {totals['malformed']:,}")
    spark.stop()


if __name__ == "__main__":
    main()
