"""Part 2 - step 2: clean the stream of listens, continuously, with counts.

Input : the parsed Kafka stream (part2_stream.parse_listens, explicit schema).
Output (under data/stream/<run>/):
  listens_clean/        Parquet, one row per valid and de-duplicated listen
  quarantine/           Parquet, rejected messages + raw text + reason
  quality_metrics.jsonl one line per micro-batch: rows per status, rows modified
  dedup_metrics.jsonl   one line per micro-batch: duplicates / too-late rows dropped,
                        size of the de-duplication state
Checkpoints under data/checkpoints/<run>/ (one per query).

Cleaning rules (in this order; a message gets the FIRST reason that applies)
  1 malformed           not valid JSON                          -> quarantine
  2 missing_event_time  listened_at missing or bad format       -> quarantine
                        (cannot be placed in an event-time window)
  3 missing_user        no user_id / user_name                  -> quarantine
                        (needed to detect duplicates and count listeners)
  4 missing_artist      no artist name AND no artist MBID       -> quarantine
  5 too_old             listened_at before 2002-01-01           -> quarantine
                        (impossible: no scrobbling service existed before)
  6 future_event        listened_at more than 1 h AFTER the time ListenBrainz
                        received it (created; arrival time if missing)  -> quarantine
                        (small negative gaps exist = client clocks a bit off,
                        so 1 h of tolerance; beyond that the date is wrong)
  ok                    everything else -> continues

Modifications on valid rows (counted, not dropped)
  - artist MBIDs: trimmed, lower-cased, duplicates removed, values that are not a
    UUID removed (they could never match the Part 1 artist table)
  - listens WITHOUT any valid artist MBID are KEPT (has_mbid = false): they are
    real listens and count in the volume; they only end up in the 'unknown
    country' bucket after the join with Part 1 (about 19 % in the sample).
  - artist_name trimmed

Duplicates
  Same (user, recording_msid, event_time) = same listen sent twice.
  dropDuplicatesWithinWatermark + withWatermark(event_time, --watermark):
  a key is only remembered while it is within the watermark, so the state
  does NOT grow forever. Rows older than the watermark are dropped by Spark
  (counted as too_late_dropped_by_watermark).

Run (inside the jupyter container):
  python work/src/part2_clean.py                                    # whole topic, then stop
  python work/src/part2_clean.py --topic listens-cleantest --run listens-cleantest
  python work/src/part2_clean.py --run-seconds 300                  # live, 5 minutes
"""
import argparse
import json
import shutil
import threading
import time
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from part2_stream import parse_listens
from spark_light import get_spark, read_kafka

ROOT = Path(__file__).resolve().parents[1]
UUID_RE = r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"
MIN_EVENT_TIME = "2002-01-01 00:00:00"
FUTURE_TOLERANCE = "INTERVAL 1 HOUR"
DEDUP_KEYS = ["user", "recording_msid", "event_time"]

STATUSES = ["ok", "malformed", "missing_event_time", "missing_user", "missing_artist",
            "too_old", "future_event"]


def validate(parsed: DataFrame) -> DataFrame:
    """Add `status` (ok or the rejection reason) and the normalised columns."""
    raw_mbids = F.coalesce(F.col("artist_credit_mbids"), F.array().cast("array<string>"))
    norm_mbids = F.array_distinct(F.filter(
        F.transform(raw_mbids, lambda x: F.lower(F.trim(x))),
        lambda x: x.isNotNull() & x.rlike(UUID_RE)))
    reference_time = F.coalesce(F.col("created_ts"), F.col("arrival_ts"))
    artist_name = F.trim(F.col("artist_name"))

    df = (parsed
          .withColumn("artist_mbids", norm_mbids)
          .withColumn("artist_name_clean", artist_name)
          .withColumn("user", F.when(F.trim(F.col("user")) != "", F.trim(F.col("user")))))

    status = (F.when(F.col("parse_status") == "malformed", "malformed")
              .when(F.col("event_time").isNull(), "missing_event_time")
              .when(F.col("user").isNull(), "missing_user")
              .when(((F.col("artist_name_clean").isNull()) | (F.col("artist_name_clean") == ""))
                    & (F.size("artist_mbids") == 0), "missing_artist")
              .when(F.col("event_time") < F.lit(MIN_EVENT_TIME).cast("timestamp"), "too_old")
              .when(F.col("event_time") > reference_time + F.expr(FUTURE_TOLERANCE), "future_event")
              .otherwise("ok"))

    # what the cleaning changed on a row that is kept
    raw_size = F.size(raw_mbids)
    return (df.withColumn("status", status)
              .withColumn("has_mbid", F.size("artist_mbids") > 0)
              .withColumn("mbid_change",
                          F.when(raw_size == 0, "no_mbid")
                           .when(F.size("artist_mbids") == 0, "all_invalid")
                           .when(F.col("artist_mbids") != raw_mbids, "normalised")
                           .otherwise("unchanged"))
              .withColumn("name_trimmed", F.col("artist_name_clean") != F.col("artist_name")))


def clean_listens(validated: DataFrame, watermark: str) -> DataFrame:
    """Valid rows only, de-duplicated with a bounded state."""
    return (validated.filter(F.col("status") == "ok")
            .select("event_time", "created_ts", "arrival_ts", "user", "recording_msid",
                    "recording_mbid", F.col("artist_name_clean").alias("artist_name"),
                    "artist_mbids", "has_mbid",
                    (F.col("created_ts").cast("double") - F.col("event_time").cast("double"))
                    .alias("source_delay_s"),
                    "kafka_partition", "kafka_offset")
            .withWatermark("event_time", watermark)
            .dropDuplicatesWithinWatermark(DEDUP_KEYS))


# --------------------------------------------------------------------------- queries
def start_quality_query(validated, out: Path, ckpt: Path, trigger: dict):
    """Stateless query: counts per status for every micro-batch + quarantine."""
    metrics_file = out / "quality_metrics.jsonl"

    def per_batch(batch: DataFrame, batch_id: int):
        batch.persist()
        status_counts = {r["status"]: r["n"] for r in
                         batch.groupBy("status").agg(F.count("*").alias("n")).collect()}
        ok = batch.filter("status = 'ok'")
        mods = {r["mbid_change"]: r["n"] for r in
                ok.groupBy("mbid_change").agg(F.count("*").alias("n")).collect()}
        trimmed = ok.filter("name_trimmed").count()
        (batch.filter("status <> 'ok'")
              .select("status", "raw_value", "kafka_partition", "kafka_offset", "arrival_ts")
              .write.mode("append").parquet(str(out / "quarantine")))
        batch.unpersist()
        line = {"batch_id": batch_id, "time": time.strftime("%Y-%m-%dT%H:%M:%S"),
                "messages": sum(status_counts.values()),
                **{s: status_counts.get(s, 0) for s in STATUSES},
                "mbid_normalised": mods.get("normalised", 0),
                "mbid_all_invalid_kept": mods.get("all_invalid", 0),
                "no_mbid_kept": mods.get("no_mbid", 0),
                "artist_name_trimmed": trimmed}
        with open(metrics_file, "a") as f:
            f.write(json.dumps(line) + "\n")
        print(f"[quality] batch {batch_id:>3}: {line['messages']:>6,} msgs | ok {line['ok']:>6,} | "
              f"rejected {line['messages'] - line['ok']:>4,}", flush=True)

    return (validated.writeStream.queryName("quality")
            .foreachBatch(per_batch)
            .option("checkpointLocation", str(ckpt / "quality"))
            .trigger(**trigger).start())


def start_clean_query(clean, out: Path, ckpt: Path, trigger: dict):
    """Stateful query: de-duplicated valid listens -> Parquet (append)."""
    return (clean.writeStream.queryName("clean")
            .format("parquet")
            .option("path", str(out / "listens_clean"))
            .option("checkpointLocation", str(ckpt / "clean"))
            .outputMode("append")
            .trigger(**trigger).start())


class DedupMonitor(threading.Thread):
    """Reads the progress of the stateful query and logs what the
    de-duplication operator dropped, one line per micro-batch."""

    def __init__(self, query, out: Path):
        super().__init__(daemon=True)
        self.q, self.file, self.seen, self.stop_flag = query, out / "dedup_metrics.jsonl", set(), False

    def collect(self):
        for p in self.q.recentProgress:
            if p["batchId"] in self.seen or not p.get("stateOperators"):
                continue
            self.seen.add(p["batchId"])
            op = p["stateOperators"][0]
            line = {"batch_id": p["batchId"], "input_rows": p["numInputRows"],
                    "duplicates_dropped": op.get("customMetrics", {}).get("numDroppedDuplicateRows", 0),
                    "too_late_dropped_by_watermark": op.get("numRowsDroppedByWatermark", 0),
                    "state_rows": op.get("numRowsTotal", 0),
                    "state_memory_mb": round(op.get("memoryUsedBytes", 0) / 1e6, 2),
                    "watermark": p.get("eventTime", {}).get("watermark")}
            with open(self.file, "a") as f:
                f.write(json.dumps(line) + "\n")

    def run(self):
        while not self.stop_flag:
            self.collect()
            time.sleep(2)
        self.collect()


def summary(out: Path):
    def read(name):
        path = out / name
        return [json.loads(l) for l in path.read_text().splitlines()] if path.exists() else []

    quality, dedup = read("quality_metrics.jsonl"), read("dedup_metrics.jsonl")
    tot = {k: sum(b.get(k, 0) for b in quality) for k in
           ["messages", *STATUSES, "mbid_normalised", "mbid_all_invalid_kept",
            "no_mbid_kept", "artist_name_trimmed"]}
    dups = sum(b["duplicates_dropped"] for b in dedup)
    late = sum(b["too_late_dropped_by_watermark"] for b in dedup)
    max_state = max((b["state_rows"] for b in dedup), default=0)

    print("\n================ cleaning summary ================")
    print(f"{'messages read from Kafka':<38}{tot['messages']:>10,}")
    remaining = tot["messages"]
    for s in STATUSES[1:]:
        remaining -= tot[s]
        print(f"  - {s:<34}{-tot[s]:>10,}  -> {remaining:>8,}")
    print(f"{'valid messages':<38}{tot['ok']:>10,}")
    print(f"  - {'duplicates dropped':<34}{-dups:>10,}  -> {tot['ok'] - dups:>8,}")
    print(f"  - {'too late (beyond watermark)':<34}{-late:>10,}  -> {tot['ok'] - dups - late:>8,}")
    print("rows modified but kept:")
    print(f"  {'artist MBIDs normalised':<36}{tot['mbid_normalised']:>10,}")
    print(f"  {'all MBIDs invalid (kept, no MBID)':<36}{tot['mbid_all_invalid_kept']:>10,}")
    print(f"  {'no artist MBID at all (kept)':<36}{tot['no_mbid_kept']:>10,}")
    print(f"  {'artist name trimmed':<36}{tot['artist_name_trimmed']:>10,}")
    print(f"de-duplication state: max {max_state:,} keys kept (bounded by the watermark)")
    return tot, dups, late


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--topic", default="listens")
    p.add_argument("--run", default="clean", help="name of the output folder under data/stream/")
    p.add_argument("--watermark", default="3 hours", help="lateness accepted for de-duplication")
    p.add_argument("--max-offsets", type=int, default=5000, help="messages per micro-batch")
    p.add_argument("--trigger-seconds", type=int, default=10)
    p.add_argument("--run-seconds", type=int, default=0,
                   help="0 = process what is in the topic, then stop; >0 = run that long")
    p.add_argument("--keep", action="store_true",
                   help="keep previous outputs/checkpoints (restart) instead of starting fresh")
    a = p.parse_args()

    out = ROOT / "data" / "stream" / a.run
    ckpt = ROOT / "data" / "checkpoints" / a.run
    if not a.keep:
        shutil.rmtree(out, ignore_errors=True)
        shutil.rmtree(ckpt, ignore_errors=True)
    out.mkdir(parents=True, exist_ok=True)

    spark = get_spark("DPA-Part2-clean")
    spark.sparkContext.setLogLevel("WARN")

    validated = validate(parse_listens(read_kafka(spark, a.topic, "earliest", a.max_offsets)))
    clean = clean_listens(validated, a.watermark)
    trigger = {"availableNow": True} if a.run_seconds == 0 \
        else {"processingTime": f"{a.trigger_seconds} seconds"}

    t0 = time.monotonic()
    q_quality = start_quality_query(validated, out, ckpt, trigger)
    q_clean = start_clean_query(clean, out, ckpt, trigger)
    monitor = DedupMonitor(q_clean, out)
    monitor.start()

    if a.run_seconds == 0:
        q_quality.awaitTermination()
        q_clean.awaitTermination()
    else:
        time.sleep(a.run_seconds)
        q_quality.stop()
        q_clean.stop()
    monitor.stop_flag = True
    monitor.join()

    elapsed = time.monotonic() - t0
    summary(out)
    written = spark.read.parquet(str(out / "listens_clean")).count() \
        if (out / "listens_clean").exists() else 0
    print(f"rows written to listens_clean (Parquet): {written:,}")
    print(f"test duration: {elapsed:.0f}s | watermark: {a.watermark} | outputs in {out}")
    spark.stop()


if __name__ == "__main__":
    main()
