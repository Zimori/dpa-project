"""Part 2 - step 3: event-time windows, watermark and lateness measurements.

Pipeline (one Spark application, two queries reading the same Kafka topic):

  Kafka -> parse (explicit schema) -> validate (part2_clean)
     |-> [delays]  stateless: measures, for every valid listen, the delay between
     |             event time (listened_at) and arrival at ListenBrainz (created)
     |             -> delays.jsonl (histogram per micro-batch)
     '-> [windows] withWatermark(event_time, W)
                   -> dropDuplicatesWithinWatermark      (stateful operator 1)
                   -> groupBy(window(event_time, 10 min)) (stateful operator 2)
                   -> Parquet, output mode APPEND: a window is written once,
                      when the watermark has passed its end (final result)
                   -> state_metrics.jsonl: per micro-batch and per stateful
                      operator: rows kept in state, rows dropped as too late

Why these choices (defaults, all configurable)
  window    : tumbling 10 minutes -> "how many listens / listeners right now"
              at a fine enough grain, with enough listens per window to be stable
  watermark : 3 hours. Measured on the stream (4 h sample): 53 % of the listens
              reach ListenBrainz less than 30 min after being played, 84 % less
              than 2 h, 93 % less than 3 h, 99 % less than 6 h (many clients
              submit offline listens in bulk). With 2 h, ~17 % of the listens were
              dropped as too late; 3 h keeps ~93 % while a window becomes final
              3 h after it ends. (compare runs with --watermark "30 minutes" / "2 hours")
  append    : the file sink only supports append, and with a watermark it writes
              each window exactly once, with its final count (no updates to merge).

Late-data experiment: run the producer with --late-fraction / --late-minutes
greater than the watermark and compare too_late_dropped with a reference run.

Run (inside the jupyter container):
  python work/src/part2_window.py                         # whole `listens` topic, then stop
  python work/src/part2_window.py --watermark "30 minutes" --run window_wm30
  python work/src/part2_window.py --run-seconds 600       # continuous, 10 minutes
"""
import argparse
import json
import shutil
import threading
import time
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from part2_clean import clean_listens, validate
from part2_stream import parse_listens
from spark_light import get_spark, read_kafka

ROOT = Path(__file__).resolve().parents[1]
# delay buckets (minutes) used for the histogram
BUCKETS = [1, 5, 15, 30, 60, 90, 120, 180, 360, 1440]


# --------------------------------------------------------------------------- queries
def windowed_counts(clean: DataFrame, window: str) -> DataFrame:
    return (clean.groupBy(F.window("event_time", window).alias("w"))
            .agg(F.count("*").alias("listens"),
                 F.approx_count_distinct("user").alias("listeners"),
                 F.sum(F.col("has_mbid").cast("int")).alias("listens_with_mbid"))
            .select(F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"),
                    "listens", "listeners", "listens_with_mbid"))


def start_delay_query(validated: DataFrame, out: Path, ckpt: Path, trigger: dict):
    delays_file = out / "delays.jsonl"
    delay_min = (F.col("created_ts").cast("double") - F.col("event_time").cast("double")) / 60

    def per_batch(batch: DataFrame, batch_id: int):
        ok = batch.filter("status = 'ok' AND created_ts IS NOT NULL").select(delay_min.alias("d"))
        aggs = [F.count("*").alias("n"),
                F.percentile_approx("d", [0.5, 0.9, 0.95, 0.99], 1000).alias("p")]
        aggs += [F.sum((F.col("d") <= b).cast("int")).alias(f"le_{b}") for b in BUCKETS]
        r = ok.agg(*aggs).collect()[0]
        if not r["n"]:
            return
        line = {"batch_id": batch_id, "n": r["n"],
                "p50": round(r["p"][0], 1), "p90": round(r["p"][1], 1),
                "p95": round(r["p"][2], 1), "p99": round(r["p"][3], 1),
                **{f"le_{b}": r[f"le_{b}"] for b in BUCKETS}}
        with open(delays_file, "a") as f:
            f.write(json.dumps(line) + "\n")

    return (validated.writeStream.queryName("delays").foreachBatch(per_batch)
            .option("checkpointLocation", str(ckpt / "delays"))
            .trigger(**trigger).start())


def start_window_query(windows: DataFrame, out: Path, ckpt: Path, trigger: dict):
    return (windows.writeStream.queryName("windows")
            .format("parquet")
            .option("path", str(out / "windows"))
            .option("checkpointLocation", str(ckpt / "windows"))
            .outputMode("append")
            .trigger(**trigger).start())


class StateMonitor(threading.Thread):
    """Logs, for each micro-batch of the windows query, every stateful operator."""

    def __init__(self, query, out: Path):
        super().__init__(daemon=True)
        self.q, self.file, self.seen, self.stop_flag = query, out / "state_metrics.jsonl", set(), False

    def collect(self):
        for p in self.q.recentProgress:
            if p["batchId"] in self.seen or not p.get("stateOperators"):
                continue
            self.seen.add(p["batchId"])
            ops = p["stateOperators"]
            line = {"batch_id": p["batchId"], "input_rows": p["numInputRows"],
                    "watermark": p.get("eventTime", {}).get("watermark"),
                    "max_event_time": p.get("eventTime", {}).get("max"),
                    "operators": [{"name": op.get("operatorName"),
                                   "state_rows": op.get("numRowsTotal", 0),
                                   "state_mb": round(op.get("memoryUsedBytes", 0) / 1e6, 2),
                                   "dropped_too_late": op.get("numRowsDroppedByWatermark", 0),
                                   "duplicates_dropped": op.get("customMetrics", {})
                                                           .get("numDroppedDuplicateRows", 0),
                                   "rows_removed_from_state": op.get("numRowsRemoved", 0)}
                                  for op in ops]}
            with open(self.file, "a") as f:
                f.write(json.dumps(line) + "\n")
            by_name = {op["name"]: op for op in line["operators"]}
            dedup = by_name.get("dedupeWithinWatermark", {})
            agg = by_name.get("stateStoreSave", {})
            late = sum(op["dropped_too_late"] for op in line["operators"])
            print(f"[windows] batch {p['batchId']:>3}: in {p['numInputRows']:>5,} | "
                  f"watermark {str(line['watermark'])[:16]} | too late {late:>5,} | "
                  f"state: dedup keys {dedup.get('state_rows', 0):>7,}, "
                  f"open windows {agg.get('state_rows', 0):>3,}", flush=True)

    def run(self):
        while not self.stop_flag:
            self.collect()
            time.sleep(2)
        self.collect()


# --------------------------------------------------------------------------- report
def report(spark, out: Path, watermark: str, window: str):
    def read(name):
        path = out / name
        return [json.loads(l) for l in path.read_text().splitlines()] if path.exists() else []

    delays, states = read("delays.jsonl"), read("state_metrics.jsonl")

    print("\n=========== 1. delay event time -> arrival at ListenBrainz ===========")
    n = sum(d["n"] for d in delays)
    if n:
        for b in BUCKETS:
            share = sum(d[f"le_{b}"] for d in delays) / n
            label = f"<= {b} min" if b < 60 else f"<= {b / 60:g} h"
            print(f"  {label:<12} {share:6.1%}  {'#' * int(share * 40)}")
        print(f"  (per-batch medians of p50/p95: "
              f"{sorted(d['p50'] for d in delays)[len(delays) // 2]} / "
              f"{sorted(d['p95'] for d in delays)[len(delays) // 2]} min, {n:,} listens)")

    print(f"\n=========== 2. watermark {watermark}: data dropped as too late ===========")
    late = sum(op["dropped_too_late"] for s in states for op in s["operators"])
    dups = sum(op["duplicates_dropped"] for s in states for op in s["operators"])
    print(f"  valid listens measured     : {n:>8,}")
    print(f"  duplicates dropped         : {dups:>8,}")
    print(f"  too late (beyond watermark): {late:>8,}  ({late / n:.1%} of valid listens)" if n else "")

    print("\n=========== 3. state size (bounded by the watermark) ===========")
    if states:
        names = [op["name"] for op in states[0]["operators"]]
        for i, name in enumerate(names):
            rows = [s["operators"][i]["state_rows"] for s in states]
            removed = sum(s["operators"][i]["rows_removed_from_state"] for s in states)
            print(f"  {name:<32} max {max(rows):>7,} rows | last {rows[-1]:>7,} | "
                  f"removed from state {removed:>7,}")
        max_event = max((s["max_event_time"] for s in states if s["max_event_time"]), default=None)
        print(f"  last watermark: {states[-1]['watermark']}  (max event time seen {max_event})")

    print(f"\n=========== 4. final {window} windows written (append) ===========")
    path = out / "windows"
    if path.exists() and any(path.glob("*.parquet")):
        w = spark.read.parquet(str(path)).orderBy("window_start")
        total = w.count()
        print(f"  {total} windows final")
        w.filter("window_start >= '2026-10-05 17:00'").show(40, truncate=False)
    else:
        print("  no window final yet (the watermark has not passed the end of any window)")


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--topic", default="listens")
    p.add_argument("--run", default="window", help="output folder under data/stream/")
    p.add_argument("--window", default="10 minutes")
    p.add_argument("--watermark", default="3 hours")
    p.add_argument("--max-offsets", type=int, default=5000)
    p.add_argument("--trigger-seconds", type=int, default=10)
    p.add_argument("--run-seconds", type=int, default=0,
                   help="0 = process what is in the topic, then stop; >0 = run that long")
    p.add_argument("--keep", action="store_true", help="keep outputs/checkpoints (restart)")
    a = p.parse_args()

    out = ROOT / "data" / "stream" / a.run
    ckpt = ROOT / "data" / "checkpoints" / a.run
    if not a.keep:
        shutil.rmtree(out, ignore_errors=True)
        shutil.rmtree(ckpt, ignore_errors=True)
    out.mkdir(parents=True, exist_ok=True)

    spark = get_spark("DPA-Part2-window")
    spark.sparkContext.setLogLevel("WARN")

    validated = validate(parse_listens(read_kafka(spark, a.topic, "earliest", a.max_offsets)))
    windows = windowed_counts(clean_listens(validated, a.watermark), a.window)
    trigger = {"availableNow": True} if a.run_seconds == 0 \
        else {"processingTime": f"{a.trigger_seconds} seconds"}

    t0 = time.monotonic()
    q_delays = start_delay_query(validated, out, ckpt, trigger)
    q_windows = start_window_query(windows, out, ckpt, trigger)
    monitor = StateMonitor(q_windows, out)
    monitor.start()
    if a.run_seconds == 0:
        q_delays.awaitTermination()
        q_windows.awaitTermination()
    else:
        time.sleep(a.run_seconds)
        q_delays.stop()
        q_windows.stop()
    monitor.stop_flag = True
    monitor.join()

    report(spark, out, a.watermark, a.window)
    print(f"\ntest duration: {time.monotonic() - t0:.0f}s | window {a.window} | "
          f"watermark {a.watermark} | trigger {trigger} | outputs in {out}")
    spark.stop()


if __name__ == "__main__":
    main()
