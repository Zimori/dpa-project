"""
ListenBrainz Kafka producer — replay mode.

Reads ListenBrainz Parquet dumps (or a saved JSONL sample) and publishes
one JSON message per listen to the Kafka topic "listens".

Event time is the original listened_at timestamp from the dump.
The producer replays at a configurable speed so the stream has realistic
event-time gaps without waiting for real time to pass.

Usage
-----
# Replay Parquet dumps (sorted by listened_at):
python producer.py --data ../data/raw/mb/listenbrainz-spark-dump-*/

# Replay the saved sample (no Parquet needed):
python producer.py --sample ../data/sample/listens_sample.jsonl

# Faster replay (1 hour of event time per 5 seconds wall time):
python producer.py --data ../data/raw/mb/listenbrainz-spark-dump-*/ --speed 5

Options
-------
--data   GLOB    glob pattern for Parquet dump folders (default: Part 1 dumps)
--sample FILE    replay a saved JSONL sample instead of Parquet
--speed  SECS    wall-clock seconds per simulated hour of event time (default: 10)
--topic  NAME    Kafka topic name (default: listens)
--broker HOST    Kafka broker address (default: localhost:9094)
--save-sample N  save the first N messages to data/sample/listens_sample.jsonl
                 (default: 10000, set 0 to disable)
"""

import argparse
import glob
import json
import os
import time
from datetime import timezone

import pandas as pd
from confluent_kafka import Producer

# ── defaults ──────────────────────────────────────────────────────────────────
DEFAULT_DATA_GLOB = "../data/raw/mb/listenbrainz-spark-dump-*/"
DEFAULT_SPEED     = 10          # seconds of wall time per hour of event time
DEFAULT_TOPIC     = "listens"
DEFAULT_BROKER    = "localhost:9094"
DEFAULT_SAVE_N    = 10_000
SAMPLE_PATH       = "../data/sample/listens_sample.jsonl"

# columns we keep in each message (everything else is dropped to save bandwidth)
KEEP_COLS = [
    "listened_at",
    "user_id",
    "artist_name",
    "artist_credit_mbids",
    "recording_mbid",
    "artist_credit_id",
]


def delivery_report(err, msg):
    if err:
        print(f"[producer] delivery error: {err}")


def ts_to_epoch(ts) -> float:
    """Convert various timestamp types to a Unix epoch float."""
    if ts is None:
        return None
    try:
        if pd.isna(ts):
            return None
    except (TypeError, ValueError):
        pass
    if hasattr(ts, "timestamp"):
        return ts.timestamp()
    # numpy datetime64 or integer
    try:
        return float(pd.Timestamp(ts).timestamp())
    except Exception:
        return float(ts)


def row_to_message(row: dict) -> dict:
    """Convert a DataFrame row dict to the JSON message schema."""
    listened_at = row.get("listened_at")
    epoch = ts_to_epoch(listened_at)
    mbids = row.get("artist_credit_mbids")
    return {
        "event_time":           epoch,                          # Unix seconds (float)
        "user_id":              int(row["user_id"]) if row.get("user_id") is not None and not pd.isna(row["user_id"]) else None,
        "artist_name":          row.get("artist_name"),
        "artist_credit_mbids":  list(mbids) if mbids is not None else [],
        "recording_mbid":       row.get("recording_mbid"),
        "artist_credit_id":     int(row["artist_credit_id"]) if row.get("artist_credit_id") is not None and not pd.isna(row["artist_credit_id"]) else None,
    }


def iter_parquet(data_glob: str):
    """Yield rows sorted by listened_at using a heap merge — one file at a time in RAM."""
    import heapq

    folders = sorted(glob.glob(data_glob))
    if not folders:
        raise FileNotFoundError(f"No folders matched: {data_glob}")

    files = []
    for folder in folders:
        files.extend(sorted(glob.glob(os.path.join(folder, "*.parquet"))))
    if not files:
        raise FileNotFoundError("No .parquet files found inside the matched folders.")
    print(f"[producer] merging {len(files)} parquet file(s) via heap (low-memory) …")

    def file_iter(path):
        import pyarrow.parquet as pq
        table = pq.read_table(path, columns=KEEP_COLS)
        table = table.sort_by("listened_at")
        for batch in table.to_batches(max_chunksize=1000):
            df = batch.to_pandas()
            for row in df.itertuples(index=False):
                yield row._asdict()

    iters = [file_iter(f) for f in files]

    # heap entries: (listened_at_epoch, tie_breaker, row_dict, iterator)
    heap = []
    for i, it in enumerate(iters):
        try:
            row = next(it)
            ts = ts_to_epoch(row.get("listened_at")) or 0
            heapq.heappush(heap, (ts, i, row, it))
        except StopIteration:
            pass

    while heap:
        ts, i, row, it = heapq.heappop(heap)
        yield row
        try:
            nxt = next(it)
            nts = ts_to_epoch(nxt.get("listened_at")) or 0
            heapq.heappush(heap, (nts, i, nxt, it))
        except StopIteration:
            pass


def iter_sample(sample_path: str):
    """Yield rows from a saved JSONL sample file."""
    with open(sample_path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                yield json.loads(line)


def run(args):
    producer = Producer({"bootstrap.servers": args.broker})

    # open sample file for writing if requested
    save_n    = args.save_sample
    sample_fh = None
    saved     = 0
    if save_n > 0:
        os.makedirs(os.path.dirname(os.path.abspath(SAMPLE_PATH)), exist_ok=True)
        sample_fh = open(SAMPLE_PATH, "w", encoding="utf-8")
        print(f"[producer] will save first {save_n:,} messages to {SAMPLE_PATH}")

    # choose source
    if args.sample:
        source = iter_sample(args.sample)
        print(f"[producer] replaying sample: {args.sample}")
    else:
        source = iter_parquet(args.data)

    seconds_per_hour = args.speed          # wall-clock seconds per simulated hour
    scale            = seconds_per_hour / 3600.0   # wall-clock seconds per event-time second

    prev_event_time  = None
    wall_start       = time.monotonic()
    sent             = 0

    print(f"[producer] speed: 1 simulated hour = {seconds_per_hour}s wall time")
    print(f"[producer] topic: {args.topic}  broker: {args.broker}")
    print("[producer] starting …")

    for raw in source:
        msg = row_to_message(raw)

        # ── timing: sleep to maintain replay speed ────────────────────────────
        et = msg["event_time"]
        if et is not None and prev_event_time is not None:
            event_delta  = et - prev_event_time          # seconds of event time
            wall_delta   = event_delta * scale           # seconds of wall time to wait
            if wall_delta > 0:
                elapsed = time.monotonic() - wall_start
                target  = elapsed + wall_delta
                sleep_s = target - (time.monotonic() - wall_start)
                if sleep_s > 0:
                    time.sleep(sleep_s)
        prev_event_time = et

        # ── publish ───────────────────────────────────────────────────────────
        payload = json.dumps(msg, default=str).encode("utf-8")
        producer.produce(args.topic, value=payload, callback=delivery_report)
        producer.poll(0)
        sent += 1

        # ── save sample ───────────────────────────────────────────────────────
        if sample_fh and saved < save_n:
            sample_fh.write(json.dumps(msg, default=str) + "\n")
            saved += 1
            if saved == save_n:
                sample_fh.close()
                sample_fh = None
                print(f"[producer] sample saved ({save_n:,} messages).")

        if sent % 10_000 == 0:
            print(f"[producer] {sent:,} messages sent …")

    producer.flush()
    if sample_fh:
        sample_fh.close()
    print(f"[producer] done. {sent:,} messages sent in total.")


def main():
    p = argparse.ArgumentParser(description="ListenBrainz Kafka producer (replay mode)")
    p.add_argument("--data",        default=DEFAULT_DATA_GLOB,
                   help="glob pattern for Parquet dump folders")
    p.add_argument("--sample",      default=None,
                   help="replay a saved JSONL sample file instead of Parquet")
    p.add_argument("--speed",       type=float, default=DEFAULT_SPEED,
                   help="wall-clock seconds per simulated hour of event time (default: 10)")
    p.add_argument("--topic",       default=DEFAULT_TOPIC)
    p.add_argument("--broker",      default=DEFAULT_BROKER)
    p.add_argument("--save-sample", type=int, default=DEFAULT_SAVE_N,
                   dest="save_sample",
                   help="save first N messages to data/sample/listens_sample.jsonl (0 = off)")
    args = p.parse_args()
    run(args)


if __name__ == "__main__":
    main()
