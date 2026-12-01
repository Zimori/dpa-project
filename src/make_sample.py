"""Part 2 - step 2: extract a raw, replayable sample of ListenBrainz listens.

The sample is what the producer replays into Kafka (replay mode), so the
experiment can be redone without depending on the live API.

How events are selected
  - arrival window : rows whose `created` (time ListenBrainz received the
                     listen) falls in [start, start + duration)
  - event time     : `listened_at` (when the track was actually played)
  - history imports (listened_at more than --max-age-hours before `start`)
    are dropped: they are bulk uploads of years-old listens, not a stream.
    Moderately late listens are KEPT on purpose (natural late data for the
    watermark experiment).

Rows are written raw (no cleaning, nulls kept), sorted by arrival time,
as gzipped JSON lines with ISO-8601 UTC timestamps.

Run (host or container, needs pandas + pyarrow only, no Spark):
    python src/make_sample.py
    python src/make_sample.py --start "2026-10-05 18:00" --minutes 240
"""
import argparse
import glob
from pathlib import Path

import pandas as pd
import pyarrow.dataset as ds

ROOT = Path(__file__).resolve().parents[1]
RAW = ROOT / "data" / "raw" / "mb"
OUT = ROOT / "data" / "sample" / "listens_sample.jsonl.gz"

COLUMNS = ["listened_at", "created", "user_id", "recording_msid", "artist_name",
           "artist_credit_id", "release_name", "release_mbid", "recording_name",
           "recording_mbid", "artist_credit_mbids"]


def iso(ts: pd.Series) -> pd.Series:
    return ts.dt.strftime("%Y-%m-%dT%H:%M:%S.%f").str[:-3] + "Z"


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--start", default="2026-10-05 18:00", help="start of the arrival window (UTC)")
    p.add_argument("--minutes", type=int, default=240,
                   help="length of the window (>= 60); 4 h so that event-time windows "
                        "can close even with a watermark of a few hours")
    p.add_argument("--max-age-hours", type=float, default=24,
                   help="drop history imports older than this before --start")
    p.add_argument("--out", default=str(OUT))
    a = p.parse_args()

    if a.minutes < 60:
        raise SystemExit("The sample must cover at least one hour of event time.")

    start = pd.Timestamp(a.start)
    end = start + pd.Timedelta(minutes=a.minutes)
    oldest = start - pd.Timedelta(hours=a.max_age_hours)

    files = sorted(glob.glob(str(RAW / "listenbrainz-spark-dump-*" / "*.parquet")))
    if not files:
        raise SystemExit(f"No ListenBrainz dump in {RAW} - run ./get_data.sh first.")

    dataset = ds.dataset(files)
    created = ds.field("created")
    table = dataset.to_table(columns=COLUMNS,
                             filter=(created >= start) & (created < end))
    df = table.to_pandas()
    n_window = len(df)

    df = df[df["listened_at"] >= oldest]
    n_kept = len(df)
    if n_kept == 0:
        raise SystemExit(f"No listens received between {start} and {end} in the local dumps.")

    df = df.sort_values("created", kind="stable")
    delay_min = (df["created"] - df["listened_at"]).dt.total_seconds() / 60

    out = df.copy()
    # nullable integers: keep ids as JSON integers (not 1351029.0) when there are nulls
    out["artist_credit_id"] = out["artist_credit_id"].astype("Int64")
    out["listened_at"] = iso(out["listened_at"])
    out["created"] = iso(out["created"])
    out["artist_credit_mbids"] = out["artist_credit_mbids"].apply(
        lambda v: None if v is None else list(v))

    Path(a.out).parent.mkdir(parents=True, exist_ok=True)
    out.to_json(a.out, orient="records", lines=True, compression="gzip", force_ascii=False)

    span = df["listened_at"].max() - df["listened_at"].min()
    print(f"arrival window     : {start} -> {end} UTC ({a.minutes} min)")
    print(f"listens in window  : {n_window:,}")
    print(f"history imports    : {n_window - n_kept:,} dropped (listened_at < {oldest})")
    print(f"listens in sample  : {n_kept:,}  ({n_kept / a.minutes:,.0f} / min of arrival time)")
    print(f"event-time span    : {df['listened_at'].min()} -> {df['listened_at'].max()} ({span})")
    print("delay created - listened_at (min): "
          + ", ".join(f"p{int(q * 100)}={delay_min.quantile(q):.1f}" for q in (0.5, 0.9, 0.95, 0.99)))
    print(f"without artist MBID: {df['artist_credit_mbids'].isna().mean():.1%}")
    print(f"written            : {a.out} ({Path(a.out).stat().st_size / 1e6:.1f} MB)")


if __name__ == "__main__":
    main()
