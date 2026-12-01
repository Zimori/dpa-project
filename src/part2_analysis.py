"""Part 2 - answer to the sub-question, from the stream output vs Part 1.

Sub-question (Part 2, from the project proposal):
  "Can we detect shifts in artist popularity or cross-country reach in real
   time as listening events arrive?"

  A. cross-country reach: in each 10-minute event-time window, how are the
     listens distributed over the origin countries of the artists, compared
     with the historical distribution of Part 1?  (ListenBrainz has no
     listener country, so "country" = origin country of the artist, as in Part 1.)
  B. artist popularity: which followed artists (>= 100 listeners in the Part 1
     data) are listened to much more (or less) than usual, overall and in a
     given window?  shift = share of the artist in the stream / historical share.

Inputs
  data/stream/<run>/windows             final windows written by part2_pipeline.py
                                        (window, country, followed artist or NULL)
  data/processed/country_baseline       historical shares per country  (part2_baseline.py)
  data/processed/artist_baseline        historical shares per followed artist
Only complete windows are used: from --from (default 18:00, start of the
recorded sample: listens played earlier are only partly in the sample).
Shares are computed over listens with a KNOWN origin country on both sides
(the stream keeps listens without artist MBID as 'Unknown', Part 1 removed them).

Outputs (printed + CSV in data/stream/<run>/analysis/)
  countries.csv      country share in the stream vs history, lift
  windows.csv        per window: listens, top-3 countries, distance to history
  artists.csv        followed artists: stream share vs history, lift
  artist_spikes.csv  (window, artist) pairs far above their usual share

Run (inside the jupyter container):
    python work/src/part2_analysis.py
    python work/src/part2_analysis.py --run restart
"""
import argparse
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--run", default="pipeline")
    p.add_argument("--from", dest="start", default="2026-10-05 18:00")
    p.add_argument("--min-hist-share", type=float, default=0.002,
                   help="countries below this historical share are not ranked by lift")
    p.add_argument("--spike-lift", type=float, default=3.0,
                   help="a (window, artist) is a spike if its share is >= this x its usual share")
    p.add_argument("--spike-min-listens", type=float, default=15,
                   help="... and it has at least this many listens in the window")
    a = p.parse_args()

    out = ROOT / "data" / "stream" / a.run
    # tiny local Spark session, only to read the sink folder through its log
    # (_spark_metadata): files of an interrupted micro-batch are ignored
    from pyspark.sql import SparkSession
    spark = (SparkSession.builder.master("local[1]").appName("DPA-Part2-analysis")
             .config("spark.driver.memory", "1g")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    raw = spark.read.parquet(str(out / "windows")).toPandas()
    base = spark.read.parquet(str(ROOT / "data" / "processed" / "country_baseline")).toPandas()
    abase = spark.read.parquet(str(ROOT / "data" / "processed" / "artist_baseline")).toPandas()
    spark.stop()

    raw = raw[raw["window_start"] >= pd.Timestamp(a.start)]
    if raw.empty:
        raise SystemExit("No final window after --from; run part2_pipeline.py first.")
    n_windows = raw["window_start"].nunique()
    span = f"{raw['window_start'].min():%Y-%m-%d %H:%M} -> {raw['window_end'].max():%H:%M} UTC"

    # per (window, country): sum over followed artists + "other artists" rows
    w = raw.groupby(["window_start", "country"], as_index=False)["listens"].sum()
    unknown_stream = w.loc[w["country"] == "Unknown", "listens"].sum() / w["listens"].sum()
    unknown_hist = base.loc[base["country"] == "Unknown", "share_hist"].sum()
    w = w[w["country"] != "Unknown"]
    base = base[base["country"] != "Unknown"].copy()
    base["share_hist"] = base["share_hist"] / base["share_hist"].sum()
    known_per_window = w.groupby("window_start")["listens"].sum()
    known_total = known_per_window.sum()

    # ================================================================ A. countries
    stream = w.groupby("country")["listens"].sum()
    hist_share = base.set_index("country")["share_hist"]
    c = pd.DataFrame({"listens_stream": stream.round(0), "share_stream": stream / known_total,
                      "share_hist": hist_share}).fillna(0)
    c["lift"] = c["share_stream"] / c["share_hist"].where(c["share_hist"] > 0)
    c = c.sort_values("share_stream", ascending=False)
    tvd_total = 0.5 * (c["share_stream"] - c["share_hist"]).abs().sum()

    rows = []
    for ws, g in w.groupby("window_start"):
        sh = g.set_index("country")["listens"] / g["listens"].sum()
        both = pd.concat([sh, hist_share], axis=1).fillna(0)
        top = sh.sort_values(ascending=False).head(3)
        rows.append({"window_start": ws, "listens_known_country": round(g["listens"].sum()),
                     "countries": len(g),
                     "top3": ", ".join(f"{k} {v:.0%}" for k, v in top.items()),
                     "tvd_vs_hist": round(0.5 * (both.iloc[:, 0] - both.iloc[:, 1]).abs().sum(), 3)})
    per_window = pd.DataFrame(rows)

    # ================================================================ B. artists
    arts = raw[raw["artist_mbid"].notna()]
    ab = abase.set_index("artist_mbid")
    overall = arts.groupby("artist_mbid")["listens"].sum()
    art = ab[["artist_name", "country", "listeners_hist", "share_hist"]].copy()
    art["listens_stream"] = overall.reindex(art.index).fillna(0).round(1)
    art["expected"] = (art["share_hist"] * known_total).round(1)      # if popularity unchanged
    art["lift"] = art["listens_stream"] / art["expected"]

    per = arts.groupby(["window_start", "artist_mbid"], as_index=False)["listens"].sum()
    per = per.join(ab[["artist_name", "country", "share_hist"]], on="artist_mbid")
    per["expected"] = per["share_hist"] * per["window_start"].map(known_per_window)
    per["lift"] = per["listens"] / per["expected"]
    spikes = per[(per["lift"] >= a.spike_lift) & (per["listens"] >= a.spike_min_listens)] \
        .sort_values(["window_start", "lift"], ascending=[True, False])

    (out / "analysis").mkdir(exist_ok=True)
    c.to_csv(out / "analysis" / "countries.csv")
    per_window.to_csv(out / "analysis" / "windows.csv", index=False)
    art.sort_values("lift", ascending=False).to_csv(out / "analysis" / "artists.csv")
    spikes.to_csv(out / "analysis" / "artist_spikes.csv", index=False)

    # ================================================================ print
    pd.set_option("display.width", 170)
    print(f"=== stream: {n_windows} final 10-min windows, {span}, "
          f"{known_total:,.0f} listens with a known country ===\n")
    print(f"'Unknown' country (no MBID or artist not in Part 1): {unknown_stream:.1%} of the stream "
          f"listens, {unknown_hist:.1%} of the historical ones (with MBID only) -> excluded\n")

    print("A. CROSS-COUNTRY REACH")
    print("A1. Top 12 countries: share in the stream vs historical share (Part 1)")
    show = c.head(12).copy()
    show["share_stream"] = (show["share_stream"] * 100).round(2)
    show["share_hist"] = (show["share_hist"] * 100).round(2)
    show["lift"] = show["lift"].round(2)
    print(show.rename(columns={"share_stream": "stream_%", "share_hist": "hist_%"}).to_string())
    print(f"\n    total variation distance stream vs history: {tvd_total:.3f} "
          f"(0 = same distribution, 1 = completely different)")
    ranked = c[(c["share_hist"] >= a.min_hist_share) & (c["listens_stream"] >= 50)]
    print(f"A2. Biggest differences (>= {a.min_hist_share:.1%} historical share, >= 50 listens)")
    print("    over-represented now :", ", ".join(f"{k} x{v:.2f}" for k, v in
                                                ranked["lift"].sort_values(ascending=False).head(5).items()))
    print("    under-represented now:", ", ".join(f"{k} x{v:.2f}" for k, v in
                                                ranked["lift"].sort_values().head(5).items()))
    print("A3. Per window: volume, top-3 countries, distance to the historical distribution")
    print(per_window.to_string(index=False))

    print(f"\nB. ARTIST POPULARITY ({len(ab):,} followed artists, >= 100 listeners in Part 1 data)")
    print(f"    followed artists heard in the stream: {(art['listens_stream'] > 0).sum():,}, "
          f"{overall.sum() / known_total:.1%} of the known-country listens")
    cols = ["artist_name", "country", "listeners_hist", "listens_stream", "expected", "lift"]
    risers = art[art["listens_stream"] >= 50].sort_values("lift", ascending=False).head(10)
    fallers = art[art["expected"] >= 50].sort_values("lift").head(10)
    print("B1. Rising now: >= 50 listens in the stream, highest share vs usual")
    print(risers[cols].round({"lift": 2}).to_string(index=False))
    print("B2. Falling now: >= 50 listens expected from history, lowest share vs usual")
    print(fallers[cols].round({"lift": 2}).to_string(index=False))
    print(f"B3. Spikes in a single window (share >= {a.spike_lift:g}x usual and "
          f">= {a.spike_min_listens:g} listens): {len(spikes)}")
    if len(spikes):
        print(spikes[["window_start", "artist_name", "country", "listens", "expected", "lift"]]
              .round({"listens": 0, "expected": 1, "lift": 1}).head(25).to_string(index=False))
    print(f"\nCSV written to {out / 'analysis'}")


if __name__ == "__main__":
    main()
