# Music Artist Bridge Detection

**Question:** Do certain music artists act as bridges that connect different countries or genres, and does that structural role show up in how people listen to them?

This repository contains our DISS-DPA project.

- **Part 1 (Volume)** uses Spark SQL on ListenBrainz listening data joined with MusicBrainz artist metadata.
- **Part 2 (Velocity)** replays timestamped ListenBrainz listens through Kafka and processes them with Spark Structured Streaming, joined with the Part 1 Parquet tables. Sub-question: *can we detect shifts in artist popularity or cross-country reach in real time as listening events arrive?* See [Part 2](#part-2--velocity-kafka--spark-structured-streaming).

## Data

Both datasets come from the MetaBrainz Foundation and are released under CC0.

| Dataset | Role in Pipeline | Source URL |
|---|---|---|
| **ListenBrainz** | Event logs (listens, timestamps, artist MBIDs) | https://data.metabrainz.org/pub/musicbrainz/listenbrainz/incremental/ |
| **MusicBrainz** | Entity metadata & relations (artists, areas, collaborations) | https://data.metabrainz.org/pub/musicbrainz/data/fullexport/ |

## Prerequisites

- System tools: `curl`, `tar`, `lbzip2`
- Docker and Docker Compose, installed and running
- At least 15-20 GB of free disk space (compressed dumps and extracted tables)

Part 2 only needs Docker: its Part 1 tables and the recorded sample are in the repository.

## How to reproduce (Part 1)

1. **Clone the repository and install the tools** (Ubuntu/Debian):

```bash
git clone https://github.com/Zimori/dpa-project.git
cd dpa-project

sudo apt update && sudo apt install -y curl lbzip2 tar
```

2. **Download the data.** From the root of the repository, run:

```bash
   chmod +x get_data.sh
   ./get_data.sh
```

This downloads the MusicBrainz full export and the ListenBrainz dumps, and keeps only the tables we need. The MusicBrainz export is about 7.2 GB and can take over an hour.

3. **Start the environment** (Kafka + JupyterLab with PySpark 3.5.3 and the Kafka connector):

```bash
   docker compose up -d --build
```

The Jupyter web interface is then available at http://localhost:8889.

4. **Run the pipeline.** In Jupyter, open `src/part1.ipynb` and run all cells in order. The notebook does the ingestion, the data cleaning and the Spark SQL analysis. Parquet tables are in `work/data/processed/`.

The notebook reads only the 12 ListenBrainz dumps of 6–18 October 2026 (39,431,528 listens) used in the Part 1 report. MetaBrainz no longer hosts them, so with newer dumps from `get_data.sh` the notebook stops at the dump check.

---

## Part 2 – Velocity (Kafka + Spark Structured Streaming)

**Sub-question:** can we detect shifts in artist popularity or cross-country reach in real time as listening events arrive? The stream is compared, per 10-minute window, with the historical distribution of Part 1 (by artist origin country and by artist).

```
data/sample (replay) or ListenBrainz API (live)
   → src/producer.py → Kafka topic `listens`
   → Spark Structured Streaming (src/part2.ipynb):
       explicit schema → cleaning / quarantine → watermark 3 h + de-duplication
       → join with Part 1 tables artist_country and artist_baseline → 10-min windows
   → Parquet sink + checkpoint (data/stream/notebook)
   → comparison with the Part 1 baselines (same notebook)
```

### Stream

- **Source:** ListenBrainz listens (MetaBrainz Foundation, licence **CC0**).
- **Recorded sample:** `data/sample/listens_sample.jsonl.gz`, 247,251 raw listens received on 2026-10-05 between 18:00 and 22:00 UTC (4 h, about 1,030 events per minute).
- **Event time:** `listened_at` (when the track was played).
- **Message:** one JSON listen per Kafka message, key = user, same fields as the ListenBrainz dump of Part 1.

### How to run

All commands run from the repository root. Step 2 is optional: the tables it builds are already in `data/processed/` (built from the 6-8 October dumps, a subset of the Part 1 data, which are no longer online), so no download is needed.

```bash
# 1. Start Kafka and Spark (Jupyter container)
docker compose up -d --build

# 2. (optional, needs get_data.sh) rebuild the Part 1 tables used by the stream and the historical baseline
docker compose exec jupyter python work/src/scripts/part2_prepare_tables.py
docker compose exec jupyter python work/src/scripts/part2_baseline.py

# 3. Producer - replay mode (--speed 60 = one hour of data per minute)
docker compose exec jupyter python work/src/producer.py --mode replay --speed 60

# 4. Producer for the too-late events test (section 4 of the notebook):
#    5 % of the listens held back and sent 200 min late, on the topic listens-late
docker compose exec jupyter python work/src/producer.py --speed 0 --topic listens-late \
  --late-fraction 0.05 --late-minutes 200
```

5. **Streaming notebook.** In Jupyter (http://localhost:8889), open `src/part2.ipynb` and run all cells in order:

| Section | What it does |
|---|---|
| 1. Read the Kafka topic | explicit schema, JSON parsing, first micro-batch |
| 2. Cleaning | status per message, quarantine, de-duplication within a 3 h watermark |
| 3. Event-time windows | 10-min windows, 3 h vs 30 min watermark |
| 4. Too-late events | same windows on `listens-late` |
| 5. Join with the Part 1 tables | country and followed artists per window |
| 6. Restart from the checkpoint | stop after 20 micro-batches, restart, same result |
| 7. Comparison with the history | countries and followed artists vs the 6-8 Oct history, spikes per window |

Outputs and checkpoints are in `data/stream/notebook/` and `data/checkpoints/notebook/`, emptied at each run.

`src/scripts/` holds the first version of Part 2 as Python scripts. They give the same results as the notebook and are used by `run_part2.sh`.

**Producer - live mode** (public ListenBrainz users, at most one API call per second; `--record` saves the events so the session can be replayed with `--sample`):

```bash
docker compose exec jupyter python work/src/producer.py --mode live --users name1,name2 \
  --run-seconds 300 --record data/sample/live.jsonl.gz
```

Set a User-Agent with a contact in the environment variable `LB_USER_AGENT`, as asked by ListenBrainz.

**Continuous mode (scripts):** add `--run-seconds N` to `part2_pipeline.py` to keep the query running on new events (trigger every 10 s).

**All steps and experiments at once, with the scripts** (cleaning, watermark, late events, stop/restart, analysis), with a summary at the end:

```bash
./run_part2.sh --skip-prepare                                         # Linux / macOS
powershell -ExecutionPolicy Bypass -File run_part2.ps1 -SkipPrepare   # Windows
```
