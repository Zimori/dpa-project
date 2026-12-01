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

---

## Part 2 – Velocity (Kafka + Spark Structured Streaming)

### Question

- **Overarching question:** do some artists act as bridges between countries, and does it show in how people listen to them?
- **Part 2 sub-question (from the proposal):** *can we detect shifts in artist popularity or cross-country reach in real time as listening events arrive?*
  - **A. Cross-country reach:** in every 10-minute event-time window, how are the listens spread over the origin countries of the artists, compared with the historical distribution of Part 1? (ListenBrainz has no listener country, so "country" is the artist's origin country, as in Part 1.)
  - **B. Artist popularity:** which followed artists (≥ 100 distinct listeners in the Part 1 data) are listened to much more or less than usual, over the run and inside a single window?

### Pipeline

```
 data/sample/listens_sample.jsonl.gz ──┐   (replay mode)
 ListenBrainz API /1/user/<name>/listens ─┤   (live mode)
                                         ▼
                              src/producer.py ── JSON, key = user ──▶ Kafka topic `listens` (3 partitions)
                                                                          │
                                                                          ▼
 Spark Structured Streaming (src/part2_pipeline.py)
   parse, explicit schema ─▶ validate / quarantine ─▶ watermark 3 h + de-duplication
   ─▶ explode artist MBIDs ─▶ LEFT JOIN Part 1 table artist_country (+ followed artists)
   ─▶ 10-min tumbling window × country × followed artist
   ─▶ Parquet sink (append) + checkpoint
                                         │
                                         ▼
 src/part2_analysis.py: stream vs Part 1 history (country_baseline, artist_baseline)
```

Part 1 Parquet tables used by the stream (in `data/processed/`):

| Table | Built by | Used for |
|---|---|---|
| `artist_clean`, `area_clean` | `part2_prepare_tables.py` (same schemas and cleaning as Part 1) | origin country of every artist |
| `artist_country` | `part2_prepare_tables.py` = `artist_clean ⋈ area_clean` where `area.type = 1` | **streaming join** (MBID → country) |
| `country_baseline`, `artist_baseline` | `part2_baseline.py` from the Part 1 ListenBrainz dumps | historical reference for the comparison |

### Stream source

- **Source:** ListenBrainz listens (MetaBrainz Foundation, **CC0**). Replay mode uses a recorded raw sample, live mode uses the public API (`GET https://api.listenbrainz.org/1/user/<user>/listens`, max 1 call per second, the producer follows the `X-RateLimit-*` headers).
- **Recorded sample (in the repository):** `data/sample/listens_sample.jsonl.gz`: 247,251 raw listens received by ListenBrainz between 2026-10-05 18:00 and 22:00 UTC (**4 h of arrivals**, ≈ 1,030 events per minute). Bulk imports of old histories (played > 24 h before) are left out. Built by `src/make_sample.py` from the Part 1 dumps.
- **Event time:** `listened_at` (when the track was played). `created` is when ListenBrainz received it, and the Kafka timestamp is the arrival in Kafka. In replay, events are sent in **arrival order** (`created`), so they arrive out of order in event time, as in reality.
- **Replay speed:** `--speed 60` = 1 hour of data per minute (default), `--speed 0` = as fast as possible.
- **Message schema** (JSON, same fields as the ListenBrainz dump of Part 1): `listened_at` and `created` (ISO-8601 UTC), `user_id` (replay) or `user_name` (live), `recording_msid`, `artist_name`, `artist_credit_id`, `release_name`, `release_mbid`, `recording_name`, `recording_mbid`, `artist_credit_mbids` (list of artist MBIDs).

### How to reproduce (Part 2)

**One command for everything** (all the steps below and all the experiments, with a summary at the end and full logs in `logs/part2/`, about 1 h 15 on an 8 GB laptop):

```bash
./run_part2.sh                                              # Linux / macOS
powershell -ExecutionPolicy Bypass -File run_part2.ps1      # Windows
```

Add `--skip-prepare` (bash) or `-SkipPrepare` (PowerShell) if the Part 1 tables and the historical reference are already built.

Step by step: all commands run from the repository root, with the containers started (`docker compose up -d --build`). Steps 1 and 2 need the data downloaded by `get_data.sh`. The replay itself only needs the sample already in the repository.

```bash
# 1. Part 1 tables used by the stream (artist_clean, area_clean, artist_country)
docker compose exec jupyter python work/src/part2_prepare_tables.py

# 2. Historical reference from the Part 1 dumps (country_baseline, artist_baseline)
docker compose exec jupyter python work/src/part2_baseline.py

# 3. Send the recorded sample into Kafka (replay mode)
docker compose exec jupyter python work/src/producer.py --mode replay --speed 60

# 4. Streaming pipeline: reads Kafka, writes data/stream/pipeline/windows (+ checkpoint)
docker compose exec jupyter python work/src/part2_pipeline.py

# 5. Answer to the sub-question (prints tables, writes CSV in data/stream/pipeline/analysis/)
docker compose exec jupyter python work/src/part2_analysis.py
```

By default `part2_pipeline.py` processes everything available in the topic and then stops (`availableNow`). Use `--run-seconds N` to keep it running on new events (trigger every 10 s). Start it **before** the producer to see the windows being built as events arrive. Spark creates the topic if it does not exist yet.

**Live mode** (public ListenBrainz users, also records what it sends so the run can be replayed later):

```bash
docker compose exec jupyter python work/src/producer.py --mode live --users name1,name2 --record data/sample/live.jsonl.gz
```

ListenBrainz asks for a User-Agent with a contact. Set yours with the environment variable `LB_USER_AGENT`.

### Experiments

Each script writes its outputs in `data/stream/<run>/` and its checkpoint in `data/checkpoints/<run>/`. A new run with the same name starts from scratch unless `--keep` is given.

| What | Command |
|---|---|
| Read Kafka with the explicit schema | `docker compose exec jupyter python work/src/part2_stream.py` |
| Cleaning with counts per step | `docker compose exec jupyter python work/src/part2_clean.py` |
| Cleaning with injected faults | `producer.py --speed 0 --topic listens-cleantest --dup-fraction 0.03 --malformed-fraction 0.02`, then `part2_clean.py --topic listens-cleantest --run cleantest` |
| Delays, windows and watermark | `docker compose exec jupyter python work/src/part2_window.py` (add `--watermark "30 minutes" --run window_wm30m` to compare) |
| Too-late events | `producer.py --speed 0 --topic listens-late --late-fraction 0.05 --late-minutes 200`, then `part2_window.py --topic listens-late --run window_late200` |
| Stop / restart from the checkpoint | `part2_pipeline.py --run restart --stop-after-batches 20`, then `part2_pipeline.py --run restart --keep --compare-with pipeline` |

(`producer.py`, `part2_clean.py`, … are run like the other scripts: `docker compose exec jupyter python work/src/<script> <options>`.)

### Main design choices

| Choice | Value | Why |
|---|---|---|
| Cleaning | malformed JSON, missing event time / user / artist, `listened_at` before 2002 or more than 1 h after reception → **quarantine** (`data/stream/<run>/quarantine`). Listens without artist MBID are **kept** as country `Unknown`. | Rejected messages are kept with their raw text and reason. Listens without MBID are real listens: they count in the volume and are only excluded from the country comparison. |
| Duplicates | `dropDuplicatesWithinWatermark(user, recording_msid, event_time)` | The state is bounded by the watermark (shown with a 30-min watermark). |
| Window | tumbling, 10 min, on `listened_at` | Fine enough to see "right now", with enough listens per window. |
| Watermark | 3 h | Measured delay played → received: 53 % < 30 min, 84 % < 2 h, **93 % < 3 h**, 99 % < 6 h. With 2 h, 17 % of the listens are dropped as too late; with 30 min, 56 %. |
| Output mode | **append**, Parquet file sink | The file sink only supports append. With the watermark, each window is written once with its final value. |
| Trigger | `availableNow` (replay) or every 10 s (continuous) | 10 s leaves room for the light Spark configuration (batches take 6–20 s). |
| Checkpoint | `data/checkpoints/<run>/pipeline` | Keeps the Kafka offsets and the state (dedup keys, open windows). The restart test gives results identical to an uninterrupted run. |

### Running on a small machine (8 GB RAM)

The containers are limited in `compose.yaml` (Kafka heap 512 MB / 1 GB, Jupyter 3.5 GB), and Spark runs with `local[2]`, a 2 GB driver and 4 shuffle partitions (`src/spark_light.py`; can be overridden with the environment variables `SPARK_MASTER`, `SPARK_DRIVER_MEMORY`, `SPARK_SHUFFLE_PARTITIONS`). Each micro-batch reads at most 5,000 Kafka messages (`--max-offsets`). On Windows, also limit WSL2 in `%USERPROFILE%\.wslconfig` (for example `memory=5GB`).

If the image build fails while downloading PySpark (317 MB) on a slow connection, download it first with a resumable download, then build again:

```bash
curl -L -C - --retry 20 -o jupyter/wheels/pyspark-3.5.3.tar.gz https://files.pythonhosted.org/packages/9a/90/cb80c8cf194958ab9a3242851c62fa5aef1a0b42f2d9642f1e2eca098005/pyspark-3.5.3.tar.gz
docker compose up -d --build
```

The Kafka container is named `kafka` and uses port 9094: stop any other project using the same names (for example the course TP) before starting this one.
