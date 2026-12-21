# Music Artist Bridge Detection

**Question:** Do certain music artists act as bridges that connect different countries or genres, and does that structural role show up in how people listen to them?

This repository contains our DISS-DPA project.

- **Part 1 (Volume)** uses Spark SQL on ListenBrainz listening data joined with MusicBrainz artist metadata.
- **Part 2 (Velocity)** replays timestamped ListenBrainz listens through Kafka and processes them with Spark Structured Streaming, joined with the Part 1 Parquet tables. Sub-question: *can we detect shifts in artist popularity or cross-country reach in real time as listening events arrive?* See [Part 2](#part-2--velocity-kafka--spark-structured-streaming).
- **Part 3 (Graphs)** builds a graph of artists with GraphFrames from the Part 1 tables. Sub-question: *which artists bridge national music communities, and is this role linked to Parts 1 and 2?* See [Part 3](#part-3--graphs-graphframes).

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

This downloads the data used in the reports (about 2.2 GB) from the [`data_for_oct2026` release](https://github.com/Zimori/dpa-project/releases/tag/data_for_oct2026). MetaBrainz no longer serves these dumps.

To test the pipeline with up-to-date data, run `./get_data.sh --latest` in a fresh clone: it downloads the current MusicBrainz full export (about 7.2 GB, can take over an hour) and the current ListenBrainz dumps, as MetaBrainz serves them that day. The numbers will differ from the reports.

3. **Start the environment** (Kafka + JupyterLab with PySpark 3.5.3, the Kafka connector and GraphFrames):

```bash
   docker compose up -d --build
```

The Jupyter web interface is then available at http://localhost:8889.

4. **Run the pipeline.** In Jupyter, open `src/part1.ipynb` and run all cells in order. The notebook does the ingestion, the data cleaning and the Spark SQL analysis. Parquet tables are in `work/data/processed/`.

The notebook reads only the 12 ListenBrainz dumps of 6–18 October 2026 (39,431,528 listens) used in the Part 1 report, and stops at the dump check with the newer dumps of `--latest`. Spark uses up to 6 GB of memory here: give Docker at least 8 GB.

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

---

## Part 3 – Graphs (GraphFrames)

**Sub-question:** which artists bridge national music communities, do these communities follow borders, and is the bridge role linked to the user diversity of Part 1 and the stream lifts of Part 2?

**Graph model** (undirected, weighted property graph)
- **vertex** = an artist listened in Part 1 (MusicBrainz MBID), with origin country, listens and listeners
- **edge `co_credit`** = two artists credited on the same listened recording, weight = number of recordings
- **edge `mb_relation`** = MusicBrainz musical relation (collaboration, member of band, subgroup, supporting musician)

### GraphFrames installation

Nothing to install by hand: the Docker image adds it.
- Python package `graphframes-py==0.10.1` (`jupyter/requirements.txt`)
- Spark package `io.graphframes:graphframes-spark3_2.12:0.10.1` (Maven Central), downloaded at build time by `jupyter/warmup.py` and loaded with `get_spark(graphframes=True)` in `src/scripts/spark_session.py`

After a change of these files, rebuild the image: `docker compose up -d --build`.

### How to run

Needs the data from `./get_data.sh`. The Part 1 and Part 2 tables it also reads are in the repository.

```bash
docker compose up -d --build
docker compose exec jupyter python work/src/scripts/part2_prepare_tables.py
```

Then open `src/part3.ipynb` in Jupyter (http://localhost:8889) and run all cells (can take some time, depending on the machine (7 to 45mins from our tests)). The notebook runs the scripts below in order and shows their tables. Each script can also be run alone, in the same order:

```bash
docker compose exec jupyter python work/src/scripts/part3_build_graph.py --min-weight 2 --min-component 3
```

| Step | Script | What it does |
|---|---|---|
| 1. Construction and cleaning | `part3_build_graph.py` | vertices and edges; dangling edges, self-loops, duplicates, parallel edges, weak edges, isolated vertices, small components |
| 2. Quality rules | `part3_quality_rules.py` | R1 same artist (is person / artist rename) → merge vertices; R2 band member without country → country of the band. Motif queries, repair, counts |
| 3. Exploration | `part3_explore.py` | degrees, connected components, motifs (triangles, bridge chains), country pairs |
| 4. Algorithms | `part3_algorithms.py` | PageRank, label propagation, bridge score |
| 5. Sensitivity | `part3_sensitivity.py` | weak edge threshold 1 / 2 / 3, edge types |
| 6. Link with Parts 1 and 2 | `part3_link.py` | user diversity (Part 1), stream lifts and spikes (Part 2) |

Step 1 reads the listens of the 6-8 October dumps (the history used in Part 2) with the Part 1 cleaning, and writes them to `data/processed/listens_clean_part3`. Results are in `data/processed/graph/`.
