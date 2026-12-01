#!/usr/bin/env bash
# Part 2 - runs every step and experiment in order, then prints a summary.
#
# Usage (from the repository root, Docker running):
#   ./run_part2.sh                 # everything
#   ./run_part2.sh --skip-prepare  # Part 1 tables already built
#
# Full logs of every step are written to logs/part2/<step>.log
# (same steps as run_part2.ps1 for Windows)
set -u
SKIP_PREPARE=0
[ "${1:-}" = "--skip-prepare" ] && SKIP_PREPARE=1

LOG_DIR=logs/part2
mkdir -p "$LOG_DIR"
SUMMARY=()
START=$(date +%s)
PY=(docker compose exec -T jupyter python)
TOPICS=(docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092)

summary() {
  echo; echo "================ SUMMARY ================"
  printf '%s\n' "${SUMMARY[@]}"
  echo "total: $(( ($(date +%s) - START) / 60 )) min, logs in $LOG_DIR"
}

# step <name> <grep pattern> <command...>
step() {
  local name=$1 pattern=$2; shift 2
  local log="$LOG_DIR/$name.log" t0; t0=$(date +%s)
  echo; echo "=== [$(date +%H:%M:%S)] $name ==="; echo "    $*"
  "$@" > "$log" 2>&1
  local code=$? mins=$(( ($(date +%s) - t0) / 60 ))
  local found; found=$(grep -E "$pattern" "$log" | sed 's/^ *//' | tr '\n' '|' )
  grep -E "$pattern" "$log" | sed 's/^/    /'
  if [ $code -ne 0 ]; then
    echo "    FAILED (exit $code) - see $log"
    SUMMARY+=("$(printf '%-22s FAILED (%s min) -> %s' "$name" "$mins" "$log")")
    summary; exit 1
  fi
  echo "    OK ($mins min)"
  SUMMARY+=("$(printf '%-22s OK (%s min)  %s' "$name" "$mins" "$found")")
}

# 0. environment + clean topics (a second replay into the same topic would duplicate every listen)
step 00_docker_up "Started|Healthy|Running" docker compose up -d --build
for t in listens listens-late; do "${TOPICS[@]}" --delete --topic "$t" > /dev/null 2>&1; done
sleep 5
step 00_topic_listens "Created|exists" "${TOPICS[@]}" --create --if-not-exists --topic listens \
  --partitions 3 --replication-factor 1

# 1. Part 1 tables + historical reference
if [ $SKIP_PREPARE -eq 0 ]; then
  step 01_prepare_tables "artist_clean|artist_country" "${PY[@]}" work/src/part2_prepare_tables.py
  step 02_baseline "countries \(incl|candidate artists" "${PY[@]}" work/src/part2_baseline.py
fi

# 2. replay the recorded sample into Kafka
step 03_producer "^done in|^stats" "${PY[@]}" work/src/producer.py --mode replay --speed 60

# 3. Kafka -> Spark with explicit schema, cleaning, windows + watermark
step 04_read_kafka "micro-batches in" "${PY[@]}" work/src/part2_stream.py
step 05_clean "messages read from Kafka|duplicates dropped|too late \(beyond|rows written to listens_clean" \
  "${PY[@]}" work/src/part2_clean.py
step 06_window_wm3h "too late \(beyond|windows final" "${PY[@]}" work/src/part2_window.py
step 07_window_wm30m "too late \(beyond|dedupeWithinWatermark" "${PY[@]}" work/src/part2_window.py \
  --watermark "30 minutes" --run window_wm30m

# 4. too-late events experiment (5 % of the events sent 200 min late, watermark 3 h)
step 08_producer_late "^stats" "${PY[@]}" work/src/producer.py --speed 0 --topic listens-late \
  --late-fraction 0.05 --late-minutes 200
step 09_window_late "too late \(beyond" "${PY[@]}" work/src/part2_window.py --topic listens-late --run window_late200

# 5. final pipeline (join with Part 1, sink + checkpoint), restart test, analysis
step 10_pipeline "rows written|batches committed" "${PY[@]}" work/src/part2_pipeline.py
step 11_restart_stop ">>> stopping|batches committed" "${PY[@]}" work/src/part2_pipeline.py \
  --run restart --stop-after-batches 20
step 12_restart_resume "restarting from|IDENTICAL|results differ" "${PY[@]}" work/src/part2_pipeline.py \
  --run restart --keep --compare-with pipeline
step 13_analysis "total variation distance|Spikes in a single window" "${PY[@]}" work/src/part2_analysis.py

"${TOPICS[@]}" --delete --topic listens-late > /dev/null 2>&1
summary
echo "Full analysis: $LOG_DIR/13_analysis.log | CSV: data/stream/pipeline/analysis/"
