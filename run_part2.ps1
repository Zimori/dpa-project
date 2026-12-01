# Part 2 - runs every step and experiment in order, then prints a summary.
#
# Usage (from the repository root, Docker Desktop running):
#   powershell -ExecutionPolicy Bypass -File run_part2.ps1
#   powershell -ExecutionPolicy Bypass -File run_part2.ps1 -SkipPrepare   # Part 1 tables already built
#
# Full logs of every step are written to logs\part2\<step>.log
# Takes about 1 h 15 on an 8 GB laptop (light Spark configuration).

param([switch]$SkipPrepare)

# "Continue": docker and Spark write progress to stderr, which must not stop the script
# (each step is checked with its exit code instead)
$ErrorActionPreference = "Continue"
$logDir = "logs\part2"
New-Item -ItemType Directory -Force $logDir | Out-Null
$summary = @()
$start = Get-Date

function Invoke-Step {
    param([string]$Name, [string[]]$Cmd, [string[]]$Expect)
    $log = Join-Path $logDir "$Name.log"
    $t0 = Get-Date
    Write-Host ""
    Write-Host "=== [$((Get-Date).ToString('HH:mm:ss'))] $Name ===" -ForegroundColor Cyan
    Write-Host "    docker $($Cmd -join ' ')"
    & docker @Cmd *> $log
    $code = $LASTEXITCODE
    $mins = [math]::Round(((Get-Date) - $t0).TotalMinutes, 1)
    # Windows PowerShell wraps docker's stderr as error records: keep only the message text
    $lines = Select-String -Path $log -Pattern $Expect |
        Where-Object { $_.Line -notmatch "CategoryInfo|FullyQualifiedErrorId" } |
        ForEach-Object { ($_.Line -replace "^\s*docker(\.exe)?\s*:\s*", "").Trim() }
    foreach ($l in $lines) { Write-Host "    $l" }
    if ($code -ne 0) {
        Write-Host "    FAILED (exit $code) - see $log" -ForegroundColor Red
        $script:summary += "{0,-22} FAILED ({1} min) -> {2}" -f $Name, $mins, $log
        Write-Summary
        exit 1
    }
    Write-Host "    OK ($mins min)" -ForegroundColor Green
    $script:summary += "{0,-22} OK ({1} min)  {2}" -f $Name, $mins, ($lines -join " | ")
}

function Write-Summary {
    Write-Host ""
    Write-Host "================ SUMMARY ================" -ForegroundColor Yellow
    $summary | ForEach-Object { Write-Host $_ }
    Write-Host ("total: {0} min, logs in {1}" -f [math]::Round(((Get-Date) - $start).TotalMinutes, 1), $logDir)
}

$py = @("compose", "exec", "-T", "jupyter", "python")
$kafkaTopics = @("compose", "exec", "-T", "kafka", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "localhost:9092")

# --- 0. environment + clean topics (a second replay into the same topic would duplicate every listen)
Invoke-Step "00_docker_up" @("compose", "up", "-d", "--build") @("Started", "Healthy", "Running")
foreach ($t in "listens", "listens-late") {
    & docker @kafkaTopics --delete --topic $t *> $null
}
Start-Sleep -Seconds 5
Invoke-Step "00_topic_listens" ($kafkaTopics + @("--create", "--if-not-exists", "--topic", "listens",
    "--partitions", "3", "--replication-factor", "1")) @("Created", "exists")

# --- 1. Part 1 tables + historical reference
if (-not $SkipPrepare) {
    Invoke-Step "01_prepare_tables" ($py + "work/src/part2_prepare_tables.py") @("artist_clean", "artist_country")
    Invoke-Step "02_baseline" ($py + "work/src/part2_baseline.py") @("countries \(incl", "candidate artists")
}

# --- 2. replay the recorded sample into Kafka
Invoke-Step "03_producer" ($py + @("work/src/producer.py", "--mode", "replay", "--speed", "60")) @("^done in", "^stats")

# --- 3. Kafka -> Spark with explicit schema, cleaning, windows + watermark
Invoke-Step "04_read_kafka" ($py + "work/src/part2_stream.py") @("micro-batches in")
Invoke-Step "05_clean" ($py + "work/src/part2_clean.py") @("messages read from Kafka", "duplicates dropped",
    "too late \(beyond", "rows written to listens_clean")
Invoke-Step "06_window_wm3h" ($py + "work/src/part2_window.py") @("too late \(beyond", "windows final")
Invoke-Step "07_window_wm30m" ($py + @("work/src/part2_window.py", "--watermark", "30 minutes",
    "--run", "window_wm30m")) @("too late \(beyond", "dedupeWithinWatermark")

# --- 4. too-late events experiment (5 % of the events sent 200 min late, watermark 3 h)
Invoke-Step "08_producer_late" ($py + @("work/src/producer.py", "--speed", "0", "--topic", "listens-late",
    "--late-fraction", "0.05", "--late-minutes", "200")) @("^stats")
Invoke-Step "09_window_late" ($py + @("work/src/part2_window.py", "--topic", "listens-late",
    "--run", "window_late200")) @("too late \(beyond")

# --- 5. final pipeline (join with Part 1, sink + checkpoint), restart test, analysis
Invoke-Step "10_pipeline" ($py + "work/src/part2_pipeline.py") @("rows written", "batches committed")
Invoke-Step "11_restart_stop" ($py + @("work/src/part2_pipeline.py", "--run", "restart",
    "--stop-after-batches", "20")) @(">>> stopping", "batches committed")
Invoke-Step "12_restart_resume" ($py + @("work/src/part2_pipeline.py", "--run", "restart", "--keep",
    "--compare-with", "pipeline")) @("restarting from", "IDENTICAL", "results differ")
Invoke-Step "13_analysis" ($py + "work/src/part2_analysis.py") @("total variation distance",
    "Spikes in a single window")

& docker @kafkaTopics --delete --topic listens-late *> $null
Write-Summary
Write-Host "Full analysis: logs\part2\13_analysis.log  |  CSV: data\stream\pipeline\analysis\"
