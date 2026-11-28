# Streaming layer on Windows: Kafka (Docker), ingestion API, Snowflake consumer, generator, anomaly detector.
$ErrorActionPreference = "Stop"

$Root = Resolve-Path (Join-Path $PSScriptRoot "..\..")
$Venv = Join-Path $Root ".venv"
$Python = Join-Path $Venv "Scripts\python.exe"
$Requirements = Join-Path $Root "streaming\requirements.txt"
$LogDir = Join-Path $Root "logs"

$KafkaContainer = "kafka-iot"
$KafkaImage = "apache/kafka:3.7.0"
$KafkaPort = 19092
$ApiUrl = "http://127.0.0.1:8001"
$env:KAFKA_SERVERS = "localhost:$KafkaPort"

function Write-Step($Message) { Write-Host "==> $Message" -ForegroundColor Cyan }

Write-Step "Python environment"
if (-not (Test-Path $Python)) { py -3 -m venv $Venv }
$Sentinel = Join-Path $Venv ".installed"
if (-not (Test-Path $Sentinel) -or (Get-Item $Sentinel).LastWriteTime -lt (Get-Item $Requirements).LastWriteTime) {
    & $Python -m pip install --quiet --upgrade pip
    & $Python -m pip install --quiet -r $Requirements
    if ($LASTEXITCODE -ne 0) { throw "pip install failed" }
    New-Item -ItemType File -Force $Sentinel | Out-Null
}

Write-Step "Kafka"
docker info *> $null
if ($LASTEXITCODE -ne 0) { throw "Docker is not running" }
if (-not (docker ps -q -f "name=^$KafkaContainer$")) {
    if (docker ps -aq -f "name=^$KafkaContainer$") {
        docker start $KafkaContainer | Out-Null
    }
    else {
        docker run -d --name $KafkaContainer -p "${KafkaPort}:${KafkaPort}" `
            -e KAFKA_NODE_ID=1 `
            -e "KAFKA_PROCESS_ROLES=broker,controller" `
            -e "KAFKA_LISTENERS=PLAINTEXT://0.0.0.0:${KafkaPort},CONTROLLER://0.0.0.0:9093" `
            -e "KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:${KafkaPort}" `
            -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER `
            -e "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT" `
            -e "KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093" `
            -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 `
            -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 `
            -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 `
            $KafkaImage | Out-Null
    }
}
for ($i = 0; $i -lt 60; $i++) {
    docker exec $KafkaContainer /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server "localhost:$KafkaPort" *> $null
    if ($LASTEXITCODE -eq 0) { break }
    Start-Sleep 1
}
docker exec $KafkaContainer /opt/kafka/bin/kafka-topics.sh --bootstrap-server "localhost:$KafkaPort" `
    --create --if-not-exists --topic sensor-readings --partitions 3 --replication-factor 1 | Out-Null

Write-Step "Python services"
& (Join-Path $PSScriptRoot "stop_streaming.ps1") -KeepKafka
New-Item -ItemType Directory -Force $LogDir | Out-Null

function Start-PipelineProcess($Name, $Script) {
    Start-Process -FilePath $Python -ArgumentList "-u `"$(Join-Path $Root $Script)`"" -WorkingDirectory $Root `
        -RedirectStandardOutput (Join-Path $LogDir "$Name.log") `
        -RedirectStandardError (Join-Path $LogDir "$Name.err.log") -WindowStyle Hidden
}

Start-PipelineProcess "api" "streaming\ingestion_api.py"
$healthy = $false
for ($i = 0; $i -lt 20 -and -not $healthy; $i++) {
    try { Invoke-RestMethod "$ApiUrl/health" -TimeoutSec 5 | Out-Null; $healthy = $true } catch { Start-Sleep 1 }
}
if (-not $healthy) { Get-Content (Join-Path $LogDir "api.err.log") -Tail 20; throw "ingestion API did not start" }

Start-PipelineProcess "consumer" "streaming\snowflake_consumer.py"
Start-Sleep 6
Start-PipelineProcess "generator" "streaming\sensor_generator.py"
Start-PipelineProcess "anomaly_detector" "streaming\anomaly_detector.py"

Write-Host "Streaming is running. Logs: $LogDir" -ForegroundColor Green
