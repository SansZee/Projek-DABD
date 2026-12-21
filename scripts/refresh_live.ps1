<#
.SYNOPSIS
    Tarik data terbaru dari Kafka broker Kesan -> Bronze -> Silver -> Gold -> Postgres mart lokal.

.EXAMPLE
    .\scripts\refresh_live.ps1
    .\scripts\refresh_live.ps1 -IncludeDQ
    .\scripts\refresh_live.ps1 -KafkaBootstrap "100.102.224.96:9092"
#>
param(
    [string]$KafkaBootstrap = "100.102.224.96:9092",
    [string]$Checkpoint = "s3a://traffic/checkpoints/bronze_kesan",
    [switch]$IncludeDQ
)

$ErrorActionPreference = "Stop"
$RepoRoot = Resolve-Path (Join-Path $PSScriptRoot "..")
Push-Location $RepoRoot

function Get-ServicePassword {
    param([string]$KeyName)
    foreach ($candidate in @("platform\.env", ".env")) {
        if (-not (Test-Path $candidate)) { continue }
        $line = Get-Content $candidate | Where-Object { $_ -match "^$KeyName=" } | Select-Object -First 1
        if ($line) {
            $value = ($line -replace "^$KeyName=", "").Trim().Trim('"').Trim("'")
            if ($value) { return $value }
        }
    }
    throw "Kunci $KeyName tidak ditemukan atau kosong di platform\.env maupun .env"
}

function Assert-LastExit {
    param([string]$StepName)
    if ($LASTEXITCODE -ne 0) {
        throw "Langkah gagal ($StepName) dengan exit code $LASTEXITCODE."
    }
}

try {
    $etlPassword = Get-ServicePassword -KeyName "SVC_ETL_PASSWORD"
    $env:SVC_ETL_PASSWORD = $etlPassword

    Write-Host "[1/4] Bronze: menarik event baru dari Kafka ($KafkaBootstrap)..." -ForegroundColor Cyan
    docker compose run --rm -e "KAFKA_BOOTSTRAP=$KafkaBootstrap" spark platform/spark/bronze_stream.py --once --checkpoint $Checkpoint
    Assert-LastExit "Bronze"

    Write-Host "[2/4] Silver: memproses Bronze -> Silver Delta..." -ForegroundColor Cyan
    docker compose run --rm spark platform/spark/silver_stream.py --once
    Assert-LastExit "Silver"

    Write-Host "[3/4] Gold: membangun facts, agregat, dan features_camera_hourly..." -ForegroundColor Cyan
    docker compose run --rm spark platform/spark/build_gold.py
    Assert-LastExit "Gold"

    Write-Host "[4/4] Publish: upsert Gold -> Postgres mart lokal..." -ForegroundColor Cyan
    docker compose run --rm spark platform/spark/publish_marts.py
    Assert-LastExit "Publish Mart"

    Write-Host "`nRingkasan mart Postgres lokal:" -ForegroundColor Green
    docker exec traffic-postgres psql -U traffic -d traffic -c "SELECT 'mart_traffic_hourly' AS tbl, count(*), max(hour_start AT TIME ZONE 'Asia/Jakarta') AS latest_wib FROM mart.mart_traffic_hourly UNION ALL SELECT 'mart_violation_hourly', count(*), max(hour_start AT TIME ZONE 'Asia/Jakarta') FROM mart.mart_violation_hourly UNION ALL SELECT 'mart_camera_daily', count(*), max(date::timestamptz AT TIME ZONE 'Asia/Jakarta') FROM mart.mart_camera_daily UNION ALL SELECT 'mart_predictions', count(*), max(hour_start AT TIME ZONE 'Asia/Jakarta') FROM mart.mart_predictions;"
    Assert-LastExit "Verifikasi SQL Mart"

    if ($IncludeDQ) {
        Write-Host "`nMenjalankan refresh DQ..." -ForegroundColor Cyan
        & (Join-Path $PSScriptRoot "refresh_dq.ps1")
    }

    Write-Host "`nSelesai! Silakan refresh https://localhost/ di browser." -ForegroundColor Green
}
finally {
    Remove-Item Env:SVC_ETL_PASSWORD -ErrorAction SilentlyContinue
    Pop-Location
}
