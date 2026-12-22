<#
.SYNOPSIS
    Tarik data terbaru dari Kafka broker Kesan -> Bronze -> Silver -> Gold -> Postgres mart lokal.
    Mendukung mode sekali jalan (default) atau loop berkala (-Loop -IntervalMinutes 15).

.EXAMPLE
    .\scripts\refresh_live.ps1
    .\scripts\refresh_live.ps1 -IncludeDQ
    .\scripts\refresh_live.ps1 -Loop -IntervalMinutes 15 -IncludeDQ
#>
param(
    [string]$KafkaBootstrap = "100.102.224.96:9092",
    [string]$Checkpoint = "s3a://traffic/checkpoints/bronze_kesan",
    # Tetap menerima flag lama. Gate selalu aktif, termasuk saat tanpa flag.
    [switch]$IncludeDQ,
    [switch]$Loop,
    [ValidateRange(1, 1440)]
    [int]$IntervalMinutes = 15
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

function Invoke-LiveRefresh {
    $startedAt = Get-Date
    Write-Host "`n=== Siklus dimulai: $($startedAt.ToString('yyyy-MM-dd HH:mm:ss')) ===" -ForegroundColor Magenta

    $cycle = [guid]::NewGuid().ToString()
    $jobs = [ordered]@{
        bronze = @("-e", "KAFKA_BOOTSTRAP=$KafkaBootstrap", "spark", "platform/spark/bronze_stream.py", "--once", "--checkpoint", $Checkpoint)
        silver = @("spark", "platform/spark/silver_stream.py", "--once")
        gold = @("spark", "platform/spark/build_gold.py")
        publish = @("spark", "platform/spark/publish_marts.py")
    }
    try {
        foreach ($stage in $jobs.Keys) {
            $started = [DateTime]::UtcNow.ToString("o")
            Write-Host "[$cycle] $stage" -ForegroundColor Cyan
            $jobArgs = $jobs[$stage]
            docker compose run --rm @jobArgs
            $jobFailed = $LASTEXITCODE -ne 0
            $auditArgs = @($stage, "--cycle", $cycle, "--started", $started, "--checkpoint", $Checkpoint)
            if ($jobFailed) { $auditArgs += "--failed" }
            docker exec traffic-prefect-worker python -m traffic_platform.live_quality @auditArgs
            Assert-LastExit "DQ / lineage $stage"
            if ($jobFailed) { throw "Spark $stage gagal" }
        }
    }
    finally {
        # Tampilkan kegagalan juga di ops. Jangan pernah menerbitkan mart saat gate gagal.
        docker exec -e SVC_ETL_PASSWORD traffic-prefect-worker python -m traffic_platform.publish_ops
        if ($LASTEXITCODE -ne 0) { Write-Warning "Publish ops gagal untuk $cycle" }
    }
    Assert-LastExit "Publish Ops"

    Write-Host "`nRingkasan mart Postgres lokal:" -ForegroundColor Green
    docker exec traffic-postgres psql -U traffic -d traffic -c "SELECT 'mart_traffic_hourly' AS tbl, count(*), max(hour_start AT TIME ZONE 'Asia/Jakarta') AS latest_wib FROM mart.mart_traffic_hourly UNION ALL SELECT 'mart_violation_hourly', count(*), max(hour_start AT TIME ZONE 'Asia/Jakarta') FROM mart.mart_violation_hourly UNION ALL SELECT 'mart_camera_daily', count(*), max(date::timestamptz AT TIME ZONE 'Asia/Jakarta') FROM mart.mart_camera_daily UNION ALL SELECT 'mart_predictions', count(*), max(hour_start AT TIME ZONE 'Asia/Jakarta') FROM mart.mart_predictions;"
    Assert-LastExit "Verifikasi SQL Mart"

    $elapsed = [math]::Round(((Get-Date) - $startedAt).TotalSeconds, 1)
    Write-Host "`nSiklus selesai dalam ${elapsed}s! Silakan refresh https://localhost/ di browser." -ForegroundColor Green
}

$previousPassword = $env:SVC_ETL_PASSWORD
try {
    $etlPassword = Get-ServicePassword -KeyName "SVC_ETL_PASSWORD"
    $env:SVC_ETL_PASSWORD = $etlPassword

    if (-not $Loop) {
        Invoke-LiveRefresh
        return
    }

    Write-Host "Mode LOOP aktif (jeda ${IntervalMinutes} menit antar siklus). Tekan Ctrl+C untuk berhenti." -ForegroundColor Yellow
    Write-Host "Catatan: jangan jalankan 2 terminal refresh_live.ps1 bersamaan agar checkpoint Delta tidak bentrok." -ForegroundColor Yellow

    while ($true) {
        try {
            Invoke-LiveRefresh
        }
        catch {
            Write-Warning "Siklus gagal: $($_.Exception.Message). Akan dicoba lagi pada siklus berikutnya."
        }

        $nextRun = (Get-Date).AddMinutes($IntervalMinutes)
        Write-Host "Menunggu ${IntervalMinutes} menit (siklus berikutnya sekitar $($nextRun.ToString('HH:mm:ss')))..." -ForegroundColor DarkGray
        Start-Sleep -Seconds ($IntervalMinutes * 60)
    }
}
finally {
    $env:SVC_ETL_PASSWORD = $previousPassword
    Pop-Location
}
