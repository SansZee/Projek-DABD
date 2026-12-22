<#
.SYNOPSIS
    Menjalankan ulang pengecekan Data Quality (DQ) pada MinIO lokal lalu mem-publish hasilnya ke Postgres ops.dq_report.
    Mendukung mode sekali jalan (default) atau loop berkala (-Loop -IntervalMinutes 15).

.EXAMPLE
    .\scripts\refresh_dq.ps1
    .\scripts\refresh_dq.ps1 -Loop -IntervalMinutes 15
#>
param(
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

function Invoke-DqRefresh {
    param([string]$Password)

    Write-Host "[1/2] Menjalankan pengecekan DQ (6 dataset)..." -ForegroundColor Cyan
    docker exec traffic-prefect-worker python -m traffic_platform.dq
    Assert-LastExit "DQ Run"

    Write-Host "[2/2] Mem-publish hasil DQ & pipeline_runs ke Postgres ops.*..." -ForegroundColor Cyan
    docker exec -e "POSTGRES_PASSWORD=$Password" traffic-prefect-worker python -m traffic_platform.publish_ops
    Assert-LastExit "Publish Ops"

    Write-Host "`nRingkasan ops.dq_report terbaru:" -ForegroundColor Green
    docker exec traffic-postgres psql -U traffic -d traffic -c "SELECT checked_at::date AS tanggal, count(*) AS total_rows, count(*) FILTER (WHERE rule = '__dataset__') AS datasets, count(*) FILTER (WHERE rule = '__dataset__' AND status = 'pass') AS pass_datasets FROM ops.dq_report GROUP BY checked_at::date ORDER BY tanggal DESC LIMIT 5;"
    Assert-LastExit "Verifikasi SQL DQ"

    Write-Host "`nSelesai! Silakan refresh https://localhost/ untuk melihat status DQ terbaru." -ForegroundColor Green
}

try {
    $etlPassword = Get-ServicePassword -KeyName "SVC_ETL_PASSWORD"

    if (-not $Loop) {
        Invoke-DqRefresh -Password $etlPassword
        return
    }

    Write-Host "Mode LOOP DQ aktif (jeda ${IntervalMinutes} menit antar siklus). Tekan Ctrl+C untuk berhenti." -ForegroundColor Yellow

    while ($true) {
        try {
            Write-Host "`n=== DQ siklus dimulai: $((Get-Date).ToString('yyyy-MM-dd HH:mm:ss')) ===" -ForegroundColor Magenta
            Invoke-DqRefresh -Password $etlPassword
        }
        catch {
            Write-Warning "Siklus DQ gagal: $($_.Exception.Message). Akan dicoba lagi pada siklus berikutnya."
        }

        $nextRun = (Get-Date).AddMinutes($IntervalMinutes)
        Write-Host "Menunggu ${IntervalMinutes} menit (siklus DQ berikutnya sekitar $($nextRun.ToString('HH:mm:ss')))..." -ForegroundColor DarkGray
        Start-Sleep -Seconds ($IntervalMinutes * 60)
    }
}
finally {
    Pop-Location
}
