# Laptop Kayla saja. Gunakan volume lama, tanpa port MinIO host.
$ErrorActionPreference = "Stop"

function Get-BatchContainer([string]$Name) {
    $raw = docker inspect --type container $Name
    if ($LASTEXITCODE -ne 0) { throw "Container $Name belum ada. Ikuti docs/runbook.md." }
    return ($raw | ConvertFrom-Json)[0]
}

$original = Get-BatchContainer "traffic-minio"
$worker = Get-BatchContainer "traffic-prefect-worker"
$volume = "traffic-mesh_minio-data"
$network = @($worker.NetworkSettings.Networks.PSObject.Properties.Name |
    Where-Object { $_ -in $original.NetworkSettings.Networks.PSObject.Properties.Name })
if ($network.Count -ne 1 -or $original.Mounts.Name -notcontains $volume) {
    throw "Jaringan atau volume berbeda dari laptop uji. Tidak ada container yang diubah."
}
$writers = @(docker ps --filter "volume=$volume" --format "{{.Names}}")
if ($LASTEXITCODE -ne 0) { throw "Tidak dapat memeriksa pengguna volume." }
if ($writers.Count -gt 1 -or ($writers.Count -eq 1 -and $writers[0] -notin @("traffic-minio", "traffic-batch-minio"))) {
    throw "Volume sudah dipakai layanan lain."
}
if ($writers.Count -eq 0) {
    # Rahasia untuk docker run diteruskan melalui environment proses.
    $keys = @("MINIO_ROOT_USER", "MINIO_ROOT_PASSWORD", "MINIO_CONSOLE_PORT_NUMBER")
    $saved = @{}
    foreach ($key in $keys) { $saved[$key] = [Environment]::GetEnvironmentVariable($key, "Process") }
    try {
        foreach ($key in $keys) {
            $item = $original.Config.Env | Where-Object { $_.StartsWith("$key=") } | Select-Object -First 1
            if (-not $item) { throw "Konfigurasi $key belum tersedia pada container lama." }
            [Environment]::SetEnvironmentVariable($key, $item.Substring($key.Length + 1), "Process")
        }
        docker run -d --rm --name traffic-batch-minio --network $network[0] --network-alias minio `
            -v "$($volume):/bitnami/minio/data" -e MINIO_ROOT_USER -e MINIO_ROOT_PASSWORD `
            -e MINIO_CONSOLE_PORT_NUMBER $original.Image
        if ($LASTEXITCODE -ne 0) { throw "MinIO internal gagal dimulai." }
    }
    finally {
        foreach ($key in $keys) { [Environment]::SetEnvironmentVariable($key, $saved[$key], "Process") }
    }
}
foreach ($name in @("traffic-postgres", "traffic-prefect-server", "traffic-prefect-worker")) {
    if (-not (Get-BatchContainer $name).State.Running) {
        docker start $name
        if ($LASTEXITCODE -ne 0) { throw "Tidak dapat menjalankan $name." }
    }
}
Write-Host "Stack batch sudah dinyalakan. Cek jadwal batch-hourly di Prefect."
