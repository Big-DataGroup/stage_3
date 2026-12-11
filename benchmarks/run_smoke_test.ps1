param(
    [Parameter(Mandatory=$true)]
    [ValidateSet("A", "B")]
    [string]$Design,

    [string]$Worker1Url = "http://10.22.146.72:8081",
    [string]$Worker2Url = "http://10.22.146.73:8082",
    [string]$QueriesFile = "benchmarks\queries.json",
    [string]$OutputDir = "experiment-results-smoke"
)

$ErrorActionPreference = "Stop"
if (Test-Path $OutputDir) { Remove-Item -Recurse -Force $OutputDir }
New-Item -ItemType Directory -Force -Path $OutputDir | Out-Null

$indexMetricsLog = Join-Path $OutputDir "indexing_metrics_design_${Design}.csv"
"timestamp,design,step,base_docs,probe_batch_size,final_docs,apply_and_publish_ms,publish_rate_docs_per_sec,w1_version,w2_version" | Out-File -FilePath $indexMetricsLog -Encoding utf8

$resourceLog = Join-Path $OutputDir "process_resources_design_${Design}.csv"
"timestamp,design,run_id,document_count,pid,process_role,cpu_delta_s,ram_working_set_mb,ram_private_mb" | Out-File -FilePath $resourceLog -Encoding utf8

function Get-Status($url) {
    try { return Invoke-RestMethod -Uri "$url/internal/index/status" -Method Get -TimeoutSec 5 } catch { return $null }
}

function Get-DocCount($statusObj) {
    if ($statusObj -and $statusObj.documents) { return ($statusObj.documents.PSObject.Properties | Measure-Object).Count }
    return 0
}

function Wait-For-TargetDocs($targetDocs) {
    $sw = [System.Diagnostics.Stopwatch]::StartNew()
    while ($true) {
        $s1 = Get-Status $Worker1Url
        $s2 = Get-Status $Worker2Url
        $c1 = Get-DocCount $s1
        $c2 = Get-DocCount $s2
        if ($s1 -and $s1.ready -eq $true -and $c1 -ge $targetDocs) {
            $sw.Stop()
            return @{ ElapsedMs = $sw.ElapsedMilliseconds; DocsW1 = $c1; DocsW2 = $c2; VerW1 = $s1.version; VerW2 = if ($s2) { $s2.version } else { 0 } }
        }
        if ($sw.Elapsed.TotalSeconds -gt 45) {
            throw "Timeout esperando ready=true y docs >= $targetDocs (actual: ready=$($s1.ready), docs=$c1)"
        }
        Start-Sleep -Milliseconds 500
    }
}

function Ingest-Split($idsW1, $idsW2) {
    if ($idsW1.Count -gt 0) {
        Invoke-RestMethod -Uri "$Worker1Url/internal/ingest" -Method Post -ContentType "application/json" -Body ('{"book_ids":' + ($idsW1 | ConvertTo-Json -Compress) + '}') | Out-Null
    }
    if ($idsW2.Count -gt 0) {
        Invoke-RestMethod -Uri "$Worker2Url/internal/ingest" -Method Post -ContentType "application/json" -Body ('{"book_ids":' + ($idsW2 | ConvertTo-Json -Compress) + '}') | Out-Null
    }
}

function Get-JavaProcessSnapshots() {
    $snaps = @{}
    $procs = Get-CimInstance Win32_Process -Filter "Name = 'java.exe'" -ErrorAction SilentlyContinue
    foreach ($p in $procs) {
        $role = "unknown"
        if ($p.CommandLine -match "--role=([^\s]+)") { $role = $Matches[1] }
        if ($p.CommandLine -match "--port=(\d+)") { $role = "${role}:$($Matches[1])" }
        $gp = Get-Process -Id $p.ProcessId -ErrorAction SilentlyContinue
        if ($gp) {
            $snaps[$p.ProcessId] = @{ Role = $role; Cpu = $gp.CPU; WorkingSetMB = [math]::Round($gp.WorkingSet64 / 1MB, 2); PrivateMB = [math]::Round($gp.PrivateMemorySize64 / 1MB, 2) }
        }
    }
    return $snaps
}

function Run-MeasuredBenchmark($runId, $concurrency, $durSec) {
    $s1 = Get-Status $Worker1Url
    $docCount = Get-DocCount $s1
    $before = Get-JavaProcessSnapshots

    Write-Host "[$runId] docs=$docCount | c=$concurrency | dur=${durSec}s" -ForegroundColor Yellow
    python benchmarks\benchmark.py --run-id $runId --design $Design --base-url $Worker1Url `
        --queries $QueriesFile --output-dir $OutputDir --concurrency $concurrency `
        --warmup-seconds 2 --duration-seconds $durSec

    $after = Get-JavaProcessSnapshots
    $ts = (Get-Date).ToString("o")
    foreach ($procId in $after.Keys) {
        $a = $after[$procId]
        $bCpu = if ($before.ContainsKey($procId)) { $before[$procId].Cpu } else { $a.Cpu }
        $cpuDelta = [math]::Round(($a.Cpu - $bCpu), 3)
        "$ts,$Design,$runId,$docCount,$procId,$($a.Role),$cpuDelta,$($a.WorkingSetMB),$($a.PrivateMB)" | Out-File -FilePath $resourceLog -Append -Encoding utf8
    }

    $metaPath = Join-Path (Join-Path $OutputDir $runId) "corpus_meta.json"
    @{ document_count = $docCount; design = $Design; concurrency = $concurrency } | ConvertTo-Json | Out-File -FilePath $metaPath -Encoding utf8
}

# 1. Prueba de escalabilidad + lote fijo de 4 libros (usa IDs ya descargados: 11..20)
Write-Host "=== 1. Smoke: Ingesta y lote fijo ===" -ForegroundColor Cyan
Ingest-Split -idsW1 @(11,12,13) -idsW2 @(14,15,16)
$baseRes = Wait-For-TargetDocs -targetDocs 6

Ingest-Split -idsW1 @(17,18) -idsW2 @(19,20)
$probeRes = Wait-For-TargetDocs -targetDocs 10
$rate = if ($probeRes.ElapsedMs -gt 0) { [math]::Round(4 / ($probeRes.ElapsedMs / 1000.0), 3) } else { 0 }
"$((Get-Date).ToString('o')),$Design,smoke_scale,$($baseRes.DocsW1),4,$($probeRes.DocsW1),$($probeRes.ElapsedMs),$rate,$($probeRes.VerW1),$($probeRes.VerW2)" | Out-File -FilePath $indexMetricsLog -Append -Encoding utf8

Run-MeasuredBenchmark -runId "design-$($Design.ToLower())-scale_smoke-c8" -concurrency 8 -durSec 6

# 2. Prueba de barrido de concurrencia (2 niveles x 1 rep x 6s)
Write-Host "=== 2. Smoke: Barrido de concurrencia ===" -ForegroundColor Cyan
foreach ($c in @(1, 8)) {
    Run-MeasuredBenchmark -runId "design-$($Design.ToLower())-sweep-c${c}-rep1" -concurrency $c -durSec 6
}

# 3. Prueba de carga mixta (8s con 1 lote paralelo)
Write-Host "=== 3. Smoke: Carga mixta ===" -ForegroundColor Cyan
$job = Start-Job -ScriptBlock {
    param($w1, $w2)
    try { Invoke-RestMethod -Uri "$w1/internal/ingest" -Method Post -ContentType "application/json" -Body '{"book_ids":[21,22]}' | Out-Null } catch {}
    try { Invoke-RestMethod -Uri "$w2/internal/ingest" -Method Post -ContentType "application/json" -Body '{"book_ids":[23,24]}' | Out-Null } catch {}
} -ArgumentList $Worker1Url, $Worker2Url

Run-MeasuredBenchmark -runId "design-$($Design.ToLower())-mixed-load" -concurrency 8 -durSec 8
Wait-Job $job | Remove-Job

Write-Host "`nSmoke test completado sin errores en $OutputDir" -ForegroundColor Green