param(
    [Parameter(Mandatory=$true)]
    [ValidateSet("A", "B")]
    [string]$Design,

    [string]$Worker1Url = "http://10.22.146.72:8081",
    [string]$Worker2Url = "http://10.22.146.73:8082",
    [string]$QueriesFile = "benchmarks\queries.json",
    [string]$OutputDir = "experiment-results",
    [int]$WarmupSeconds = 5,
    [int]$DurationSeconds = 45,
    [int]$Repetitions = 2
)

$ErrorActionPreference = "Stop"
New-Item -ItemType Directory -Force -Path $OutputDir | Out-Null

$indexMetricsLog = Join-Path $OutputDir "indexing_metrics_design_${Design}.csv"
"timestamp,design,step,base_docs,probe_batch_size,final_docs,apply_and_publish_ms,publish_rate_docs_per_sec,w1_version,w2_version" | Out-File -FilePath $indexMetricsLog -Encoding utf8

$resourceLog = Join-Path $OutputDir "process_resources_design_${Design}.csv"
"timestamp,design,run_id,document_count,pid,process_role,cpu_delta_s,ram_working_set_mb,ram_private_mb" | Out-File -FilePath $resourceLog -Encoding utf8

function Get-Status($url) {
    try {
        return Invoke-RestMethod -Uri "$url/internal/index/status" -Method Get -TimeoutSec 5
    } catch {
        return $null
    }
}

function Get-DocCount($statusObj) {
    if ($statusObj -and $statusObj.documents) {
        return ($statusObj.documents.PSObject.Properties | Measure-Object).Count
    }
    return 0
}

function Wait-For-TargetDocs($targetDocs) {
    $sw = [System.Diagnostics.Stopwatch]::StartNew()
    while ($true) {
        $s1 = Get-Status $Worker1Url
        $s2 = Get-Status $Worker2Url
        $c1 = Get-DocCount $s1
        $c2 = Get-DocCount $s2
        $minAccept = [math]::Floor($targetDocs * 0.85)

        if ($s1 -and $s1.ready -eq $true -and ($c1 -ge $targetDocs -or ($sw.Elapsed.TotalSeconds -gt 90 -and $c1 -ge $minAccept))) {
            $sw.Stop()
            return @{
                ElapsedMs = $sw.ElapsedMilliseconds
                DocsW1 = $c1
                DocsW2 = $c2
                VerW1 = $s1.version
                VerW2 = if ($s2) { $s2.version } else { 0 }
            }
        }
        Start-Sleep -Milliseconds 500
    }
}

function Ingest-Split($idsW1, $idsW2) {
    if ($idsW1.Count -gt 0) {
        $b1 = '{"book_ids":' + ($idsW1 | ConvertTo-Json -Compress) + '}'
        Invoke-RestMethod -Uri "$Worker1Url/internal/ingest" -Method Post -ContentType "application/json" -Body $b1 | Out-Null
    }
    if ($idsW2.Count -gt 0) {
        $b2 = '{"book_ids":' + ($idsW2 | ConvertTo-Json -Compress) + '}'
        Invoke-RestMethod -Uri "$Worker2Url/internal/ingest" -Method Post -ContentType "application/json" -Body $b2 | Out-Null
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
            $snaps[$p.ProcessId] = @{
                Role = $role
                Cpu = $gp.CPU
                WorkingSetMB = [math]::Round($gp.WorkingSet64 / 1MB, 2)
                PrivateMB = [math]::Round($gp.PrivateMemorySize64 / 1MB, 2)
            }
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
        --warmup-seconds $WarmupSeconds --duration-seconds $durSec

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

# ==============================================================================
# BLOQUE 1 Y 2: ESCALABILIDAD DEL CORPUS (50 -> 150 -> 250 -> 350) + LOTE FIJO DE 25 LIBROS
# ==============================================================================
$steps = @(
    @{ Name = "scale_50";  FillW1 = (11..25 + 1342,1661,2701 | Select-Object -Unique); FillW2 = (26..35);   BaseTarget = 25;  ProbeW1 = (36..48);   ProbeW2 = (49..60);   FinalTarget = 48 },
    @{ Name = "scale_150"; FillW1 = (61..98);                                        FillW2 = (99..135);  BaseTarget = 120; ProbeW1 = (136..148); ProbeW2 = (149..160); FinalTarget = 144 },
    @{ Name = "scale_250"; FillW1 = (161..198);                                      FillW2 = (199..235); BaseTarget = 215; ProbeW1 = (236..248); ProbeW2 = (249..260); FinalTarget = 240 },
    @{ Name = "scale_350"; FillW1 = (261..298);                                      FillW2 = (299..335); BaseTarget = 310; ProbeW1 = (336..348); ProbeW2 = (349..360); FinalTarget = 335 }
)

foreach ($st in $steps) {
    Write-Host "`n=== Preparando base para $($st.Name) ===" -ForegroundColor Cyan
    Ingest-Split -idsW1 $st.FillW1 -idsW2 $st.FillW2
    $baseRes = Wait-For-TargetDocs -targetDocs $st.BaseTarget

    $probeSize = $st.ProbeW1.Count + $st.ProbeW2.Count
    Write-Host "Midendo aplicacion de lote fijo ($probeSize libros) sobre $($baseRes.DocsW1) libros base..." -ForegroundColor Magenta
    Ingest-Split -idsW1 $st.ProbeW1 -idsW2 $st.ProbeW2
    $probeRes = Wait-For-TargetDocs -targetDocs $st.FinalTarget

    $rate = if ($probeRes.ElapsedMs -gt 0) { [math]::Round($probeSize / ($probeRes.ElapsedMs / 1000.0), 3) } else { 0 }
    $ts = (Get-Date).ToString("o")
    "$ts,$Design,$($st.Name),$($baseRes.DocsW1),$probeSize,$($probeRes.DocsW1),$($probeRes.ElapsedMs),$rate,$($probeRes.VerW1),$($probeRes.VerW2)" | Out-File -FilePath $indexMetricsLog -Append -Encoding utf8
    Write-Host "Lote fijo aplicado en $($probeRes.ElapsedMs) ms ($rate docs/s)" -ForegroundColor Green

    Run-MeasuredBenchmark -runId "design-$($Design.ToLower())-$($st.Name)-c8" -concurrency 8 -durSec $DurationSeconds
}

# ==============================================================================
# BLOQUE 3: BARRIDO DE CONCURRENCIA CON REPETICIONES (CORPUS COMPLETO ~350 LIBROS)
# ==============================================================================
$concurrencies = @(1, 4, 8, 16, 32)
foreach ($c in $concurrencies) {
    for ($rep = 1; $rep -le $Repetitions; $rep++) {
        Run-MeasuredBenchmark -runId "design-$($Design.ToLower())-sweep-c${c}-rep${rep}" -concurrency $c -durSec $DurationSeconds
        Start-Sleep -Seconds 3
    }
}

# ==============================================================================
# BLOQUE 4: CARGA MIXTA (BUSQUEDA CONCURRENTE + INGESTA EN SEGUNDO PLANO)
# ==============================================================================
$mixedRunId = "design-$($Design.ToLower())-mixed-load"
$job = Start-Job -ScriptBlock {
    param($w1, $w2)
    for ($i = 0; $i -lt 3; $i++) {
        $startId = 370 + ($i * 10)
        $b1 = '{"book_ids":' + ($startId..($startId+4) | ConvertTo-Json -Compress) + '}'
        $b2 = '{"book_ids":' + (($startId+5)..($startId+9) | ConvertTo-Json -Compress) + '}'
        try { Invoke-RestMethod -Uri "$w1/internal/ingest" -Method Post -ContentType "application/json" -Body $b1 | Out-Null } catch {}
        try { Invoke-RestMethod -Uri "$w2/internal/ingest" -Method Post -ContentType "application/json" -Body $b2 | Out-Null } catch {}
        Start-Sleep -Seconds 18
    }
} -ArgumentList $Worker1Url, $Worker2Url

Run-MeasuredBenchmark -runId $mixedRunId -concurrency 16 -durSec 60
Wait-Job $job | Remove-Job

Write-Host "`nSuite completada para Design $Design. Resultados en $OutputDir" -ForegroundColor Green