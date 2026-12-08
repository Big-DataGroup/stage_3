<#
.SYNOPSIS
  Inyecta un fallo real (mata a la fuerza un proceso del cluster) y lo registra.
.DESCRIPTION
  Busca el proceso que escucha en el puerto indicado (cualquier diseno), anota la hora,
  el tipo de fallo y el pid en evidence\faults.csv y lo termina con Stop-Process -Force
  (equivale a un kill -9: no hay parada ordenada ni liberacion de tareas).
  collect_run.py recoge ese CSV junto con el resto de la evidencia.
.EXAMPLE
  powershell -NoProfile -ExecutionPolicy Bypass -File scripts\inject_fault.ps1 -Port 8082 -Note "durante la ingesta"
#>
param(
    [Parameter(Mandatory = $true)][int]$Port,
    [string]$Out = "evidence\faults.csv",
    [string]$Note = ""
)

# Se busca por PUERTO EN ESCUCHA (vale para Diseno A y B, cualquiera que sea el jar o los flags).
$target = $null
$listener = Get-NetTCPConnection -LocalPort $Port -State Listen -ErrorAction SilentlyContinue |
    Select-Object -First 1
if ($listener) {
    $target = Get-CimInstance Win32_Process -Filter ("ProcessId = " + $listener.OwningProcess)
}
if (-not $target) {
    # Alternativa: buscar el puerto en la linea de comandos (--port=N o SEARCH_PORT=N)
    $pattern = '(--port=|SEARCH_PORT=|-Dport=)' + $Port + '(\s|$)'
    $target = Get-CimInstance Win32_Process |
        Where-Object { $_.CommandLine -match $pattern } | Select-Object -First 1
}
if (-not $target) {
    Write-Error "No hay ningun proceso escuchando en el puerto $Port"
    exit 1
}

$dir = Split-Path $Out -Parent
if ($dir -and -not (Test-Path $dir)) { New-Item -ItemType Directory -Path $dir | Out-Null }
if (-not (Test-Path $Out)) {
    "ts_utc,ts_ms,fault_type,target_port,pid,host,note" | Out-File -FilePath $Out -Encoding ascii
}

$now = [DateTimeOffset]::UtcNow
$cleanNote = $Note.Replace('"', '""')
$line = '{0},{1},kill_process_forced,{2},{3},{4},"{5}"' -f `
    $now.ToString('o'), $now.ToUnixTimeMilliseconds(), $Port, $target.ProcessId, $env:COMPUTERNAME, $cleanNote
Add-Content -Path $Out -Value $line -Encoding ascii

Stop-Process -Id $target.ProcessId -Force
Write-Host ("Proceso {0} (puerto {1}) terminado a la fuerza a las {2}. Registrado en {3}" -f `
    $target.ProcessId, $Port, $now.ToString('o'), $Out)
