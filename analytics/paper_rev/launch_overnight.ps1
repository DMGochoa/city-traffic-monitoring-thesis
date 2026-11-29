# Lanza los experimentos de revisión del artículo (solo paper) y apaga el stack al terminar.
# Lo invoca la tarea programada "PaperRevOvernight" (Task Scheduler) a las 23:00.
param([string]$Phases = "plans,pairs,dedup,etl,pruning,partitions", [string]$LogName = "paper_rev.log",
      [string]$Module = "run_paper_rev", [string]$ResDir = "paper_rev", [string]$ExtraArgs = "", [int]$MaxHours = 11)
$ErrorActionPreference = "Continue"
$repo = "C:\Users\diego\OneDrive\Documents\Projects\Tesis"
$res  = Join-Path $repo "analytics\results\$ResDir"
$hostlog = Join-Path $repo "analytics\results\paper_rev_host.log"
function Write-Log($m) { "$(Get-Date -Format 'yyyy-MM-dd HH:mm:ss') $m" | Out-File -FilePath $hostlog -Append -Encoding utf8 }

# Evita que el equipo se suspenda mientras corre (ES_CONTINUOUS | ES_SYSTEM_REQUIRED).
Add-Type -Namespace Win32 -Name Power -MemberDefinition '[DllImport("kernel32.dll")] public static extern uint SetThreadExecutionState(uint esFlags);'
[Win32.Power]::SetThreadExecutionState([uint32]"0x80000001") | Out-Null

Write-Log "Inicio (fases: $Phases)"
Set-Location $repo

# Docker Desktop arriba
$ok = $false
for ($i = 0; $i -lt 30; $i++) {
    docker info *> $null
    if ($LASTEXITCODE -eq 0) { $ok = $true; break }
    if ($i -eq 0) { Start-Process "C:\Program Files\Docker\Docker\Docker Desktop.exe" -ErrorAction SilentlyContinue }
    Start-Sleep -Seconds 20
}
if (-not $ok) { Write-Log "Docker no responde; abortando"; exit 1 }

if (Test-Path (Join-Path $res "DONE")) { Remove-Item (Join-Path $res "DONE") -Force }
docker compose -f docker-compose.yml -f analytics\paper_rev\compose.override.yml up -d *>> $hostlog
Start-Sleep -Seconds 45
# pyarrow lo necesita la fase de ETL (no viene en la imagen de Spark)
docker exec tesis-spark-client bash -c "python3 -c 'import pyarrow' 2>/dev/null || pip install -q pyarrow" *>> $hostlog
$cmdArgs = if ($Module -eq "run_paper_rev") { "python3 -m analytics.paper_rev.run_paper_rev --phases $Phases" } else { "python3 -m analytics.paper_rev.$Module $ExtraArgs" }
docker exec -d tesis-spark-client bash -c "cd /opt/tesis && $cmdArgs > analytics/results/$LogName 2>&1"
Write-Log "Experimentos lanzados en tesis-spark-client"

# Espera el marcador DONE (máximo $MaxHours h) y apaga el stack
$deadline = (Get-Date).AddHours($MaxHours)
while (-not (Test-Path (Join-Path $res "DONE")) -and (Get-Date) -lt $deadline) { Start-Sleep -Seconds 120 }
if (Test-Path (Join-Path $res "DONE")) { Write-Log "Terminado (DONE)" } else { Write-Log "Tiempo máximo alcanzado sin DONE" }
docker compose -f docker-compose.yml -f analytics\paper_rev\compose.override.yml stop *>> $hostlog
Write-Log "Stack detenido"
[Win32.Power]::SetThreadExecutionState([uint32]"0x80000000") | Out-Null
