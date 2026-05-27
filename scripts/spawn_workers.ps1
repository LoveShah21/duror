param([int]$Count = 40)

$env:DATABASE_URL = "postgresql://duror:duror_password@localhost:5432/duror"
$env:REDIS_URL = "redis://localhost:6379"
$env:ORCHESTRATOR_URL = "http://localhost:3000"

$python = "e:\duror\worker\.venv\Scripts\python.exe"
$script = "e:\duror\worker\duror_worker\main.py"

Write-Host "Spawning $Count extra worker processes..."
for ($i = 1; $i -le $Count; $i++) {
    $psi = New-Object System.Diagnostics.ProcessStartInfo
    $psi.FileName = $python
    $psi.Arguments = "-u `"$script`""
    $psi.UseShellExecute = $false
    $psi.CreateNoWindow = $true
    $psi.WindowStyle = [System.Diagnostics.ProcessWindowStyle]::Hidden
    $psi.EnvironmentVariables["DATABASE_URL"] = "postgresql://duror:duror_password@localhost:5432/duror"
    $psi.EnvironmentVariables["REDIS_URL"] = "redis://localhost:6379"
    $psi.EnvironmentVariables["ORCHESTRATOR_URL"] = "http://localhost:3000"
    $psi.EnvironmentVariables["METRICS_PORT"] = "0"
    $proc = [System.Diagnostics.Process]::Start($psi)
    if ($i % 10 -eq 0) { Write-Host "  Spawned $i/$Count workers..." }
}

Start-Sleep 3
$count = (Get-Process python -ErrorAction SilentlyContinue | Measure-Object).Count
Write-Host "Total Python processes now: $count"
