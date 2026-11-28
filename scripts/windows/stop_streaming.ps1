param([switch]$KeepKafka)

$Root = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
foreach ($process in Get-CimInstance Win32_Process -Filter "Name LIKE 'python%'") {
    if ($process.CommandLine -and $process.CommandLine -match [regex]::Escape((Join-Path $Root "streaming"))) {
        Stop-Process -Id $process.ProcessId -Force -ErrorAction SilentlyContinue
        Write-Host "stopped $($process.ProcessId)"
    }
}
if (-not $KeepKafka) { docker stop kafka-iot 2>$null | Out-Null }
