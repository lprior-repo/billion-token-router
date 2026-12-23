$ErrorActionPreference = 'Stop'

# Run from the repository root in PowerShell after installing Rust and CMake.
cargo install --locked --path . --root "$env:USERPROFILE\.local" --force
$binary = "$env:USERPROFILE\.local\bin\billion-token-router.exe"
if (-not (Test-Path $binary)) { throw "Router binary not found: $binary" }

$serveAction = New-ScheduledTaskAction -Execute $binary -Argument '--serve --no-local'
$serveTrigger = New-ScheduledTaskTrigger -AtLogOn -User $env:USERNAME
$serveSettings = New-ScheduledTaskSettingsSet -ExecutionTimeLimit ([TimeSpan]::Zero) -RestartCount 3 -RestartInterval (New-TimeSpan -Minutes 1)
Register-ScheduledTask -TaskName 'BillionTokenRouter' -Action $serveAction -Trigger $serveTrigger -Settings $serveSettings -Description 'OpenAI-compatible Billion Token Router' -Force | Out-Null

$scanAction = New-ScheduledTaskAction -Execute $binary -Argument '--notify'
$scanTrigger = New-ScheduledTaskTrigger -Once -At (Get-Date).AddMinutes(1) -RepetitionInterval (New-TimeSpan -Minutes 5) -RepetitionDuration ([TimeSpan]::MaxValue)
$scanSettings = New-ScheduledTaskSettingsSet -ExecutionTimeLimit (New-TimeSpan -Minutes 10) -StartWhenAvailable
Register-ScheduledTask -TaskName 'BillionTokenRouterScan' -Action $scanAction -Trigger $scanTrigger -Settings $scanSettings -Description 'Refresh router deal scores every five minutes' -Force | Out-Null
Start-ScheduledTask -TaskName 'BillionTokenRouter'
Start-ScheduledTask -TaskName 'BillionTokenRouterScan'
Write-Host "Installed. API: http://127.0.0.1:11400/v1; status: $env:APPDATA\billion-token-router\offers.json"
