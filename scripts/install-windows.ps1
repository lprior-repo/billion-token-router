param([switch]$FromSource)

$ErrorActionPreference = 'Stop'
$bin = Join-Path $env:USERPROFILE '.local\bin'
$binary = Join-Path $bin 'billion-token-router.exe'
$launcher = Join-Path $bin 'billion-token-router-task.vbs'
$taskName = 'BillionTokenRouter'
$stage = Join-Path $bin ([Guid]::NewGuid().ToString())
New-Item -ItemType Directory -Path $stage -Force | Out-Null
try {
    $candidate = Join-Path $stage 'billion-token-router.exe'
    if ($FromSource) {
        Push-Location (Join-Path $PSScriptRoot '..')
        try {
            cargo build --release --locked
            if ($LASTEXITCODE -ne 0) { throw 'Cargo build failed' }
            $target = if ($env:CARGO_TARGET_DIR) { $env:CARGO_TARGET_DIR } else { 'target' }
            Copy-Item -LiteralPath (Join-Path $target 'release\billion-token-router.exe') -Destination $candidate
        } finally {
            Pop-Location
        }
    } else {
        [Net.ServicePointManager]::SecurityProtocol = [Net.SecurityProtocolType]::Tls12
        $releases = 'https://github.com/lprior-repo/billion-token-router/releases'
        $base = if ($env:BTR_VERSION -and $env:BTR_VERSION -ne 'latest') {
            "$releases/download/$env:BTR_VERSION"
        } else {
            "$releases/latest/download"
        }
        $asset = 'billion-token-router-x86_64-pc-windows-msvc.exe'
        $ProgressPreference = 'SilentlyContinue'
        Invoke-WebRequest -UseBasicParsing -Uri "$base/$asset" -OutFile $candidate
        Invoke-WebRequest -UseBasicParsing -Uri "$base/$asset.sha256" -OutFile "$candidate.sha256"
        $hash = (Get-FileHash -LiteralPath $candidate -Algorithm SHA256).Hash
        if ((Get-Content -Raw -LiteralPath "$candidate.sha256").Trim() -ne "$hash  $asset") {
            throw "Checksum mismatch for $asset"
        }
    }
    Copy-Item -LiteralPath (Join-Path $PSScriptRoot 'billion-token-router-task.vbs') -Destination $stage
    $action = New-ScheduledTaskAction -Execute "$env:SystemRoot\System32\wscript.exe" -Argument "//B //NoLogo `"$launcher`""
    $trigger = New-ScheduledTaskTrigger -AtLogOn -User $env:USERNAME
    $settings = New-ScheduledTaskSettingsSet -Hidden -ExecutionTimeLimit ([TimeSpan]::Zero) `
        -RestartCount 3 -RestartInterval (New-TimeSpan -Minutes 1) -MultipleInstances IgnoreNew `
        -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries
    foreach ($name in @('BillionTokenRouterScan', $taskName)) {
        $task = Get-ScheduledTask -TaskName $name -TaskPath '\' -ErrorAction SilentlyContinue
        if ($task) {
            if ($task.State -eq 'Running') { Stop-ScheduledTask -InputObject $task }
            if ($name -ne $taskName) { Unregister-ScheduledTask -InputObject $task -Confirm:$false }
        }
    }
    if (Test-Path -LiteralPath $binary) {
        [IO.File]::Replace($candidate, $binary, (Join-Path $stage 'previous.exe'))
    } else {
        Move-Item -LiteralPath $candidate -Destination $binary
    }
    Move-Item -LiteralPath (Join-Path $stage 'billion-token-router-task.vbs') -Destination $launcher -Force
    Register-ScheduledTask -TaskName $taskName -Action $action -Trigger $trigger -Settings $settings -Force | Out-Null
    Start-ScheduledTask -TaskName $taskName
    Write-Host "Installed $binary. API: http://127.0.0.1:11400/v1"
} finally {
    Remove-Item -LiteralPath $stage -Recurse -Force
}
