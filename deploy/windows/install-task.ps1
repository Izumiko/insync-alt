[CmdletBinding()]
param(
    [string]$BinaryPath = (Join-Path $env:LOCALAPPDATA "insync-alt\bin\syncd.exe"),
    [string]$TaskName = "insync-alt-syncd",
    [string]$DataDir = "",
    [string]$ConfigDir = "",
    [string]$LogFile = "",
    [ValidateSet("debug", "info", "warn", "error")]
    [string]$LogLevel = "info"
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

function Format-TaskArg {
    param([Parameter(Mandatory = $true)][string]$Value)
    $escaped = $Value -replace '(\\*)"', '$1$1\"'
    $escaped = $escaped -replace '(\\+)$', '$1$1'
    return '"' + $escaped + '"'
}

$resolvedBinary = Resolve-Path -LiteralPath $BinaryPath -ErrorAction Stop

$argList = New-Object System.Collections.Generic.List[string]
if ($DataDir -ne "") {
    $argList.Add("--data-dir")
    $argList.Add((Format-TaskArg $DataDir))
}
if ($ConfigDir -ne "") {
    $argList.Add("--config-dir")
    $argList.Add((Format-TaskArg $ConfigDir))
}
if ($LogFile -ne "") {
    $argList.Add("--log-file")
    $argList.Add((Format-TaskArg $LogFile))
}
if ($LogLevel -ne "info") {
    $argList.Add("--log-level")
    $argList.Add($LogLevel)
}

$arguments = $argList -join " "
$actionParams = @{
    Execute = $resolvedBinary.Path
}
if ($arguments -ne "") {
    $actionParams["Argument"] = $arguments
}

$action = New-ScheduledTaskAction @actionParams
$userId = [System.Security.Principal.WindowsIdentity]::GetCurrent().Name
$trigger = New-ScheduledTaskTrigger -AtLogOn -User $userId
$settings = New-ScheduledTaskSettingsSet `
    -AllowStartIfOnBatteries `
    -DontStopIfGoingOnBatteries `
    -ExecutionTimeLimit (New-TimeSpan -Seconds 0) `
    -RestartCount 3 `
    -RestartInterval (New-TimeSpan -Minutes 1)
$principal = New-ScheduledTaskPrincipal -UserId $userId -LogonType Interactive -RunLevel Limited

Register-ScheduledTask `
    -TaskName $TaskName `
    -Action $action `
    -Trigger $trigger `
    -Settings $settings `
    -Principal $principal `
    -Description "insync-alt headless sync daemon" `
    -Force | Out-Null

Write-Output "Registered scheduled task '$TaskName' for $userId running '$($resolvedBinary.Path)'."
Write-Output "Start it immediately with: Start-ScheduledTask -TaskName '$TaskName'"
