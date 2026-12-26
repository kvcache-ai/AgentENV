param(
    [Parameter(Mandatory = $true)]
    [string] $AgentBinary,
    [Parameter(Mandatory = $true)]
    [string] $ManagementCidr,
    [int] $ControlPort = 49983,
    [switch] $Generalize
)

$ErrorActionPreference = 'Stop'
$directory = Join-Path $env:ProgramData 'AgentENV'
$destination = Join-Path $directory 'windows-envd.exe'
$taskName = 'AgentENV Windows envd'

foreach ($name in @($taskName, 'AgentENV Windows readiness')) {
    $task = Get-ScheduledTask -TaskName $name -ErrorAction SilentlyContinue
    if ($task) {
        if ($task.State -eq 'Running') {
            Stop-ScheduledTask -TaskName $name
        }
        Unregister-ScheduledTask -TaskName $name -Confirm:$false
    }
}
New-Item -ItemType Directory -Force $directory | Out-Null
Copy-Item -LiteralPath $AgentBinary -Destination $destination -Force

foreach ($name in @('AgentENV-Windows-Envd', 'AgentENV-Windows-Readiness')) {
    $rule = Get-NetFirewallRule -Name $name -ErrorAction SilentlyContinue
    if ($rule) {
        $rule | Remove-NetFirewallRule
    }
}
New-NetFirewallRule -Name 'AgentENV-Windows-Envd' -DisplayName $taskName `
    -Direction Inbound -Action Allow -Protocol TCP -LocalPort @($ControlPort, 37643) `
    -RemoteAddress $ManagementCidr | Out-Null

$arguments = "-management-cidr `"$ManagementCidr`" -listen :$ControlPort"
$action = New-ScheduledTaskAction -Execute $destination -Argument $arguments
$trigger = New-ScheduledTaskTrigger -AtStartup
$principal = New-ScheduledTaskPrincipal -UserId 'S-1-5-18' -LogonType ServiceAccount
$settings = New-ScheduledTaskSettingsSet -ExecutionTimeLimit ([TimeSpan]::Zero) `
    -StartWhenAvailable -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries `
    -RestartCount 5 -RestartInterval (New-TimeSpan -Minutes 1)
Register-ScheduledTask -TaskName $taskName -Action $action -Trigger $trigger `
    -Principal $principal -Settings $settings -Force | Out-Null

& powercfg.exe /setacvalueindex SCHEME_CURRENT SUB_BUTTONS PBUTTONACTION 3
if ($LASTEXITCODE -ne 0) { throw 'Failed to configure the ACPI power button' }
& powercfg.exe /setactive SCHEME_CURRENT
if ($LASTEXITCODE -ne 0) { throw 'Failed to apply the active Windows power plan' }

if ($Generalize) {
    $sysprep = Join-Path $env:WINDIR 'System32\Sysprep\Sysprep.exe'
    $process = Start-Process -FilePath $sysprep -ArgumentList '/generalize', '/oobe', '/shutdown', '/quiet' -Wait -PassThru
    if ($process.ExitCode -ne 0) { throw "Sysprep failed with exit code $($process.ExitCode)" }
}
