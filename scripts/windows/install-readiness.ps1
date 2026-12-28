param(
    [Parameter(Mandatory = $true)]
    [string] $ManagementCidr
)

$ErrorActionPreference = 'Stop'
$directory = Join-Path $env:ProgramData 'AgentENV'
$listener = Join-Path $directory 'windows-ready.ps1'
$taskName = 'AgentENV Windows readiness'
$port = 37643

New-Item -ItemType Directory -Force $directory | Out-Null
@'
$ErrorActionPreference = 'Stop'
$port = 37643
$response = [Text.Encoding]::ASCII.GetBytes("agentenv-windows-ready`n")
$server = [Net.Sockets.TcpListener]::new([Net.IPAddress]::Any, $port)
$server.Start(16)
try {
    while ($true) {
        $client = $server.AcceptTcpClient()
        try {
            $client.SendTimeout = 2000
            $client.GetStream().Write($response, 0, $response.Length)
        } catch [IO.IOException] {
            # A probe can disconnect before reading the response.
        } finally {
            $client.Dispose()
        }
    }
} finally {
    $server.Stop()
}
'@ | Set-Content -Encoding ASCII $listener

$rule = Get-NetFirewallRule -Name 'AgentENV-Windows-Readiness' -ErrorAction SilentlyContinue
if ($rule) {
    $rule | Remove-NetFirewallRule
}
New-NetFirewallRule -Name 'AgentENV-Windows-Readiness' -DisplayName $taskName `
    -Direction Inbound -Action Allow -Protocol TCP -LocalPort $port `
    -RemoteAddress $ManagementCidr | Out-Null

$powershell = Join-Path $env:SystemRoot 'System32\WindowsPowerShell\v1.0\powershell.exe'
$action = New-ScheduledTaskAction -Execute $powershell `
    -Argument "-NoProfile -NonInteractive -ExecutionPolicy Bypass -File `"$listener`""
$trigger = New-ScheduledTaskTrigger -AtStartup
$principal = New-ScheduledTaskPrincipal -UserId 'S-1-5-18' -LogonType ServiceAccount
$settings = New-ScheduledTaskSettingsSet -ExecutionTimeLimit ([TimeSpan]::Zero) `
    -StartWhenAvailable -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries
Register-ScheduledTask -TaskName $taskName -Action $action -Trigger $trigger `
    -Principal $principal -Settings $settings -Force | Out-Null

# Configure the virtual ACPI power button for graceful sandbox deletion.
& powercfg.exe /setacvalueindex SCHEME_CURRENT SUB_BUTTONS PBUTTONACTION 3
if ($LASTEXITCODE -ne 0) { throw 'Failed to configure the ACPI power button' }
& powercfg.exe /setactive SCHEME_CURRENT
if ($LASTEXITCODE -ne 0) { throw 'Failed to apply the active Windows power plan' }
