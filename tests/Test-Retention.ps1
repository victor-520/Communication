# Run in a dedicated Windows PowerShell process so all rounds share the same desktop CLR.
param(
    [string] $AssemblyPath = "$PSScriptRoot/Stress/bin/Release/net472/Stress.exe"
)
$ErrorActionPreference = 'Stop'
if ($PSVersionTable.PSEdition -ne 'Desktop') { throw 'Use powershell.exe -NoProfile' }
$assembly = [Reflection.Assembly]::LoadFrom((Resolve-Path -LiteralPath $AssemblyPath).Path)
$heap = foreach ($round in 1..3) {
    $code = $assembly.EntryPoint.Invoke($null, (,[string[]]@('connect', '300')))
    if ($code -ne 0) { throw "Stress round $round failed" }
    [GC]::Collect()
    [GC]::WaitForPendingFinalizers()
    [GC]::Collect()
    $bytes = [GC]::GetTotalMemory($false)
    Write-Host "round=$round heapBytes=$bytes"
    $bytes
}
# Allow runtime jitter, but reject the measured per-session growth even for send alone.
if ($heap[2] - $heap[0] -gt 1MB) { throw 'Retained heap grew by more than 1 MiB in 600 connections' }
Write-Host 'Desktop CLR retention passed'
