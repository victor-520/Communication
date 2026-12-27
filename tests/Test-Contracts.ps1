using namespace Communication.Sockets
using namespace System.Net

param(
    [ValidateSet('Debug', 'Release')]
    [string] $Configuration = 'Release',
    [string] $AssemblyPath
)

$ErrorActionPreference = 'Stop'
$tfm = if ($PSVersionTable.PSEdition -eq 'Desktop') { 'net472' } else { 'net8.0' }
$path = Join-Path $PSScriptRoot "../src/Communication.Sockets/bin/$Configuration/$tfm/Communication.Sockets.dll"
if ($AssemblyPath) { $path = $AssemblyPath }
$assembly = [Reflection.Assembly]::LoadFrom((Resolve-Path $path).Path)
$script:checks = 0

function Assert-Contract([bool] $Condition, [string] $Name) {
    if (!$Condition) { throw $Name }
    $script:checks++
}

function Assert-Rejected([scriptblock] $Operation, [string] $Parameter) {
    try { & $Operation | Out-Null }
    catch {
        $cause = $_.Exception.GetBaseException()
        Assert-Contract ($cause -is [ArgumentException] -and $cause.ParamName -eq $Parameter) $Parameter
        return
    }
    throw "Expected rejection for $Parameter"
}

Assert-Contract ($assembly.GetName().Version.ToString() -eq '1.0.0.0') 'version'
$target = $assembly.GetCustomAttributes([Runtime.Versioning.TargetFrameworkAttribute],$false)[0].FrameworkName
$expected = if ($tfm -eq 'net472') { '.NETFramework,Version=v4.7.2' } else { '.NETCoreApp,Version=v8.0' }
Assert-Contract ($target -eq $expected) 'framework'

$ep = [IPEndPoint]::new([IPAddress]::Loopback, 9000)
$any = [IPEndPoint]::new([IPAddress]::Any, 0)
$client = [TcpClientOptions]::new($ep)
$ep.Port = 9001
$client.RemoteEndPoint.Port = 9002
Assert-Contract ($client.RemoteEndPoint.Port -eq 9000) 'endpoint snapshot'
Assert-Contract ($client.Queue.Capacity -eq 128 -and $client.Queue.FullMode -eq [QueueFullMode]::Reject) 'queue defaults'
Assert-Contract ($client.Reconnect.MaxAttempts -eq 0 -and $client.ConnectTimeout.TotalSeconds -eq 10) 'connection defaults'
Assert-Contract ([TcpServerOptions]::new($any).MaxSessions -eq 100) 'server defaults'
Assert-Contract ([UdpOptions]::new($any).LocalEndPoint.Port -eq 0) 'ephemeral port'
$ip = [IPAddress]::Parse('fe80::1%2')
$v6 = [UdpOptions]::new([IPEndPoint]::new($ip, 5000))
$ip.ScopeId = 4
$v6.LocalEndPoint.Address.ScopeId = 6
Assert-Contract ($v6.LocalEndPoint.Address.ScopeId -eq 2) 'IPv6 isolation'
$data = [byte[]](7,8)
$eventData = [DataReceivedEventArgs]::new($data,$ep)
$data[0] = 0
$eventData.Data[1] = 0
Assert-Contract (($eventData.Data -join ',') -eq '7,8') 'payload snapshot'
Assert-Contract ([DataReceivedEventArgs]::new([byte[]]@(),$ep).Data.Length -eq 0) 'empty datagram'
Assert-Contract ([QueueOptions]::new(1,[QueueFullMode]::Wait,[TimeSpan]::FromMilliseconds(1)).Capacity -eq 1) 'minimum'
Assert-Contract ([ReconnectOptions]::new(1,[TimeSpan]::FromMilliseconds([int]::MaxValue)).MaxAttempts -eq 1) 'maximum'
Assert-Rejected { [TcpClientOptions]::new($null) } remoteEndPoint
Assert-Rejected { [TcpClientOptions]::new($any) } remoteEndPoint
Assert-Rejected { [TcpClientOptions]::new($ep,$null,[TimeSpan]::Zero) } connectTimeout
Assert-Rejected { [TcpServerOptions]::new($any,$null,0) } maxSessions
Assert-Rejected { [TcpServerOptions]::new($any,$null,1,$null,0) } maxBufferedBytes
Assert-Rejected { [QueueOptions]::new(0) } capacity
Assert-Rejected { [QueueOptions]::new(1,[Enum]::ToObject([QueueFullMode],99)) } fullMode
Assert-Rejected { [QueueOptions]::new(1,[QueueFullMode]::Wait,[TimeSpan]::FromTicks(1)) } sendTimeout
Assert-Rejected { [ReconnectOptions]::new(-1) } maxAttempts
Assert-Rejected { [ReconnectOptions]::new(1,[TimeSpan]::MaxValue) } delay
Assert-Rejected { [SocketStatistics]::new(0,0,-1) } rejectedSends
Assert-Rejected { [SendResult]::new([SendStatus]::QueueFull,1) } bytesSent
Assert-Rejected { [DataReceivedEventArgs]::new($data,$ep,[Guid]::Empty) } sessionId
Assert-Rejected { [StateChangedEventArgs]::new([ConnectionState]::Active,[ConnectionState]::Active) } current
"$tfm $Configuration passed $script:checks checks on $([Environment]::Version)"
