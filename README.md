# Communication.Sockets

Communication.Sockets 1.0.0 提供 TCP 客户端、多会话服务端和 UDP 端点，支持分帧、请求响应、自动重连和心跳。作者为 victor。当前为私有仓库，1.0.0 尚未发布。24／72 小时长稳验收仍待完成。详见[发布流程](docs/发布.md)。

A private .NET library for TCP clients, multi-session servers and UDP endpoints. It supports per-connection framing, correlated requests, reconnect and heartbeat monitoring.

## 框架与安装

包提供 net472 和 net8.0 两套 Communication.Sockets.dll。下表记录 P6 在 Windows 上用独立项目实际验证的资产选择。传统和 SDK 风格的 WinForms 工程都使用 net472。

| 使用方 | 目标 | NuGet 选择的资产 |
| --- | --- | --- |
| WinForms | net472 | lib/net472 |
| WPF | net8.0-windows | lib/net8.0 |
| WPF | net10.0-windows | lib/net8.0 |
| Console | net8.0 | lib/net8.0 |

发布后，有权限的成员可通过 [GitHub Packages](https://nuget.pkg.github.com/victor-520/index.json) 认证安装，或登录后从私有 Release 下载。详见[认证与校验](docs/发布.md)。本项目不向 NuGet.org 发布。

## 从本地源安装

将 `Communication.Sockets.1.0.0.nupkg` 放到空目录中。在 PowerShell 中把 `$source` 指向该目录，在使用方项目目录运行以下命令。示例假设包位于当前目录下的 packages 文件夹。若曾安装同版本的试验包，请使用新的独立缓存。

```powershell
$source = (Resolve-Path ./packages).Path
$env:NUGET_PACKAGES = Join-Path $env:TEMP ([guid]::NewGuid().ToString())
dotnet add package Communication.Sockets --version 1.0.0 --source $source
```

也可在 Visual Studio 中将该目录添加为 NuGet 包源，选中此源并安装 1.0.0。已有其他依赖的项目请保留所需源。运行仅需目标框架和本库，无第三方运行时包、UI 依赖、额外配置文件或宿主初始化步骤。

.NET Framework 项目需要对应的引用程序集才能编译。桌面应用运行时需具备相应桌面框架。库内的 XML 文档随 DLL 提供，调试符号单独存放在同版本 snupkg 中。

## TCP 服务端

三个代码块各自用作一个已引用本包的 .NET 8 控制台项目的 Program.cs。先启动服务端，然后运行客户端。在服务端按回车停止。

```csharp
using System;
using System.Net;
using Communication.Sockets;

using var server = new TcpSocketServer(new TcpServerOptions(
    new IPEndPoint(IPAddress.Loopback, 9000),
    decoderFactory: () => new DelimiterFrameDecoder(new byte[] { 10 })));
server.DataReceived += async (_, e) =>
{
    try
    {
        var data = Payload.Encode("ACK " + e.GetText() + "\n");
        Console.WriteLine((await server.SendAsync(e.SessionId!.Value, data)).Status);
    }
    catch (Exception ex) { Console.Error.WriteLine(ex.Message); }
};
try
{
    await server.StartAsync();
    Console.ReadLine();
}
finally
{
    await server.StopAsync();
}
```

## TCP 客户端、请求响应与自动重连

客户端在断线后最多重试五次，初始间隔一秒。首次连接失败是否重试由 RetryInitial 控制。两端分别创建 LF 分帧器，发送时补换行。每次请求只接受匹配的 ACK。

也可改用仓库中的 `dotnet run --project samples/TcpServer.Console`，或提供监听 127.0.0.1:9000、按 LF 分帧并向 READ 回复 ACK READ 的服务端。在 .NET 8 控制台项目中使用以下代码。

```csharp
using System;
using System.Net;
using Communication.Sockets;

using var client = new TcpSocketClient(new TcpClientOptions(
    new IPEndPoint(IPAddress.Loopback, 9000),
    reconnect: new ReconnectOptions(5, TimeSpan.FromSeconds(1)),
    decoderFactory: () => new DelimiterFrameDecoder(new byte[] { 10 })));
try
{
    await client.ConnectAsync();
    var reply = await client.RequestAsync(Payload.Encode("READ\n"),
        frame => frame.GetText() == "ACK READ", TimeSpan.FromSeconds(3));
    Console.WriteLine(reply.GetText());
}
finally
{
    await client.StopAsync();
}
```

## UDP 二进制回环

```csharp
using System;
using System.Net;
using System.Threading.Tasks;
using Communication.Sockets;

using var udp = new UdpEndpoint(new UdpOptions(new IPEndPoint(IPAddress.Loopback, 0)));
var received = new TaskCompletionSource<byte[]>(TaskCreationOptions.RunContinuationsAsynchronously);
udp.DataReceived += (_, e) => received.TrySetResult(e.Data);
try
{
    await udp.StartAsync();
    var sent = await udp.SendHexAsync("00 41 FF", udp.LocalEndPoint);
    if (sent.Status != SendStatus.Sent) throw new InvalidOperationException(sent.Status.ToString());
    Console.WriteLine(Payload.ToHex(await received.Task.WaitAsync(TimeSpan.FromSeconds(3))));
}
finally
{
    await udp.StopAsync();
}
```

## 性能与适用范围

[P5 压力实测](docs/P5验证.md)在 Windows、20 个逻辑处理器、.NET 8.0.32、Release 下使用同进程回环。单条发送 100 万次用时 18.932 秒，约 52,820 次/秒。批量处理 100 万帧的三轮中位数为 0.321 秒。两种负载的发送方式不同，结果不能推算现场网络吞吐量。

## 线程安全、资源释放和限制

- 同一连接按队列准入顺序写入。不同连接的回调可能并行，共享状态应自行同步。接收数据为副本，UI 更新应异步调度。

- 原始 TCP 读取没有消息边界。每个连接应单独创建分帧器，发送时自行添加协议结束符。UDP 保留数据报边界，无法保证顺序和送达。
- 普通发送检查 `SendResult.Status`、`Reason` 和 `BytesSent`。Queued 仅表示入队，Sent 表示本地完成写入。Unknown 时先核实对端状态，避免重复执行。
- 请求默认串行。参数错误检查 ArgumentException，状态或容量冲突检查 InvalidOperationException。分别处理 OperationCanceledException、TimeoutException 和 CommunicationException。已提交的请求取消或超时会断开该连接，其他在途请求也会结束。
- 重连和心跳默认关闭。重连后旧指令不会重放。后台事件中避免同步等待应答、断开或 UI 调用，使用 Diagnostic 观察故障。需要等待清理时先 await StopAsync，再释放对象。
- 兼容验证范围为 Windows 本机回环。纯 4.7.2 环境、跨机弱网、真实设备和 24／72 小时长稳仍待验证。

## 仓库示例

在 Windows 上准备 .NET 10 SDK、.NET 8 桌面运行时和 .NET Framework 4.7.2 引用程序集。只使用类库时可直接引用 src/Communication.Sockets/Communication.Sockets.csproj。以下命令从仓库根目录运行，TCP 两端分别占用一个终端。

```powershell
dotnet run --project samples/TcpServer.Console
dotnet run --project samples/TcpClient.Console
```

客户端输入 hello 并回车，应收到 ACK hello。可再启一个客户端，在服务端输入消息向全部连接广播。空行退出。TCP 示例只监听 127.0.0.1 的 9000 端口，按 LF 分帧。独立 UDP 演示运行 `dotnet run --project samples/Udp.Console`，应输出来源和 00 41 FF。

桌面示例分别为 samples/Socket.WinForms.Net472、samples/Socket.Wpf.Net8、samples/Socket.Wpf.Net10。用 `dotnet run --project` 加对应目录启动，保持默认地址与 LF 选项即可连接上述服务端。发送 HEX 可试 41 42。取消 LF 后按原始字节发送及显示，需自行提供协议结束符。切换配置请先断开。

参阅[使用指南](docs/使用指南.md)、[验证报告与长稳命令](docs/P5验证.md)。

## 本地验证

在 Windows 上准备支持 C# 12 的 .NET SDK、.NET 8 目标包和 .NET Framework 4.7.2 引用程序集。在仓库根目录执行以下命令。两个测试进程分别加载桌面框架和现代 .NET 资产，后者需要基于 .NET 8 或更高版本的 PowerShell 7。

```powershell
dotnet build Communication.sln -c Release
powershell.exe -NoProfile -File tests/Test-Contracts.ps1
pwsh.exe -NoProfile -File tests/Test-Contracts.ps1
```

成功时两个进程分别输出目标框架和检查通过数量。输出目录为 `src/Communication.Sockets/bin/Release/<目标框架>/`。无需初始化宿主或提供配置文件。

## 本地打包

在仓库根目录使用独立输出生成不含测试友元授权的包。仓库文档可参阅 [使用指南](docs/使用指南.md)、[公共 API](docs/公共API设计.md)、[架构](docs/架构设计.md)、[兼容性](docs/兼容性设计.md)、[计划](docs/开发计划.md)、[进度](docs/开发进度.md)和[版本记录](CHANGELOG.md)。

```powershell
dotnet pack src/Communication.Sockets/Communication.Sockets.csproj -c Release -p:PackageBuild=true --artifacts-path artifacts/pack -o artifacts/packages
```

## 贡献、反馈与许可

在私有仓库的 [Issues](https://github.com/victor-520/Communication/issues) 提交脱敏复现步骤、框架版本、预期和实际结果。安全问题直接联系维护者 victor。通过分支和 PR 提交最小改动，附契约、回环及包验证结果。禁止提交凭据、现场报文和未获授权的源码。

[LICENSE](LICENSE) 保留所有权利。访问仓库或取得包不授予开源许可或再分发权。
