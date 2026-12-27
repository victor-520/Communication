# Communication

Communication.Sockets 提供 TCP 客户端、TCP 多会话服务端、UDP、分帧、请求响应、重连和心跳。类库面向 net472 与 net8.0，无额外运行时包或 UI 依赖。1.0.0 尚未发布。

## 快速开始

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

## 创建配置

在引用 [Communication.Sockets](src/Communication.Sockets/Communication.Sockets.csproj) 的项目中，可先验证连接参数。下面的代码只创建配置，不访问网络。

```csharp
using System;
using System.Net;
using Communication.Sockets;

var options = new TcpClientOptions(
    new IPEndPoint(IPAddress.Loopback, 9000),
    queue: new QueueOptions(capacity: 32, fullMode: QueueFullMode.Reject),
    reconnect: new ReconnectOptions(maxAttempts: 3, delay: TimeSpan.FromSeconds(2)));

Console.WriteLine(options.RemoteEndPoint); // 127.0.0.1:9000
```

## 开发入口

- [公共 API](docs/公共API设计.md) 说明发送结果、缓冲区所有权和事件约束。
- [架构](docs/架构设计.md) 与 [兼容性](docs/兼容性设计.md) 说明模块边界和双目标方案。
- [计划](docs/开发计划.md) 与 [进度](docs/开发进度.md) 记录验收范围和下一步。测试位于 [tests](tests)，独立示例位于 [samples](samples)。
- [版本记录](CHANGELOG.md) 区分开发中变更和已发布版本。首个目标包为 `Communication.Sockets.1.0.0.nupkg`，许可证待确定。
