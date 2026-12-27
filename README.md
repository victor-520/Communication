# Communication

Communication.Sockets 是面向工业设备接入的独立 .NET 类库。P1 提供 TCP、UDP 和分帧契约，以及可直接使用的参数校验和数据模型。当前版本尚未实现网络收发，尚未发布。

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
- [计划](docs/开发计划.md) 与 [进度](docs/开发进度.md) 记录验收范围和下一步。测试位于 [tests](tests/Test-Contracts.ps1)，通信示例将在后续阶段加入 samples。
- [版本记录](CHANGELOG.md) 区分开发中变更和已发布版本。首个目标包为 `Communication.Sockets.1.0.0.nupkg`，许可证待确定。
