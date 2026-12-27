# 公共 API 设计

P3 已实现 [TcpSocketClient](../src/Communication.Sockets/Tcp/TcpSocketClient.cs)、[TcpSocketServer](../src/Communication.Sockets/Tcp/TcpSocketServer.cs)、[TcpSession](../src/Communication.Sockets/Tcp/TcpSession.cs) 和 [UdpEndpoint](../src/Communication.Sockets/Udp/UdpEndpoint.cs)。分帧仍是预留契约。

## 使用入口

| 类型 | 启动成功的条件 | 收发方式 |
| --- | --- | --- |
| ITcpClient | StartAsync 完成首次连接，CurrentSession 非空 | SendAsync 绑定调用时的连接，DataReceived 交付原始字节块 |
| ITcpServer | StartAsync 完成监听，LocalEndPoint 反映实际端口 | SessionOpened 中订阅会话事件。通过 Sessions 快照选择会话，移除后触发 SessionClosed |
| ITcpSession | 由服务端创建并持有，Info 终生不变 | SendAsync 定向发送，DataReceived 接收，StopAsync 永久关闭此会话 |
| IUdpEndpoint | StartAsync 完成本地绑定 | SendAsync 每次提供目标地址，每次 DataReceived 含来源和一个完整数据报 |

### TCP 客户端示例

以下示例需要本地回环端口 5000 已有监听程序。

```csharp
using System;
using Communication.Sockets;

using var client = new TcpSocketClient("127.0.0.1", 5000);
client.DataReceived += (_, e) => Console.WriteLine(BitConverter.ToString(e.Data));
await client.ConnectAsync();
try
{
    var result = await client.SendAsync("Hello");
    Console.WriteLine($"{result.Status} {result.BytesSent} {result.Reason}");
}
finally
{
    await client.DisconnectAsync();
}
```

示例只等待写入，不等待设备响应。若需观察入队过程，使用 `var op = client.Enqueue(bytes)`，先查看 `await op.Admission`，再查看 `await op.Completion`。

### TCP 服务端与 UDP 端点

以下示例在本机绑定临时端口。实际应用在停止前处理业务事件。新增便捷操作通过具体类型调用。

```csharp
using System;
using System.Net;
using Communication.Sockets;

var local = new IPEndPoint(IPAddress.Loopback, 0);
using var server = new TcpSocketServer(new TcpServerOptions(local, backlog: 128, maxSessions: 100));
server.SessionOpened += (_, e) => Console.WriteLine(e.Session.Info.Id);
server.DataReceived += (_, e) => Console.WriteLine($"{e.SessionId} {e.Data.Length}");
await server.StartAsync();
var results = await server.BroadcastAsync(new byte[] { 1 });
await server.StopAsync();

using var receiver = new UdpEndpoint(new UdpOptions(local));
receiver.DataReceived += (_, e) => Console.WriteLine($"{e.RemoteEndPoint} {e.Data.Length}");
await receiver.StartAsync();
using var sender = new UdpEndpoint(new UdpOptions(local, receiveCapacity: 4096,
    defaultRemoteEndPoint: receiver.LocalEndPoint));
await sender.StartAsync();
var sent = await sender.SendHexAsync("00 FF");
await sender.StopAsync();
await receiver.StopAsync();
```

- 本地端口零由系统分配。传入 IPv4 或 IPv6 地址决定地址族。StartAsync 完成后读取 LocalEndPoint。活动时重复启动直接成功，停止中启动抛 InvalidOperationException，等待 StopAsync 后可重新绑定。绑定失败返回 Bind 故障。Dispose 永久撤销绑定，仍可等待 StopAsync。
- TCP 的 Backlog 默认 128，MaxSessions 默认 100。在线数量见 SessionCount。活动会话达到上限或含清理任务的总数达到上限两倍时，关闭新连接并报告 Accept。对端可能先观察到握手成功。
- 从 Sessions 或 SessionOpened 取得会话。Info.Id 是单次接入标识。SendAsync(id, bytes) 在标识失效时返回 Unavailable。BroadcastAsync(bytes) 返回按 Guid 索引的结果，无在线会话时为空。DisconnectAsync(id) 和 DisconnectAllAsync() 分别关闭单个会话和当前快照，保留监听。会话先通知自身 DataReceived，再通知服务端，订阅两处会收到同一块数据。
- UDP 的 ReceiveCapacity 取 1 至 65535，默认 65535。配置 defaultRemoteEndPoint 后可直接 SendAsync(bytes)、SendAsync(text) 或 SendHexAsync(hex)，也可逐报指定同地址族目标。文本默认 UTF-8。未提供任何目标时抛 InvalidOperationException。默认目标不限制接收来源。Sent 只代表本机提交，不保证送达、顺序或去重。
- IPv4 广播需设置 enableBroadcast 为 true 并显式指定广播目标。启动后用 JoinMulticastGroup(group, interfaceIndex) 加入多播组，退出时用相同参数调用 LeaveMulticastGroup。索引零时 IPv4 使用绑定地址，IPv6 使用系统默认接口。重启后须重新加入。多播发送直接指定组地址和端口。

### TCP 客户端生命周期

客户端提供 ConnectAsync、DisconnectAsync 和单次手动 ReconnectAsync。ITcpClient 的 StartAsync、StopAsync 分别映射到前两者。P1 的 Stopped、Starting、Active、Stopping 保留原数值，与下面四个对应状态共用值。请按枚举值判断，不依赖别名的 ToString 输出。

```mermaid
stateDiagram-v2
    [*] --> Disconnected
    Disconnected --> Connecting
    Connecting --> Connected
    Connecting --> Disconnected: 启动取消
    Connecting --> Faulted: 超时或连接失败
    Connected --> Reconnecting: 手动替换
    Disconnected --> Reconnecting: 手动重连
    Reconnecting --> Connected
    Reconnecting --> Faulted
    Reconnecting --> Disconnected: 取消
    Connected --> Disconnected: 远端正常关闭
    Connected --> Faulted: 通信故障
    Faulted --> Connecting
    Faulted --> Reconnecting
    Faulted --> Disconnected: 停止
    Connected --> Disconnecting
    Connecting --> Disconnecting
    Reconnecting --> Disconnecting
    Disconnecting --> Disconnected
    Disconnected --> Disposed
```

- 任意状态均可 Dispose，立即进入 Disposed 并请求关闭，不等待订阅者。此后重复释放安全，启动和发送抛 ObjectDisposedException，仍可调用 StopAsync 等待退出。
- 已连接时 ConnectAsync 直接成功。处于建连、重连或停止过程中再次启动或重连抛 InvalidOperationException。重复停止等待同一轮清理，令牌只取消等待。主动停止可打断建连和手动重连。
- 手动重连先撤销原会话，等旧收发及同步通知退出，再按 ConnectTimeout 建立新连接。启动令牌只控制建连。首次成功后不会自动重试。传入非零 MaxAttempts 或 DecoderFactory 时，P2 构造客户端抛 NotSupportedException。
- 每次退出 Connected 触发一次 Disconnected，参数是原 SessionId 和状态变化快照，包括手动替换、停止、故障和释放。该通知意味着会话不可用，等待完整退出用 StopAsync。
- TcpClientOptions 可使用 IPEndPoint 或主机名与端口。NoDelay 默认开启，KeepAlive 默认关闭。使用主机名时读取配置的 RemoteEndPoint 抛 InvalidOperationException，连接后从客户端的 LocalEndPoint、RemoteEndPoint 或 CurrentSession 读取实际地址。

## 发送与取消

- 发送参数使用 byte[]。TCP 要求非空且长度大于零，UDP 允许空数据报，目标端口须非零。调用方不得在调用期间修改输入。返回任务前完成必要复制，随后可复用原数组和地址。
- 客户端 SendAsync 支持整个数组、offset 与 count 片段。SendAsync(string, Encoding?) 默认 UTF-8，SendHexAsync 支持空白分隔的成对十六进制数，均不追加终止符。参数错误直接抛出。使用 Enqueue 可分别等待 Admission 和 Completion。Admission 仅在入队后为 Queued，未入队时返回拒绝或中断原因。SendAsync 等待 Completion。
- 单会话按入队顺序写入。默认队列最多 128 条且合计 16 MiB，另有一条写入中。单条超过 MaxQueuedBytes 直接拒绝。Reject 满载立即拒绝，Wait 按先后顺序候位，候位区另有相同的条数和字节上限，超限明确拒绝。两区加写入中的数据副本合计最多三倍字节上限。
- SendTimeout 默认 5 秒，覆盖候位、排队和写入。TCP 客户端、服务端会话及 UDP 均通过结果表达取消、超时和写入错误。先获得终态的操作生效。TCP 中断在途写入将关闭原连接，后续连接不会重放旧请求。

| 最终 Status | 业务含义 |
| --- | --- |
| Sent | 本机套接字已接受全部字节，设备是否收到或处理须另行确认 |
| QueueFull | 容量不足或单条过大，零提交 |
| Unavailable | 当前无连接或原队列关闭，零提交 |
| TimedOut、Canceled | 写入前超时或主动取消，零提交 |
| Failed | 确认未提交的写入失败，可查看 Error |
| Unknown | 部分写入或无法确定结果，BytesSent 只计已确认字节，可能为零。Reason 区分超时、取消、断开和故障，禁止盲目重发 |

期限范围为 1 至 2147483647 毫秒。UDP 每次提交一个数据报，允许长度为零。

## 接收与分帧

DataReceivedEventArgs 构造时复制数据，每次读取 Data 再返回独立副本，可持有和修改。高频处理建议每次回调只取一次。地址在输入和输出时均深复制。TCP 通知携带非空 SessionId，UDP 使用 null。UDP 截断须报告接收故障并丢弃该报，禁止拼接相邻数据报。

未配置 DecoderFactory 时，TCP 按原始块通知，块边界没有协议含义。以下为 P4 计划。配置后，每个新会话调用一次工厂。工厂可能并发调用，须返回全新非空实例。同一个 IFrameDecoder 只会串行调用。

1. TryDecode 临时借用 ArraySegment，禁止修改或保留。返回 false 时 consumed 为零、frame 为默认值，保留输入等待后续字节。
2. 返回 true 时 consumed 在 1 到输入长度之间，frame 必须是本次已消费前缀内的切片。先复制有效载荷，再移除前缀并继续解析余下字节。
3. 格式错误、工厂失败、违反消费约束、缓存达到上限仍需更多数据或断开时残帧均产生 Decode 诊断，结束该会话。默认缓存上限 1 MiB，按未解析数据计，原始块模式不使用该缓存。

## 观察与故障

状态、统计和会话集合允许并发读取。快照只反映读取时刻，服务端统计累计所有会话，含已关闭会话。SocketStatistics 按实际套接字字节计数，RejectedSends 只统计满载拒绝。端点重启不清零，不共享全局计数。

StateChanged 在状态提交后触发。SessionOpened 在首次会话读取前触发，SessionClosed 在移除后触发一次。通知在后台执行，不捕获调用方上下文，不持有内部状态锁。同一连接内数据通知有序，不同连接可并发。订阅者应快速返回，禁止在回调中同步等待停止或其他依赖本回调返回的任务。

建连操作的底层失败通过 CommunicationException 返回，Error 区分环节，InnerException 保留原因。后台故障通过 Diagnostic 发布。逐个隔离普通订阅者同步异常并报告 Callback，继续后续订阅者。诊断订阅者异常不递归上报。异步回调返回后的异常由订阅者处理。
