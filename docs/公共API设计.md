# 公共 API 设计

P4 已扩展 [TcpSocketClient](../src/Communication.Sockets/Tcp/TcpSocketClient.cs)、[TcpSocketServer](../src/Communication.Sockets/Tcp/TcpSocketServer.cs)、[TcpSession](../src/Communication.Sockets/Tcp/TcpSession.cs) 和 [UdpEndpoint](../src/Communication.Sockets/Udp/UdpEndpoint.cs)。TCP 的请求响应和队列入口由具体类型提供，保留原接口。

## 使用入口

| 类型 | 启动成功的条件 | 收发方式 |
| --- | --- | --- |
| ITcpClient | StartAsync 完成首次连接，CurrentSession 非空 | SendAsync 绑定调用时的连接，DataReceived 交付完整帧，默认按原始块交付 |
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
    Connected --> Reconnecting: 主动替换或启用掉线恢复
    Connecting --> Reconnecting: 启用首次失败重试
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
- 手动重连先撤销原会话，等旧收发及同步通知退出，再按 ConnectTimeout 建立新连接。启动令牌控制首次成功前的建连和退避。成功后使用 DisconnectAsync 或 Dispose 终止自动恢复。
- 每次退出 Connected 触发一次 Disconnected，参数是原 SessionId 和状态变化快照，包括手动替换、停止、故障和释放。该通知意味着会话不可用，等待完整退出用 StopAsync。
- TcpClientOptions 可使用 IPEndPoint 或主机名与端口。NoDelay 默认开启，KeepAlive 默认关闭。使用主机名时读取配置的 RemoteEndPoint 抛 InvalidOperationException，连接后从客户端的 LocalEndPoint、RemoteEndPoint 或 CurrentSession 读取实际地址。

## 发送与取消

- 发送参数使用 byte[]。TCP 要求非空且长度大于零，UDP 允许空数据报，目标端口须非零。调用方不得在调用期间修改输入。返回任务前完成必要复制，随后可复用原数组和地址。
- 客户端 SendAsync 支持整个数组、offset 与 count 片段。SendAsync(string, Encoding?) 默认 UTF-8，SendHexAsync 支持空白分隔的成对十六进制数，均不追加终止符。参数错误直接抛出。使用 Enqueue 可分别等待 Admission 和 Completion。Admission 仅在入队后为 Queued，未入队时返回拒绝或中断原因。SendAsync 等待 Completion。
- 单会话按入队顺序写入。默认队列最多 128 条且合计 16 MiB，另有一条写入中。单条超过 MaxQueuedBytes 直接拒绝。Reject 满载立即拒绝，Wait 按先后顺序候位，候位区另有相同的条数和字节上限，超限明确拒绝。两区加写入中的数据副本合计最多三倍字节上限。
- `TcpServerOptions.MaxTotalSendBytes` 为服务端发送副本总字节上限，默认 0 关闭，启用时至少 2。若 MaxSessions 大于 1，每个会话最多占用向上取整的一半，否则可使用全部。两种模式下预算不足均立即返回 QueueFull、零字节，SendResult.Error 区分会话份额和全局不足。广播逐目标返回结果，允许部分成功。
- `SocketStatistics.SendQueueBytes` 含正式队列和候位区，`SendBufferBytes` 还含复制预留和在途完整副本，`PeakSendBufferBytes` 为后者的历史峰值。服务端汇总所有会话，停止完成后当前值归零。峰值与 `SendBudgetRejections` 跨重启累计，预算拒绝也计入 RejectedSends。详见[计量边界](S05验证.md)。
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

未配置 DecoderFactory 时，TCP 按原始块通知，块边界没有协议含义。配置后，每个新会话调用一次工厂。工厂可能并发调用，须返回全新非空实例。同一个 IFrameDecoder 只会串行调用。

1. TryDecode 临时借用 ArraySegment，禁止修改或保留。返回 false 时 consumed 为零、frame 为默认值，保留输入等待后续字节。
2. 返回 true 时 consumed 在 1 到输入长度之间，frame 必须是本次已消费前缀内的切片。先复制有效载荷，再移除前缀并继续解析余下字节。
3. 格式错误、工厂失败、违反消费约束、缓存达到上限仍需更多数据或远端正常关闭时残帧均产生 Decode 诊断，结束该会话。默认缓存上限 1 MiB，按未解析数据计。主动停止直接丢弃尾帧，远端正常关闭且还有残帧时报告 Decode。

### 分帧器和转换

在使用 IPEndPoint 构造 TcpClientOptions 或 TcpServerOptions 时传入 decoderFactory。主机名客户端也可用对象初始化器设置 DecoderFactory。两端均可初始化 Messages。MaxBufferedBytes 和 MessageOptions.MaxFrameLength 取较小值限制整帧，包括报文头和结束符。大帧须同时满足两项。DeliverEmpty 默认开启，关闭时消费但不投递零载荷帧。

| 分帧器 | 边界与交付 |
| --- | --- |
| RawFrameDecoder | 每次读取为一块，最多 16 KiB，可能更短。没有协议边界时不建议用于请求响应 |
| DelimiterFrameDecoder | 传入非空 byte[]。CR、LF、CRLF 分别为 0D、0A、0D 0A。keepDelimiter 默认 false |
| FixedLengthFrameDecoder | length 为正字节数，连续输入按此长度分组 |
| LengthFieldFrameDecoder | 从 offset 读取 fieldLength 个无符号字节，宽度 1 到 8，默认大端。littleEndian 切换为小端。headerLength 默认是偏移加宽度 |
| IFrameDecoder | 自定义实现遵守上述切片和消费契约，默认不捕获任何外部编码状态 |

长度字段换算公式为 <code>总长 = 字段值 + adjustment + (includesHeader ? 0 : headerLength)</code>。总长必须覆盖头部且不超过 maxFrameLength。stripBytes 在零与头长之间，默认零。例如 2 字节大端载荷长度加正文可使用 <code>new LengthFieldFrameDecoder(0, 2, stripBytes: 2)</code>。

Payload.Encode 和 DataReceivedEventArgs.GetText 默认 UTF-8，可指定 Encoding.ASCII 或其他 Encoding。完整帧及 UDP 各报独立解码。Raw 文本流对每个 SessionId 新建一个 Encoding.GetDecoder()，按顺序调用 Payload.DecodeBlock(decoder, e.Data)，正常结束可传入空数组及 flush 为 true，换连接必须丢弃旧 Decoder。严格 UTF-8 可指定 new UTF8Encoding(false, true)。GBK 由宿主提供编码实例，库不注册全局代码页。Payload.Hex 接受连续数字或完整字节间的空白，空输入返回空数组，半字节、0x 前缀和非法字符抛 FormatException。Payload.ToHex 输出空格分隔的大写文本。

## 请求响应和主动上报

以下仅演示本地模拟协议。对端以 CRLF 结束每帧，并为查询返回以 OK 开头的应答。

~~~csharp
using System;
using Communication.Sockets;

var options = new TcpClientOptions("127.0.0.1", 5000)
{
    DecoderFactory = () => new DelimiterFrameDecoder(Payload.Hex("0D 0A")),
    Messages = new MessageOptions(receiveCapacity: 32),
    Reconnect = new ReconnectOptions(3, TimeSpan.FromSeconds(1))
    {
        Exponential = true, MaxDelay = TimeSpan.FromSeconds(8),
        StablePeriod = TimeSpan.FromSeconds(10), Jitter = 0.1
    }
};
using var link = new TcpSocketClient(options);
await link.ConnectAsync();
var reply = await link.RequestAsync(Payload.Encode("QUERY\r\n"),
    e => e.GetText().StartsWith("OK ", StringComparison.Ordinal), TimeSpan.FromSeconds(2));
await link.DisconnectAsync();
~~~

- TcpSocketClient 和 TcpSession 均提供 RequestAsync(data, match, timeout, cancellationToken, correlationId)。服务端从 SessionOpened 的 e.Session 通过模式匹配取得 TcpSession。请求数组须包含协议头、长度及结束符，库不自动补齐。
- 默认无流水号，串行候位。match 仅接受对应应答，须排除主动上报。关联协议在 MessageOptions.Correlation 中从帧提取 long?，上报返回 null。发送时传入同一 correlationId，支持乱序返回。在途重复编号拒绝，协议需避免在仍可能收到重复帧时复用编号。两种模式按会话选择。
- 默认最多 64 条、合计 16 MiB 业务请求，含候位。通过 maxPendingRequests 和 maxRequestBytes 调整。未连接、容量不足或编号冲突抛 InvalidOperationException。请求期限含候位和发送，超时抛 TimeoutException，调用方取消抛 OperationCanceledException，断线或提交失败抛 CommunicationException。发送队列仍执行独立准入与发送期限。
- 候位取消不关闭连接。默认情况下，已发送请求超时或取消会关闭整个连接，包括并行请求。只配置 Correlation 仍沿用默认策略。断线不保证远端未执行，库不会重发。匹配异常报告 Callback，当前帧进入上报路径。匹配成功默认仅完成请求，PublishResponses 为 true 时也走普通通知。
- Inbox 在客户端离线时为空，每次连接重新获取。receiveCapacity 默认零，启用后先入队再触发普通事件。只消费队列时无需订阅事件。TryRead(out var frame) 按顺序取出，Count 查看深度，Clear 主动清空。达到条数或 receiveBytes（默认 16 MiB）时默认拒收新帧，DropOldest 为 true 时淘汰足够的旧帧。单帧超出字节预算只丢新帧。事件仍投递，断开清空旧队列。

### 单请求隔离

仅当协议有可靠帧边界、应答原样回显唯一流水号、主动上报可区分、旧应答不会在新连接重放时，才可同时配置 `MessageOptions.IsolatedRequestId` 和 `Correlation`。普通发送和心跳也不能产生与业务请求混淆的应答。无法证明这些条件时保留默认设置。

- IsolatedRequestId 从请求副本读取 long?，须快速返回、只读且不保留数组。缺少 Correlation 时请求抛 InvalidOperationException。请求编号缺失或与 correlationId 不符抛 ArgumentException，提取器异常抛 CommunicationException（Callback），均不发送。
- 由调用方按同一连接的登记顺序严格递增分配编号。并发调用需协调登记顺序，无需等待上笔应答。重复、回退、回绕均抛 InvalidOperationException。登记即占用编号，包括随后被拒绝或撤销的发送。耗尽后须更换连接。详见[隔离决策](ADR-002-请求隔离.md)。
- 仅 Sent 后等待应答超时或取消可以保留连接。部分写入或 Unknown 仍断开。调用方取消、请求超时、离线及发送失败的异常类型不变。发送队列自身超时属于发送失败。完整发送后，匹配与取消以先取得完成权的一方为准。
- 心跳优先。Correlation 对上报返回 null。没有有效等待项且不高于已登记最大值的响应视为过期，含跳号和重复响应，即使 PublishResponses 为 true 也不再次投递。高于最大值的未知编号、上报和未通过业务匹配的帧仍走普通分发。启用后，即使等待项已清空，也会解析后续帧。

## 重连与心跳

ReconnectOptions 默认关闭。maxAttempts 为额外尝试次数，Unlimited 为 true 时忽略次数。RetryInitial 默认 false，开启后 ConnectAsync 会等待首次成功、取消或预算耗尽。Delay 默认 1 秒，Exponential 默认 false，开启后每次翻倍。MaxDelay 同时限制基础间隔和扰动结果，Jitter 取 0 到 1。StablePeriod 默认零，设为正值可防止刚连上就断开时反复重置预算。每次连接独立使用 ConnectTimeout。StateChanged 通知 Reconnecting、Connected、Faulted 或 Disconnected，连续失败保持重连状态，可通过 Diagnostic 和统计观察各次尝试。

KeepAlive 只配置 TCP 系统保活。应用层心跳默认关闭。仅当协议有可靠帧边界，允许探测与业务交错，并能独立识别心跳应答时才配置 `TcpClientOptions.Heartbeat`。每条连接只有一个探测循环，上线通知完成及每轮结束后先等 `interval`。重连创建新等待槽，连续失败从零开始，未完成的业务指令不重发。

| 模式 | 轮次识别 | 超时范围 |
| --- | --- | --- |
| `new HeartbeatOptions(packet, match, interval, timeout, failureLimit)` | 沿用固定报文和专用匹配条件。相同应答无法区分轮次，迟到或重复帧可能完成下一轮。设为一次超时即断开可减少风险，无法防止重复应答 | `timeout` 包含排队、写入和等待应答，发送还受 `QueueOptions.SendTimeout` 限制 |
| `HeartbeatOptions.CreateCorrelated(createPacket, readId, interval, timeout, failureLimit)` | 每轮以独立的 long 编号生成非空报文，仅接受当前编号。编号在同一库实例内跨连接分配，可跳号，进程重启后可能复用 | 排队和写入共用 `QueueOptions.SendTimeout`，确认完整提交后启动 `timeout` |

关联模式须无损编码和回显编号。协议还须通过独立帧类型或保留编号范围区分业务与心跳。例如，先判断操作码，再由 `readId` 对心跳返回回显编号，对损坏的心跳返回 0，对业务响应及上报返回 null。只按编号判断会误消费同号业务。解析器在读取线程对每帧调用，生成器和解析器均须快速返回，不能同步等待断开。跨进程重放需要协议另行校验会话身份。

- 开始写入前不匹配。写入期间可暂存首个匹配应答，完整提交后才算成功。保留的心跳帧即使迟到、重复、编号错误或当前没有探测，也不进入业务匹配、收件箱或数据事件。
- 完整发送后应答超时累计一次，成功清零。连续达到 `failureLimit`（默认 1）报告 `Heartbeat` 并断开，按现有重连预算恢复。写入失败或在途结果未知按 `Send` 关闭连接，不等待心跳阈值。
- 容量不足或写入前排队超时报告 `HeartbeatQueue`。生成失败或解析异常报告 `Callback`，无法分类的帧丢弃。解析异常后本轮仍可接受正确应答。这些本地异常不增加或清零连续超时次数，持续发生时无法据此判断远端存活，调用方应监控诊断。

## 观察与故障

状态、统计和会话集合允许并发读取。快照只反映读取时刻，服务端统计累计所有会话，含已关闭会话。SocketStatistics 按实际套接字字节计数，RejectedSends 只统计满载拒绝。端点重启不清零，不共享全局计数。

StateChanged 在状态提交后触发。SessionOpened 在首次会话读取前触发，SessionClosed 在移除后触发一次。通知在后台执行，不捕获调用方上下文，不持有内部状态锁。同一连接内数据通知有序，不同连接可并发。同步通知中请勿阻塞等待依赖本回调退出的操作，包括停止。可选的 TCP 后台数据通知允许在回调内发送、断开、停止和释放。

### TCP 有界数据事件

客户端或服务端可在 Messages 中设置 `new MessageOptions { DataEvents = new DataEventOptions(capacity: 128, maxBytes: 4194304) }`。省略 DataEvents 时保持同步。两项正数上限按连接单独计算，仅统计等待中的帧，另有最多一帧正在分发。无订阅者时跳过入队。分发时读取当时的订阅者，订阅变更可能影响等待中的消息。

- 任一上限不足（含单帧过大）时默认报告 DataEventCapacity 并断开当前连接。仅可容忍通知缺失的场景才设置 `RejectNewest = true`，此时拒绝新通知并累计 RejectedDataEvents，保留已排队顺序。不会挤出更早的业务事件。
- PendingDataEvents 反映积压，DiscardedDataEvents 记录关闭时清除的待通知帧。DataEventWorkers 包括旧连接尚未返回的线程。每个首次入队的连接占用一个后台线程，同一库实例共享 256 个名额。名额用尽或线程启动失败始终拒绝并断开，按容量故障报告。
- 重连、主动断开、远端关闭、停止及释放都撤销排队项。已进入的回调可晚于关闭通知结束，返回前仍占用名额。跨代操作应核对 SessionId，客户端发送针对当前连接。协议匹配器和生命周期通知仍须快速返回。详见[事件时序](架构设计.md#s02-事件时序)。

建连操作的底层失败通过 CommunicationException 返回，Error 区分环节，InnerException 保留原因。后台故障通过 Diagnostic 发布。逐个隔离普通订阅者同步异常并报告 Callback，继续后续订阅者。诊断订阅者异常不递归上报。异步回调返回后的异常由订阅者处理。

SocketStatistics.MessagesReceived 含匹配响应、心跳及按策略忽略的空帧。SendFailures 统计 Failed 和 Unknown，ReceiveErrors 统计接收和解码错误。ReconnectAttempts 只计实际自动尝试。SendQueueLength 含候位、不含正在写入，ReceiveQueueLength 和 DroppedMessages 观察消费积压及溢出。ConnectedDuration 仅反映当前连接，ClientCount 在服务端为活动连接数。解码器、匹配器和事件处理异常使用固定说明，不附带业务异常或载荷。库无内置日志输出。

### S08 统计口径

每次读取 `Statistics` 得到独立只读快照。客户端按对象累计，手动重连和自动重连都保留旧值。单次连接的身份和起点见 `CurrentSession`，`ConnectedDuration` 只表示当前在线时长。单个 `TcpSession` 只统计本会话。服务端按对象汇总全部会话及服务端自身的事件，含已退出会话，峰值取各会话同时占用的合计峰值。UDP 按端点累计，TCP 专属项保持零或空。

| 指标 | 计量边界 |
| --- | --- |
| Requests、PendingRequests | 取得业务请求容量后登记，含串行候位，不含心跳、入口参数错误、离线及容量准入拒绝。PendingRequests 为尚未结束数，旧连接清理中的请求到退出时扣除。 |
| SuccessfulRequests、TimedOutRequests、CanceledRequests、FailedRequests | 分别为返回匹配帧、请求总期限超时、调用方取消、其他失败（含准入后的流水号校验、断线、发送失败）。四项加等待数等于请求总数，计数饱和前成立。 |
| LastResponseTime、AverageResponseTime、MaxResponseTime | 仅成功请求，从准入至返回匹配帧，含候位、发送和异步调度。按单调时钟计时，单位为 TimeSpan，无样本为零。均值按每笔成功请求在线更新。 |
| SendQueueLength、SendQueueBytes、PeakSendQueueLength、PeakSendQueueBytes | 就绪区与候位区合计条数、字节数及各自峰值。服务端全局预算当前占用看服务端 SendBufferBytes，含预留与在途。 |
| RejectedSends、DiscardedSends、TimedOutSends、CanceledSends | 分别统计满载拒绝、关闭时清除的未写消息、中断原因为超时或取消的发送。统计经过发送队列的业务、请求和心跳发送。Unknown 同时计入 SendFailures 和对应中断原因，不能相加推算总数。 |
| PeakReceiveQueueLength、PeakPendingDataEvents | Inbox 待消费帧数和异步事件待分发帧数的峰值。当前量看 ReceiveQueueLength、PendingDataEvents。DroppedMessages 只计 Inbox 溢出，RejectedDataEvents、DiscardedDataEvents 分别计事件拒绝和关闭清除。 |
| FirstConnectedAt、LastConnectedAt、LastDisconnectedAt、Disconnects | 首次及最近 TCP 建连时间、最近退出时间和已退出会话数，含主动停止。连接尝试失败不算断开。所有时间戳为 UTC，无记录时为空。 |
| LastDisconnectReason | 最近退出原因。Stopped 为主动停止，Closed 为无故障结束，RequestInterrupted 为非隔离请求中断，RequestWriteUnknown 为请求写入结果未知，故障使用 CommunicationError 成员名。重连成功后保留。 |
| ReconnectSuccesses、ReconnectFailures | 自动尝试中成功建连和建连失败的次数，含首次失败后的自动重试。未结束或取消的尝试只计 ReconnectAttempts。 |
| LastSentAt、LastReceivedAt | 最近完整提交消息或数据报、最近成功读取的 UTC 时间。接收在解码前登记，含 UDP 空报。短写只更新 BytesSent，发送成功不保证对端收到。 |
| DecodeFailures、FrameTimeouts | 最终因解码失败、半包空闲或组帧总期限超时而退出的会话数。远端关闭残帧计解码失败，诊断转发不重复计数。 |
| HeartbeatSuccesses、HeartbeatFailures | 已提交心跳收到有效应答、等待应答超时的轮数。排队拒绝、生成失败、解析异常后未收到有效应答及主动关闭不算对端超时。 |
| UnexpectedResponses | 隔离模式下已失效或重复的应答、心跳编号不符或无有效探测可接收的应答。普通业务匹配失败可能是主动上报，不据此推断迟到。 |
| CallbackErrors、SlowCallbacks | 前者统计事件、流水号解析、匹配、心跳生成或解析异常。后者按系统毫秒计时粒度估算单个事件订阅者同步耗时达到 100 ms 的次数。两者含诊断订阅者，异步返回后的工作不计。服务端自身订阅者只计入服务端。 |

请求计数和耗时在同一临界区采样，队列预算沿用原有发送锁。其余高频计数单独原子读写，不保证跨字段或跨对象的同一瞬间一致。累计量达到 Int64 上限后保持上限。分位数可在压测工具按固定对数区间分桶，按累计频数估算 P95、P99，误差受桶宽和溢出桶限制。本阶段库内不维护直方图或历史样本。

定位后台故障时先看 `DiagnosticEventArgs.Stage`（连接、收发、分帧、心跳、分发或会话），再核对 `SessionId`、`Error.Error` 和 `Error.Message`。诊断订阅者抛错只计数，不再触发诊断。宿主记录日志时避免直接输出底层异常链、业务报文、令牌或凭据。
