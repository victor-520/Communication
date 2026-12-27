using System;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Communication.Sockets;

/// <summary>
/// 仅在本机回环地址运行的双目标验收程序
/// </summary>
internal static class Program
{
    #region 回环验收
    /// <summary>
    /// 限制整套验证时间并输出实际运行环境
    /// </summary>
    /// <returns>全部通过返回零，失败返回一</returns>
    private static async Task<int> Main()
    {
        try
        {
            var run = RunAsync();
            if (await Task.WhenAny(run, Task.Delay(60000)) != run)
                throw new TimeoutException("Loopback deadline");
            await run;
            Console.WriteLine(
                $"Loopback passed on {Environment.Version}, IPv6={Socket.OSSupportsIPv6}"
            );
            return 0;
        }
        catch (Exception ex)
        {
            Console.Error.WriteLine(ex);
            return 1;
        }
    }

    /// <summary>
    /// 逐个核验连接、字节流及并发边界
    /// </summary>
    /// <returns>所有回环场景的完成任务</returns>
    private static async Task RunAsync()
    {
        Console.WriteLine("P3 TCP");
        await CheckServerAsync(IPAddress.Loopback);
        await CheckStopRaceAsync();
        Console.WriteLine("P3 UDP");
        await CheckDatagramsAsync(IPAddress.Loopback);
        if (Socket.OSSupportsIPv6)
        {
            await CheckServerAsync(IPAddress.IPv6Loopback);
            await CheckDatagramsAsync(IPAddress.IPv6Loopback);
        }
        Console.WriteLine("Queue");
        await CheckQueueAsync();
        Console.WriteLine("Connect");
        await CheckConnectAsync();
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        try
        {
            var ep = (IPEndPoint)listener.LocalEndpoint;
            using var client = new TcpSocketClient("localhost", ep.Port);
            var received = new TaskCompletionSource<DataReceivedEventArgs>(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            client.DataReceived += (_, e) => received.TrySetResult(e);
            await client.ConnectAsync();
            using var peer = await listener.AcceptTcpClientAsync();
            Check(client.CurrentSession!.RemoteEndPoint.Equals(ep), "remote");
            var stream = peer.GetStream();
            var data = new byte[] { 1, 2, 255, 4 };
            var writing = client.SendAsync(data, 1, 2);
            data[1] = 0;
            Check((await writing).Status == SendStatus.Sent, "sent");
            await client.SendAsync("中", Encoding.Unicode);
            await client.SendHexAsync("00 ff");
            Check(
                (await ReadAsync(stream, 6)).SequenceEqual(new byte[] { 2, 255, 45, 78, 0, 255 }),
                "wire"
            );
            await stream.WriteAsync(data, 0, 4);
            Check((await received.Task).SessionId == client.CurrentSession.Id, "identity");
            await client.DisconnectAsync();
            Console.WriteLine("Traffic");
            await CheckTrafficAsync(listener);
            Console.WriteLine("Sessions");
            await CheckSessionsAsync(listener);
            Console.WriteLine("Reset");
            await CheckResetAsync(listener);
            Console.WriteLine("InterruptedReconnect");
            await CheckInterruptedReconnectAsync(listener);
            Console.WriteLine("BlockedSend");
            await CheckBlockedSendAsync(listener);
            Console.WriteLine("Lifecycle");
            await CheckLifecycleAsync(listener);
            if (Socket.OSSupportsIPv6)
            {
                var v6 = new TcpListener(IPAddress.IPv6Loopback, 0);
                v6.Start();
                try
                {
                    await CheckLifecycleAsync(v6);
                }
                finally
                {
                    v6.Stop();
                }
            }
        }
        finally
        {
            listener.Stop();
        }
    }

    /// <summary>
    /// 读取指定长度以容忍任意 TCP 拆分
    /// </summary>
    /// <param name="stream">回环对端</param>
    /// <param name="count">预期字节数</param>
    /// <returns>按流顺序拼接的字节</returns>
    private static async Task<byte[]> ReadAsync(NetworkStream stream, int count)
    {
        var data = new byte[count];
        int offset = 0;
        while (offset < count)
        {
            int n = await stream.ReadAsync(data, offset, count - offset);
            if (n == 0)
                throw new Exception("Unexpected EOF");
            offset += n;
        }
        return data;
    }

    /// <summary>
    /// 报告首个未满足的条件
    /// </summary>
    /// <param name="ok">是否满足</param>
    /// <param name="name">验收项</param>
    private static void Check(bool ok, string name)
    {
        if (!ok)
            throw new Exception(name);
    }
    #endregion


    #region 发送边界
    /// <summary>
    /// 用确定的短写和暂停消费的通道验证偏移、候位和容量
    /// </summary>
    /// <returns>断言完成任务</returns>
    private static async Task CheckQueueAsync()
    {
        var input = new byte[] { 1, 2, 3, 4, 5 };
        int sent = 0;
        await SendQueue.WriteAllAsync(
            input,
            s =>
            {
                Check(s.Offset == sent && s.Count == input.Length - sent, "short write suffix");
                return Task.FromResult(Math.Min(2, s.Count));
            },
            n => sent += n
        );
        Check(sent == 5, "short writes");
        try
        {
            await SendQueue.WriteAllAsync(input, _ => Task.FromResult(0), _ => { });
            throw new Exception("zero write");
        }
        catch (System.IO.IOException) { }
        foreach (var mode in new[] { QueueFullMode.Reject, QueueFullMode.Wait })
        {
            using var socket = new Socket(
                AddressFamily.InterNetwork,
                SocketType.Stream,
                ProtocolType.Tcp
            );
            var queue = new SendQueue(
                socket,
                new QueueOptions(2, mode, TimeSpan.FromMilliseconds(500), 5),
                _ => { }
            );
            using var cancel = new CancellationTokenSource();
            var first = queue.Submit(input, 0, 4, cancel.Token);
            Check(
                await first.Admission == SendStatus.Queued && !first.Completion.IsCompleted,
                "admission"
            );
            using var waiting = new CancellationTokenSource();
            var second = queue.Submit(input, 0, 2, waiting.Token);
            if (mode == QueueFullMode.Reject)
                Check((await second.Completion).Status == SendStatus.QueueFull, "byte limit");
            else
            {
                Check(!second.Admission.IsCompleted, "waiting");
                Check(
                    (await queue.Submit(input, 0, 4, default).Completion).Status
                        == SendStatus.QueueFull,
                    "wait budget"
                );
                waiting.Cancel();
                Check((await second.Completion).Status == SendStatus.Canceled, "wait cancel");
            }
            var third = queue.Submit(input, 0, 2, default);
            cancel.Cancel();
            Check((await first.Completion).Status == SendStatus.Canceled, "queue cancel");
            if (mode == QueueFullMode.Wait)
            {
                Check(await third.Admission == SendStatus.Queued, "promotion");
                Check((await third.Completion).Status == SendStatus.TimedOut, "timeout");
            }
            var a = queue.Submit(input, 0, 1, default);
            var b = queue.Submit(input, 0, 1, default);
            var c = queue.Submit(input, 0, 1, default);
            Check(
                mode == QueueFullMode.Wait
                    ? !c.Admission.IsCompleted
                    : await c.Admission == SendStatus.QueueFull,
                "message limit"
            );
            queue.Close();
            await queue.RunAsync();
            Check(
                (await a.Completion).Status == SendStatus.Unavailable
                    && (await b.Completion).Status == SendStatus.Unavailable,
                "drain"
            );
            if (mode == QueueFullMode.Wait)
                Check((await c.Completion).Status == SendStatus.Unavailable, "waiting drain");
        }
    }

    /// <summary>
    /// 让对端暂停读取以验证在途取消、超时和断开
    /// </summary>
    /// <param name="listener">回环监听器</param>
    /// <returns>各中断场景的完成任务</returns>
    private static async Task CheckBlockedSendAsync(TcpListener listener)
    {
        var ep = (IPEndPoint)listener.LocalEndpoint;
        foreach (
            var reason in new[] { SendStatus.Canceled, SendStatus.TimedOut, SendStatus.Unavailable }
        )
        {
            using var cancel = new CancellationTokenSource();
            using var client = new TcpSocketClient(
                new TcpClientOptions(
                    ep,
                    new QueueOptions(
                        2,
                        sendTimeout: TimeSpan.FromMilliseconds(
                            reason == SendStatus.TimedOut ? 800 : 10000
                        )
                    )
                )
            );
            await client.ConnectAsync();
            using var peer = await listener.AcceptTcpClientAsync();
            peer.ReceiveBufferSize = 1024;
            var writing = client.Enqueue(new byte[12 * 1024 * 1024], cancel.Token);
            await writing.Admission;
            await ReadAsync(peer.GetStream(), 1);
            Check(!writing.Completion.IsCompleted, "expected blocked writer");
            var pending = client.SendAsync(new byte[] { 99 });
            if (reason == SendStatus.Canceled)
                cancel.Cancel();
            if (reason == SendStatus.Unavailable)
                await client.StopAsync();
            var result = await writing.Completion;
            Check(
                result.Status == SendStatus.Unknown && result.Reason == reason,
                $"in flight {reason} {result.Status} {result.Reason}"
            );
            var queued = await pending;
            Check(
                queued.BytesSent == 0
                    && (
                        queued.Status == SendStatus.Unavailable
                        || reason == SendStatus.TimedOut && queued.Status == SendStatus.TimedOut
                    ),
                $"no replay {reason} {queued.Status}"
            );
            await client.StopAsync();
        }
    }
    #endregion


    #region 连接竞争
    /// <summary>
    /// 用可取消的异步等待控制建连窗口，不依赖外部地址
    /// </summary>
    /// <returns>连接竞争验证任务</returns>
    private static async Task CheckConnectAsync()
    {
        foreach (string action in new[] { "stop", "cancel", "timeout", "dispose" })
        {
            var entered = new TaskCompletionSource<bool>(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            using var caller = new CancellationTokenSource();
            using var client = new TcpSocketClient(
                new TcpClientOptions(
                    "127.0.0.1",
                    1,
                    connectTimeout: TimeSpan.FromMilliseconds(action == "timeout" ? 100 : 5000)
                ),
                async (_, token) =>
                {
                    entered.SetResult(true);
                    await Task.Delay(Timeout.Infinite, token);
                    throw new Exception("unexpected success");
                }
            );
            var start = client.ConnectAsync(caller.Token);
            await entered.Task;
            try
            {
                await client.ConnectAsync();
                throw new Exception("duplicate");
            }
            catch (InvalidOperationException) { }
            if (action == "stop")
                await client.StopAsync();
            if (action == "dispose")
                client.Dispose();
            if (action == "cancel")
                caller.Cancel();
            try
            {
                await start;
                throw new Exception(action);
            }
            catch (OperationCanceledException) when (action != "timeout") { }
            catch (TimeoutException) when (action == "timeout") { }
            Check(
                client.State
                    == (
                        action == "dispose" ? ConnectionState.Disposed
                        : action == "timeout" ? ConnectionState.Faulted
                        : ConnectionState.Disconnected
                    ),
                action
            );
            await client.StopAsync();
        }
    }

    /// <summary>
    /// 重复建连、并发停止并在读取等待中释放
    /// </summary>
    /// <param name="listener">回环监听器</param>
    /// <returns>生命周期验证任务</returns>
    private static async Task CheckLifecycleAsync(TcpListener listener)
    {
        var ep = (IPEndPoint)listener.LocalEndpoint;
        using var client = new TcpSocketClient(new TcpClientOptions(ep, keepAlive: true));
        int closed = 0;
        var states = new System.Collections.Generic.List<ConnectionState>();
        client.StateChanged += (_, e) => states.Add(e.Current);
        client.Disconnected += (_, _) => Interlocked.Increment(ref closed);
        for (int i = 0; i < 5; i++)
        {
            using var cts = new CancellationTokenSource();
            await client.StartAsync(cts.Token);
            cts.Cancel();
            using var peer = await listener.AcceptTcpClientAsync();
            var id = client.CurrentSession!.Id;
            await client.ConnectAsync();
            Check(
                client.CurrentSession!.Id == id
                    && client.LocalEndPoint!.Equals(peer.Client.RemoteEndPoint),
                "session"
            );
            if (i == 4)
            {
                client.Dispose();
                client.Dispose();
            }
            await Task.WhenAll(client.StopAsync(), client.DisconnectAsync());
            Check(closed == i + 1 && client.CurrentSession == null, "one close");
        }
        var cycle = new[]
        {
            ConnectionState.Connecting,
            ConnectionState.Connected,
            ConnectionState.Disconnecting,
            ConnectionState.Disconnected,
        };
        Check(
            states.SequenceEqual(
                Enumerable
                    .Range(0, 4)
                    .SelectMany(_ => cycle)
                    .Concat(
                        new[]
                        {
                            ConnectionState.Connecting,
                            ConnectionState.Connected,
                            ConnectionState.Disposed,
                        }
                    )
            ),
            "state order"
        );
        try
        {
            await client.ReconnectAsync();
            throw new Exception("disposed");
        }
        catch (ObjectDisposedException) { }
        try
        {
            await client.SendAsync(new byte[] { 1 });
            throw new Exception("disposed send");
        }
        catch (ObjectDisposedException) { }
    }
    #endregion


    #region 数据与事件
    /// <summary>
    /// 确认远端复位有一次接收诊断并可重新启动
    /// </summary>
    /// <param name="listener">回环监听器</param>
    /// <returns>异常断开验证任务</returns>
    private static async Task CheckResetAsync(TcpListener listener)
    {
        var ep = (IPEndPoint)listener.LocalEndpoint;
        using var client = new TcpSocketClient(new TcpClientOptions(ep));
        int errors = 0;
        var reset = new TaskCompletionSource<bool>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        client.Diagnostic += (_, e) =>
        {
            if (e.Error.Error == CommunicationError.Receive)
            {
                Interlocked.Increment(ref errors);
                reset.TrySetResult(true);
            }
        };
        await client.ConnectAsync();
        using var peer = await listener.AcceptTcpClientAsync();
        peer.Client.LingerState = new LingerOption(true, 0);
        peer.Client.Close(0);
        if (await Task.WhenAny(reset.Task, Task.Delay(3000)) != reset.Task)
            throw new Exception($"RST state {client.State}");
        Check(client.State == ConnectionState.Faulted && client.CurrentSession == null, "reset");
        await client.ConnectAsync();
        using var next = await listener.AcceptTcpClientAsync();
        await client.StopAsync();
        Check(errors == 1, "one reset");
    }

    /// <summary>
    /// 停止中断正在等待旧回调的重连，取消等待不撤销停止
    /// </summary>
    /// <param name="listener">回环监听器</param>
    /// <returns>重连竞态验证任务</returns>
    private static async Task CheckInterruptedReconnectAsync(TcpListener listener)
    {
        var ep = (IPEndPoint)listener.LocalEndpoint;
        using var client = new TcpSocketClient(
            new TcpClientOptions(ep, new QueueOptions(maxQueuedBytes: 1))
        );
        using var release = new ManualResetEventSlim();
        var entered = new TaskCompletionSource<bool>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        client.DataReceived += (_, _) =>
        {
            entered.TrySetResult(true);
            release.Wait(TimeSpan.FromSeconds(10));
        };
        await client.ConnectAsync();
        using var peer = await listener.AcceptTcpClientAsync();
        Check(
            (await client.SendAsync(new byte[2])).Status == SendStatus.QueueFull
                && client.Statistics.RejectedSends == 1,
            "oversize"
        );
        await peer.GetStream().WriteAsync(new byte[] { 1 }, 0, 1);
        await entered.Task;
        var change = client.ReconnectAsync();
        try
        {
            await client.StopAsync(new CancellationToken(true));
            throw new Exception("wait canceled");
        }
        catch (OperationCanceledException) { }
        finally
        {
            release.Set();
        }
        try
        {
            await change;
            throw new Exception("reconnected after stop");
        }
        catch (OperationCanceledException) { }
        await client.StopAsync();
        Check(client.State == ConnectionState.Disconnected && !listener.Pending(), "stop wins");
    }

    /// <summary>
    /// 验证大报文和并发请求无交错，另一实例保持独立
    /// </summary>
    /// <param name="listener">回环监听器</param>
    /// <returns>字节流验证任务</returns>
    private static async Task CheckTrafficAsync(TcpListener listener)
    {
        var ep = (IPEndPoint)listener.LocalEndpoint;
        using var a = new TcpSocketClient(new TcpClientOptions(ep));
        using var b = new TcpSocketClient(new TcpClientOptions(ep));
        await a.ConnectAsync();
        using var peer = await listener.AcceptTcpClientAsync();
        await b.ConnectAsync();
        using var other = await listener.AcceptTcpClientAsync();
        var stream = peer.GetStream();
        var data = new byte[2 * 1024 * 1024];
        new Random(27).NextBytes(data);
        var writing = a.SendAsync(data);
        Check(
            data.SequenceEqual(await ReadAsync(stream, data.Length))
                && (await writing).BytesSent == data.Length,
            "large send"
        );
        var full = new TaskCompletionSource<bool>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        int index = 0;
        DataReceivedEventArgs? first = null;
        a.DataReceived += (_, e) =>
        {
            first ??= e;
            foreach (byte value in e.Data)
                if (value != data[index++])
                    full.TrySetResult(false);
            if (index == data.Length)
                full.TrySetResult(true);
        };
        await stream.WriteAsync(data, 0, data.Length);
        Check(
            await full.Task && first!.Data.SequenceEqual(data.Take(first.Data.Length)),
            "large receive"
        );
        var tasks = Enumerable
            .Range(0, 32)
            .Select(i => Task.Run(() => a.SendAsync(Enumerable.Repeat((byte)i, 8192).ToArray())))
            .ToArray();
        var wire = await ReadAsync(stream, 32 * 8192);
        Check(
            (await Task.WhenAll(tasks)).All(x => x.Status == SendStatus.Sent),
            "concurrent writes"
        );
        var seen = new bool[32];
        for (int i = 0; i < wire.Length; i += 8192)
        {
            byte id = wire[i];
            Check(!seen[id] && wire.Skip(i).Take(8192).All(v => v == id), "interleaving");
            seen[id] = true;
        }
        for (byte i = 0; i < 32; i++)
            tasks[i] = a.SendAsync(new[] { i });
        await Task.WhenAll(tasks);
        Check(
            (await ReadAsync(stream, 32)).SequenceEqual(
                Enumerable.Range(0, 32).Select(i => (byte)i)
            ),
            "FIFO"
        );
        await a.StopAsync();
        Check(
            b.CurrentSession != null
                && b.Statistics.BytesSent == 0
                && a.Statistics.BytesReceived == data.Length,
            "instances"
        );
        await b.StopAsync();
    }

    /// <summary>
    /// 慢回调延迟重连，异常订阅者不影响后续交付
    /// </summary>
    /// <param name="listener">回环监听器</param>
    /// <returns>代次和远端关闭验证任务</returns>
    private static async Task CheckSessionsAsync(TcpListener listener)
    {
        var ep = (IPEndPoint)listener.LocalEndpoint;
        using var client = new TcpSocketClient(new TcpClientOptions(ep));
        using var release = new ManualResetEventSlim();
        var entered = new TaskCompletionSource<Guid>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var next = new TaskCompletionSource<Guid>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var ended = new TaskCompletionSource<bool>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        int diagnosed = 0,
            closed = 0;
        client.Diagnostic += (_, _) => throw new Exception();
        client.Diagnostic += (_, e) =>
        {
            if (e.Error.Error == CommunicationError.Callback)
                Interlocked.Increment(ref diagnosed);
        };
        client.DataReceived += (_, _) => throw new Exception();
        client.DataReceived += (_, e) =>
        {
            if (entered.TrySetResult(e.SessionId!.Value))
                release.Wait(TimeSpan.FromSeconds(10));
            else
                next.TrySetResult(e.SessionId.Value);
        };
        client.Disconnected += (_, _) =>
        {
            if (Interlocked.Increment(ref closed) == 2)
                ended.SetResult(true);
        };
        await client.ConnectAsync();
        using var old = await listener.AcceptTcpClientAsync();
        var id = client.CurrentSession!.Id;
        await old.GetStream().WriteAsync(new byte[] { 1 }, 0, 1);
        Check(await entered.Task == id, "old id");
        var change = client.ReconnectAsync();
        Check(!change.IsCompleted && client.CurrentSession == null, "callback barrier");
        release.Set();
        await change;
        using var peer = await listener.AcceptTcpClientAsync();
        await peer.GetStream().WriteAsync(new byte[] { 2 }, 0, 1);
        Check(
            await next.Task == client.CurrentSession!.Id
                && client.CurrentSession.Id != id
                && diagnosed == 2,
            "isolation"
        );
        peer.Close();
        await ended.Task;
        Check(client.State == ConnectionState.Disconnected && closed == 2, "remote EOF");
        await client.StopAsync();
    }
    #endregion


    #region 服务端验收
    /// <summary>
    /// 等待异步事件满足条件，超时保留具体失败场景
    /// </summary>
    /// <param name="ready">验收条件</param>
    /// <param name="name">场景名称</param>
    /// <returns>条件成立的任务</returns>
    private static async Task UntilAsync(Func<bool> ready, string name)
    {
        using var limit = new CancellationTokenSource(5000);
        while (!ready())
        {
            if (limit.IsCancellationRequested)
                throw new TimeoutException(name);
            await Task.Delay(5);
        }
    }

    /// <summary>
    /// 核验多会话隔离、慢端背压、容量和连接替换
    /// </summary>
    /// <param name="address">回环地址</param>
    /// <returns>服务端场景的完成任务</returns>
    private static async Task CheckServerAsync(IPAddress address)
    {
        using var server = new TcpSocketServer(
            new TcpServerOptions(new IPEndPoint(address, 0), backlog: 16, maxSessions: 2)
        );
        int opened = 0,
            closed = 0,
            errors = 0,
            rejected = 0,
            invalid = 0;
        long received = 0;
        server.SessionOpened += (_, e) =>
        {
            e.Session.DataReceived += (_, args) =>
            {
                if (args.SessionId != e.Session.Info.Id)
                    Interlocked.Increment(ref invalid);
                Interlocked.Add(ref received, args.Data.Length);
            };
            Interlocked.Increment(ref opened);
            throw new Exception("isolated");
        };
        server.SessionClosed += (_, e) =>
        {
            if (server.Sessions.Any(s => s.Info.Id == e.Session.Info.Id))
                Interlocked.Increment(ref invalid);
            Interlocked.Increment(ref closed);
        };
        server.Diagnostic += (_, _) => throw new Exception("diagnostic");
        server.Diagnostic += (_, e) =>
        {
            if (e.Error.Error == CommunicationError.Callback)
                Interlocked.Increment(ref errors);
            if (e.Error.Error == CommunicationError.Accept)
                Interlocked.Increment(ref rejected);
        };
        server.DataReceived += (sender, e) =>
        {
            _ = server.SendAsync(e.SessionId!.Value, e.Data);
        };
        await server.StartAsync();
        await server.StartAsync();
        var ep = server.LocalEndPoint!;
        using var conflict = new TcpSocketServer(new TcpServerOptions(ep));
        try
        {
            await conflict.StartAsync();
            throw new Exception("duplicate bind");
        }
        catch (CommunicationException ex)
        {
            Check(ex.Error == CommunicationError.Bind, "bind");
        }
        await conflict.StopAsync();
        using var a = new TcpClient(address.AddressFamily);
        using var b = new TcpClient(address.AddressFamily);
        await Task.WhenAll(a.ConnectAsync(address, ep.Port), b.ConnectAsync(address, ep.Port));
        await UntilAsync(() => Volatile.Read(ref errors) == 2, "callback isolation");
        var first = server.Sessions.Single(s =>
            s.Info.RemoteEndPoint.Equals(a.Client.LocalEndPoint)
        );
        var second = server.Sessions.Single(s =>
            s.Info.RemoteEndPoint.Equals(b.Client.LocalEndPoint)
        );
        Check(
            first.Info.Id != second.Info.Id && first.Info.LocalEndPoint.Equals(ep),
            "connection snapshots"
        );
        using (var excess = new TcpClient(address.AddressFamily))
        {
            await excess.ConnectAsync(address, ep.Port);
            await UntilAsync(() => Volatile.Read(ref rejected) == 1, "capacity");
            Check(server.SessionCount == 2, "limit");
        }
        async Task EchoAsync(TcpClient peer, byte value)
        {
            var bytes = Enumerable.Repeat(value, 131072).ToArray();
            await peer.GetStream().WriteAsync(bytes, 0, bytes.Length);
            Check(
                (await ReadAsync(peer.GetStream(), bytes.Length)).SequenceEqual(bytes),
                "cross-session data"
            );
        }
        await Task.WhenAll(EchoAsync(a, 17), EchoAsync(b, 201));
        await UntilAsync(
            () => second.Statistics.BytesSent == 131072 && first.Statistics.BytesSent == 131072,
            "write counters"
        );
        Check(received == 262144 && first.Statistics.BytesReceived == 131072, "traffic");
        var all = await server.BroadcastAsync(new byte[] { 42 });
        Check(all.Count == 2 && all.Values.All(r => r.Status == SendStatus.Sent), "broadcast");
        foreach (var peer in new[] { a, b })
            Check((await ReadAsync(peer.GetStream(), 1))[0] == 42, "broadcast bytes");
        a.ReceiveBufferSize = 1024;
        var slow = first.SendAsync(new byte[12 * 1024 * 1024]);
        await UntilAsync(() => first.Statistics.BytesSent > 131073, "partial progress");
        var racing = server.BroadcastAsync(new byte[] { 73 });
        Check(
            (await ReadAsync(b.GetStream(), 1))[0] == 73 && !slow.IsCompleted,
            "slow peer isolation"
        );
        await server.DisconnectAsync(first.Info.Id);
        var results = await racing;
        Check(
            results.Count == 2
                && results[first.Info.Id].Status != SendStatus.Sent
                && results[second.Info.Id].Status == SendStatus.Sent,
            "broadcast disconnect"
        );
        Check(
            (await slow).Status == SendStatus.Unknown && server.SessionCount == 1,
            "partial close"
        );
        using var replacement = new TcpClient(address.AddressFamily);
        await replacement.ConnectAsync(address, ep.Port);
        await UntilAsync(() => Volatile.Read(ref opened) == 3, "replacement");
        await first.StopAsync();
        Check(
            (await server.SendAsync(first.Info.Id, new byte[] { 1 })).Status
                == SendStatus.Unavailable
                && server.SessionCount == 2,
            "old id"
        );
        await server.DisconnectAllAsync();
        Check(
            server.SessionCount == 0
                && server.State == ConnectionState.Active
                && closed == 3
                && invalid == 0,
            "disconnect all"
        );
        await Task.WhenAll(server.StopAsync(), server.StopAsync());
        Check(
            server.LocalEndPoint == null && server.Statistics.BytesReceived == 262144,
            "retained counters"
        );
        await conflict.StartAsync();
        await conflict.StopAsync();
        await server.StartAsync();
        server.Dispose();
        await server.StopAsync();
        Check(server.State == ConnectionState.Disposed, "server disposal");
    }

    /// <summary>
    /// 反复接入并在下线回调未返回时尝试连接已停止的监听端口
    /// </summary>
    /// <returns>停止和通知竞争的完成任务</returns>
    private static async Task CheckStopRaceAsync()
    {
        using var server = new TcpSocketServer(
            new TcpServerOptions(new IPEndPoint(IPAddress.Loopback, 0))
        );
        int opened = 0,
            closed = 0;
        var transitions = new System.Collections.Concurrent.ConcurrentQueue<ConnectionState>();
        server.StateChanged += (_, e) => transitions.Enqueue(e.Current);
        server.SessionOpened += (_, _) => Interlocked.Increment(ref opened);
        server.SessionClosed += (_, _) => Interlocked.Increment(ref closed);
        for (int cycle = 0; cycle < 3; cycle++)
        {
            await server.StartAsync();
            var target = server.LocalEndPoint!;
            for (int i = 0; i < 20; i++)
            {
                using var peer = new TcpClient();
                await peer.ConnectAsync(target.Address, target.Port);
            }
            await UntilAsync(
                () => Volatile.Read(ref closed) == (cycle + 1) * 20,
                "connection churn"
            );
            await server.StopAsync();
        }
        using var release = new ManualResetEventSlim();
        var entered = new TaskCompletionSource<bool>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        server.SessionClosed += (_, _) =>
        {
            entered.TrySetResult(true);
            release.Wait(5000);
        };
        await server.StartAsync();
        var ep = server.LocalEndPoint!;
        using var active = new TcpClient();
        await active.ConnectAsync(ep.Address, ep.Port);
        await UntilAsync(() => Volatile.Read(ref opened) == 61, "active connection");
        var stop = server.StopAsync();
        try
        {
            await entered.Task;
            Check(!stop.IsCompleted, "wait for callback");
            using var late = new TcpClient();
            try
            {
                await late.ConnectAsync(ep.Address, ep.Port);
                throw new Exception("late accept");
            }
            catch (SocketException) { }
        }
        finally
        {
            release.Set();
        }
        await stop;
        Check(opened == closed && server.State == ConnectionState.Stopped, "stop race");
        Check(
            transitions.SequenceEqual(
                Enumerable
                    .Range(0, 4)
                    .SelectMany(_ =>
                        new[]
                        {
                            ConnectionState.Starting,
                            ConnectionState.Active,
                            ConnectionState.Stopping,
                            ConnectionState.Stopped,
                        }
                    )
            ),
            "state order"
        );
    }
    #endregion


    #region 数据报验收
    /// <summary>
    /// 核验单报交付、来源、超限恢复和重新绑定
    /// </summary>
    /// <param name="address">回环地址</param>
    /// <returns>数据报场景的完成任务</returns>
    private static async Task CheckDatagramsAsync(IPAddress address)
    {
        var local = new IPEndPoint(address, 0);
        using var receiver = new UdpEndpoint(new UdpOptions(local, 4));
        var packets = new System.Collections.Concurrent.ConcurrentQueue<DataReceivedEventArgs>();
        int truncated = 0;
        receiver.DataReceived += (_, e) => packets.Enqueue(e);
        receiver.Diagnostic += (_, e) =>
        {
            if (e.Error.Error == CommunicationError.Receive)
                Interlocked.Increment(ref truncated);
        };
        try
        {
            await receiver.StartAsync(new CancellationToken(true));
            throw new Exception("canceled bind");
        }
        catch (OperationCanceledException) { }
        await receiver.StartAsync();
        await receiver.StartAsync();
        var target = receiver.LocalEndPoint!;
        using var a = new UdpEndpoint(
            new UdpOptions(
                local,
                65535,
                target,
                enableBroadcast: address.Equals(IPAddress.Loopback)
            )
        );
        using var b = new UdpEndpoint(new UdpOptions(local));
        await a.StartAsync();
        await b.StartAsync();
        if (address.Equals(IPAddress.Loopback))
        {
            using var probe = new Socket(
                AddressFamily.InterNetwork,
                SocketType.Dgram,
                ProtocolType.Udp
            );
            probe.Bind(local);
            SocketPlatform.ConfigureDatagram(probe, new UdpOptions(local));
            Check(!probe.EnableBroadcast, "broadcast default");
            SocketPlatform.ConfigureDatagram(
                probe,
                new UdpOptions(local, 65535, enableBroadcast: true)
            );
            Check(probe.EnableBroadcast, "broadcast opt-in");
            var group = IPAddress.Parse("239.255.37.10");
            a.JoinMulticastGroup(group);
            a.LeaveMulticastGroup(group);
        }
        async Task PacketAsync(Task<SendResult> send, UdpEndpoint sender, byte[] expected)
        {
            var result = await send;
            Check(
                result.Status == SendStatus.Sent && result.BytesSent == expected.Length,
                "datagram submission " + result.Error
            );
            await UntilAsync(() => !packets.IsEmpty, "missing datagram " + expected.Length);
            Check(
                packets.TryDequeue(out var packet)
                    && packet.SessionId == null
                    && packet.RemoteEndPoint.Equals(sender.LocalEndPoint)
                    && packet.Data.SequenceEqual(expected),
                "datagram content"
            );
        }
        await PacketAsync(a.SendAsync(Array.Empty<byte>()), a, Array.Empty<byte>());
        await PacketAsync(
            b.SendHexAsync("00 ff 7E 80", target),
            b,
            new byte[] { 0, 255, 126, 128 }
        );
        await PacketAsync(a.SendAsync("中"), a, Encoding.UTF8.GetBytes("中"));
        foreach (int size in new[] { 5, 256 })
        {
            Check((await a.SendAsync(new byte[size])).Status == SendStatus.Sent, "oversize submit");
            await UntilAsync(
                () => Volatile.Read(ref truncated) == (size == 5 ? 1 : 2),
                "truncation"
            );
        }
        Check(
            (await a.SendAsync(new byte[] { 3 }, new CancellationToken(true))).Status
                == SendStatus.Canceled,
            "udp cancel"
        );
        await PacketAsync(a.SendAsync(new byte[] { 4 }), a, new byte[] { 4 });
        Check(packets.IsEmpty, "truncated prefix");
        await receiver.StopAsync();
        Check(
            (await receiver.SendAsync(Array.Empty<byte>(), a.LocalEndPoint!)).Status
                == SendStatus.Unavailable,
            "stopped endpoint"
        );
        await receiver.StartAsync();
        await PacketAsync(
            b.SendAsync(new byte[] { 9 }, receiver.LocalEndPoint!),
            b,
            new byte[] { 9 }
        );
        receiver.Dispose();
        await Task.WhenAll(receiver.StopAsync(), a.StopAsync(), b.StopAsync());
        Check(
            receiver.State == ConnectionState.Disposed && receiver.LocalEndPoint == null,
            "udp dispose"
        );
    }
    #endregion
}
