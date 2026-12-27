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
}
