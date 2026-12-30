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
        Console.WriteLine("S08 statistics");
        CheckStatistics();
        Console.WriteLine("P5 shutdown");
        await CheckShutdownAsync();
        await CheckDesktopAsync();
        Console.WriteLine("P4 frames");
        CheckDecoders();
        await CheckFramingAsync();
        Console.WriteLine("S01 frame deadlines");
        await CheckFrameDeadlinesAsync();
        var local = new TcpListener(IPAddress.Loopback, 0);
        local.Start();
        try
        {
            await CheckFrameReconnectAsync(local);
            Console.WriteLine("S02 bounded events");
            await CheckEventRoutingAsync(local);
            await CheckEventLimitsAsync(local);
            await CheckEventReconnectAsync(local);
            await CheckServerEventsAsync();
            Console.WriteLine("P4 requests");
            await CheckRequestsAsync(local);
            Console.WriteLine("S03 request isolation");
            await CheckIsolationAsync(local);
            await CheckIsolationLimitsAsync(local);
            Console.WriteLine("P4 reconnect");
            await CheckRecoveryAsync(local);
            Console.WriteLine("P4 heartbeat");
            await CheckHeartbeatAsync(local);
            Console.WriteLine("S07 correlated heartbeat");
            await CheckProbeRoundsAsync(local);
            await CheckProbeShutdownAsync(local);
            await CheckProbeQueueAsync(local);
            await CheckProbeWriteFailureAsync();
        }
        finally
        {
            local.Stop();
        }
        Console.WriteLine("S04 server idle");
        await CheckIdleAsync();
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
        Console.WriteLine("S05 send budget");
        await CheckBudgetAsync();
        await CheckServerBudgetAsync();
        Console.WriteLine("Connect");
        await CheckConnectAsync();
        Console.WriteLine("Localhost");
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
            var traffic = new Traffic();
            var queue = new SendQueue(
                socket,
                new QueueOptions(2, mode, TimeSpan.FromMilliseconds(500), 5),
                _ => { },
                traffic: traffic
            );
            using var cancel = new CancellationTokenSource();
            var first = traffic.Track(queue.Submit(input, 0, 4, cancel.Token));
            Check(
                await first.Admission == SendStatus.Queued && !first.Completion.IsCompleted,
                "admission"
            );
            using var waiting = new CancellationTokenSource();
            var second = traffic.Track(queue.Submit(input, 0, 2, waiting.Token));
            if (mode == QueueFullMode.Reject)
                Check((await second.Completion).Status == SendStatus.QueueFull, "byte limit");
            else
            {
                Check(!second.Admission.IsCompleted, "waiting");
                Check(
                    (await traffic.Track(queue.Submit(input, 0, 4, default)).Completion).Status
                        == SendStatus.QueueFull,
                    "wait budget"
                );
                waiting.Cancel();
                Check((await second.Completion).Status == SendStatus.Canceled, "wait cancel");
            }
            var third = traffic.Track(queue.Submit(input, 0, 2, default));
            cancel.Cancel();
            Check((await first.Completion).Status == SendStatus.Canceled, "queue cancel");
            if (mode == QueueFullMode.Wait)
            {
                Check(await third.Admission == SendStatus.Queued, "promotion");
                Check((await third.Completion).Status == SendStatus.TimedOut, "timeout");
            }
            var a = traffic.Track(queue.Submit(input, 0, 1, default));
            var b = traffic.Track(queue.Submit(input, 0, 1, default));
            var c = traffic.Track(queue.Submit(input, 0, 1, default));
            Check(
                mode == QueueFullMode.Wait
                    ? !c.Admission.IsCompleted
                    : await c.Admission == SendStatus.QueueFull,
                "message limit"
            );
            Check(
                traffic.Snapshot.SendQueueLength == (mode == QueueFullMode.Wait ? 3 : 2),
                "send depth"
            );
            queue.Close();
            await queue.RunAsync();
            Check(
                traffic.Snapshot is { SendQueueLength: 0, SendQueueBytes: 0, SendBufferBytes: 0 },
                "send drained"
            );
            Check(
                (await a.Completion).Status == SendStatus.Unavailable
                    && (await b.Completion).Status == SendStatus.Unavailable,
                "drain"
            );
            if (mode == QueueFullMode.Wait)
                Check((await c.Completion).Status == SendStatus.Unavailable, "waiting drain");
            var drained = traffic.Snapshot;
            Check(
                drained.DiscardedSends == (mode == QueueFullMode.Wait ? 3 : 2)
                    && drained.PeakSendQueueLength == drained.DiscardedSends
                    && drained.PeakSendQueueBytes == (mode == QueueFullMode.Wait ? 6 : 4)
                    && drained.TimedOutSends == (mode == QueueFullMode.Wait ? 1 : 0)
                    && drained.CanceledSends == (mode == QueueFullMode.Wait ? 2 : 1)
                    && drained.RejectedSends == (mode == QueueFullMode.Wait ? 1 : 3),
                "queue outcomes"
            );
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
            Check(
                client.Statistics
                    is {
                        SendQueueBytes: 0,
                        SendBufferBytes: 0,
                        PeakSendBufferBytes: 12 * 1024 * 1024 + 1
                    },
                "interrupted bytes"
            );
            var interrupted = client.Statistics;
            Check(
                interrupted.SendFailures == 1
                    && interrupted.CanceledSends == (reason == SendStatus.Canceled ? 1 : 0)
                    && interrupted.TimedOutSends
                        == (
                            (reason == SendStatus.TimedOut ? 1 : 0)
                            + (queued.Status == SendStatus.TimedOut ? 1 : 0)
                        ),
                "in-flight outcomes"
            );
        }
    }
    #endregion


    #region 发送预算
    /// <summary>
    /// 暂停消费以固定候位顺序，验证复制异常、取消、期限和写入故障的回收
    /// </summary>
    /// <returns>全部队列退出的任务</returns>
    private static async Task CheckBudgetAsync()
    {
        var ep = new IPEndPoint(IPAddress.Loopback, 0);
        Check(new TcpServerOptions(ep).MaxTotalSendBytes == 0, "budget disabled");
        foreach (long invalid in new[] { long.MinValue, -1L, 1L })
        {
            try
            {
                _ = new TcpServerOptions(ep) { MaxTotalSendBytes = invalid };
                throw new Exception("invalid budget");
            }
            catch (ArgumentOutOfRangeException) { }
        }
        var large = new TcpServerOptions(
            ep,
            new QueueOptions(int.MaxValue, maxQueuedBytes: int.MaxValue)
        )
        {
            MaxTotalSendBytes = long.MaxValue,
        };
        var root = new Traffic(limit: large.MaxTotalSendBytes, multiple: true);
        var child = new Traffic(root);
        Check(
            child.Reserve(int.MaxValue) == null
                && child.Reserve(int.MaxValue) == null
                && root.Snapshot.SendBufferBytes == 2L * int.MaxValue,
            "wide counters"
        );
        child.Release(int.MaxValue);
        child.Release(int.MaxValue);
        Check(root.Snapshot.SendBufferBytes == 0, "wide release");

        using var socket = new Socket(
            AddressFamily.InterNetwork,
            SocketType.Stream,
            ProtocolType.Tcp
        );
        var traffic = new Traffic(limit: 9);
        var queue = new SendQueue(
            socket,
            new QueueOptions(3, QueueFullMode.Wait, maxQueuedBytes: 5),
            traffic.Sent,
            traffic: traffic
        );
        var data = new byte[5];
        try
        {
            queue.Submit(data, 1, 5, default);
            throw new Exception("copy failure");
        }
        catch (ArgumentException) { }
        Check(traffic.Snapshot.SendBufferBytes == 0, "copy rollback");
        using var cancel = new CancellationTokenSource();
        var first = queue.Submit(data, 0, 4, cancel.Token);
        var big = queue.Submit(data, 0, 3, default);
        var small = queue.Submit(data, 0, 1, default);
        Check(!small.Admission.IsCompleted && !big.Admission.IsCompleted, "no bypass");
        Check(traffic.Snapshot is { SendQueueBytes: 8, SendBufferBytes: 8 }, "waiting charged");
        cancel.Cancel();
        Check(
            (await first.Completion).Status == SendStatus.Canceled
                && await big.Admission == SendStatus.Queued
                && await small.Admission == SendStatus.Queued
                && traffic.Snapshot.SendBufferBytes == 4,
            "promotion charged once"
        );
        queue.Close();
        await queue.RunAsync();
        Check(traffic.Snapshot.SendBufferBytes == 0, "promotion drained");

        foreach (var mode in new[] { QueueFullMode.Wait, QueueFullMode.Reject })
        {
            var tight = new Traffic(limit: 2, multiple: true);
            var queues = Enumerable
                .Range(0, 3)
                .Select(_ => new SendQueue(
                    new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp),
                    new QueueOptions(fullMode: mode),
                    _ => { },
                    traffic: new Traffic(tight)
                ))
                .ToArray();
            var held = queues.Select(q => q.Submit(data, 0, 1, default)).ToArray();
            Check(
                held[2].Completion.IsCompleted
                    && (await held[2].Completion).Status == SendStatus.QueueFull
                    && tight.Snapshot is { SendBufferBytes: 2, SendBudgetRejections: 1 },
                "no global waiting"
            );
            foreach (var q in queues)
            {
                q.Close();
                await q.RunAsync();
            }
            Check(tight.Snapshot.SendBufferBytes == 0, "tight budget drained");
            var total = new Traffic(limit: 32 * 128);
            await Task.WhenAll(
                Enumerable
                    .Range(0, 32)
                    .Select(async i =>
                    {
                        using var peer = new Socket(
                            AddressFamily.InterNetwork,
                            SocketType.Stream,
                            ProtocolType.Tcp
                        );
                        var local = new Traffic(total);
                        var sends = new SendQueue(
                            peer,
                            new QueueOptions(128, mode, TimeSpan.FromMilliseconds(500)),
                            local.Sent,
                            traffic: local
                        );
                        using var stop = new CancellationTokenSource();
                        var batch = Enumerable
                            .Range(0, 128)
                            .Select(_ => sends.Submit(data, 0, 1, stop.Token).Completion)
                            .ToArray();
                        Check(local.Snapshot.SendQueueLength == batch.Length, "batch admitted");
                        if (i == 0)
                            stop.Cancel();
                        if (i >= 2)
                        {
                            try
                            {
                                await sends.RunAsync();
                                throw new Exception("unconnected write");
                            }
                            catch (CommunicationException) { }
                        }
                        var results = await Task.WhenAll(batch);
                        if (i < 2)
                        {
                            Check(
                                results.All(r =>
                                    r.Status == (i == 0 ? SendStatus.Canceled : SendStatus.TimedOut)
                                ),
                                "batch interrupted"
                            );
                            sends.Close();
                            await sends.RunAsync();
                        }
                        else
                            Check(
                                results[0].Status is SendStatus.Unknown or SendStatus.Failed,
                                "write failed"
                            );
                        Check(
                            local.Snapshot is { SendBufferBytes: 0, SendQueueBytes: 0 },
                            "batch released"
                        );
                    })
            );
            Check(
                total.Snapshot.SendBufferBytes == 0
                    && total.Snapshot.PeakSendBufferBytes <= 32 * 128,
                "batch total"
            );
        }
    }

    /// <summary>
    /// 两个停读端占满全局额度，断开后验证第三个连接可复用额度
    /// </summary>
    /// <returns>停止、重启及释放验证任务</returns>
    private static async Task CheckServerBudgetAsync()
    {
        const int block = 12 * 1024 * 1024;
        using var server = new TcpSocketServer(
            new TcpServerOptions(
                new IPEndPoint(IPAddress.Loopback, 0),
                new QueueOptions(
                    fullMode: QueueFullMode.Wait,
                    sendTimeout: TimeSpan.FromSeconds(15)
                )
            )
            {
                MaxTotalSendBytes = 2L * block,
            }
        );
        var payload = new byte[block];
        for (int cycle = 0; cycle < 2; cycle++)
        {
            await server.StartAsync();
            Check(server.Statistics.SendBufferBytes == 0, "fresh start");
            using var a = new TcpClient { ReceiveBufferSize = 1024 };
            using var b = new TcpClient { ReceiveBufferSize = 1024 };
            using var c = new TcpClient();
            await a.ConnectAsync(IPAddress.Loopback, server.LocalEndPoint!.Port);
            await b.ConnectAsync(IPAddress.Loopback, server.LocalEndPoint.Port);
            await UntilAsync(() => server.SessionCount == 2, "budget peers");
            var broadcast = server.BroadcastAsync(payload);
            await UntilAsync(
                () => server.Sessions.All(s => s.Statistics.BytesSent > 0),
                "two active writes"
            );
            Check(
                server.Statistics
                    is {
                        SendQueueBytes: 0,
                        SendBufferBytes: 2L * block,
                        PeakSendBufferBytes: 2L * block
                    },
                "broadcast copies"
            );
            var slow = server.Sessions.First();
            var share = await slow.SendAsync(new byte[1]);
            Check(
                share.Status == SendStatus.QueueFull
                    && share.Error?.Message.Contains("会话") == true,
                "slow share"
            );
            await c.ConnectAsync(IPAddress.Loopback, server.LocalEndPoint.Port);
            await UntilAsync(() => server.SessionCount == 3, "third peer");
            var third = server.Sessions.Single(s => s.Statistics.BytesSent == 0);
            var denied = await server.SendAsync(third.Info.Id, new byte[1]);
            Check(
                denied.Status == SendStatus.QueueFull
                    && denied.BytesSent == 0
                    && denied.Error?.Message.Contains("全局") == true,
                "global denied"
            );
            try
            {
                await ((TcpSession)third).RequestAsync(
                    new byte[] { 1 },
                    _ => true,
                    TimeSpan.FromSeconds(2)
                );
                throw new Exception("request should fail admission");
            }
            catch (CommunicationException ex)
                when (ex.Error == CommunicationError.Send && ex.Message.Contains("全局")) { }
            await server.DisconnectAsync(slow.Info.Id);
            Check(server.Statistics.SendBufferBytes == block, "disconnect frees share");
            Check(
                (await third.SendAsync(new byte[] { 42 })).Status == SendStatus.Sent
                    && (await ReadAsync(c.GetStream(), 1))[0] == 42,
                "reused share"
            );
            if (cycle == 1)
                server.Dispose();
            await server.StopAsync();
            Check(
                (await broadcast).Values.All(r => r.Status == SendStatus.Unknown),
                "broadcast interruption"
            );
            Check(
                server.Statistics is { SendQueueBytes: 0, SendBufferBytes: 0, SendQueueLength: 0 }
                    && server.Statistics.SendBudgetRejections == 3 * (cycle + 1),
                "server drained"
            );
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
            Console.WriteLine($"Connect {action}");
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
    /// 并发采样会话汇总，核验请求守恒、均值、峰值和累计字节饱和边界
    /// </summary>
    private static void CheckStatistics()
    {
        var total = new Traffic();
        var before = total.Snapshot;
        Parallel.For(
            0,
            4,
            i =>
            {
                var session = new Traffic(total);
                for (int n = 0; n < 5000; n++)
                {
                    session.BeginRequest();
                    session.Received(3);
                    session.Sent(2);
                    session.ReceiveQueueLength();
                    session.DataEvents(pending: 1);
                    if (n % 8 == 0)
                    {
                        var view = total.Snapshot;
                        Check(
                            view.Requests == view.SuccessfulRequests + view.PendingRequests
                                && view.PeakReceiveQueueLength >= view.ReceiveQueueLength
                                && view.PeakPendingDataEvents >= view.PendingDataEvents,
                            "snapshot invariants"
                        );
                    }
                    session.ReceiveQueueLength(-1);
                    session.DataEvents(pending: -1);
                    session.EndRequest(
                        Traffic.RequestOutcome.Success,
                        TimeSpan.FromMilliseconds(i + 1)
                    );
                }
            }
        );
        var after = total.Snapshot;
        Check(
            before.Requests == 0
                && after
                    is {
                        Requests: 20000,
                        SuccessfulRequests: 20000,
                        PendingRequests: 0,
                        BytesReceived: 60000,
                        BytesSent: 40000,
                        ReceiveQueueLength: 0,
                        PendingDataEvents: 0
                    }
                && Math.Abs(after.AverageResponseTime.Ticks - 25000) <= 1
                && after.MaxResponseTime == TimeSpan.FromMilliseconds(4),
            "aggregate samples"
        );
        foreach (var name in new[] { "_sent", "_received", "_rejected" })
        {
            typeof(Traffic)
                .GetField(
                    name,
                    System.Reflection.BindingFlags.NonPublic
                        | System.Reflection.BindingFlags.Instance
                )!
                .SetValue(total, long.MaxValue - 1);
        }
        total.Sent(5);
        total.Received(3);
        for (int i = 0; i < 2; i++)
            total.Track(SendOperation.Rejected(SendStatus.QueueFull));
        Check(
            total.Snapshot
                is {
                    BytesSent: long.MaxValue,
                    BytesReceived: long.MaxValue,
                    RejectedSends: long.MaxValue
                },
            "saturating counters"
        );
    }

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


    #region 桌面示例验收
    /// <summary>
    /// 验证两个桌面框架共用的发送、日志限流和连接清理
    /// </summary>
    /// <returns>从本机对端验证实际线上字节与显示结果的任务</returns>
    private static async Task CheckDesktopAsync()
    {
        var session = new SocketSamples.ConsoleSession();
        for (int i = 0; i < 300; i++)
            session.Log($"line {i}");
        var batch = session.Drain();
        Check(
            batch.Contains("跳过 44") && batch.Contains("line 107") && !batch.Contains("line 108"),
            "display overflow"
        );
        session.Clear();
        Check(session.Drain().Length == 0, "clear");
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        try
        {
            foreach (bool line in new[] { true, false })
            {
                await session.ConnectAsync(
                    "127.0.0.1",
                    ((IPEndPoint)listener.LocalEndpoint).Port.ToString(),
                    true,
                    line
                );
                using var peer = await listener.AcceptTcpClientAsync();
                await session.SendAsync("A", false);
                await session.SendAsync("00 FF", true);
                byte[] expected = line
                    ? new byte[] { 65, 10, 0, 255, 10 }
                    : new byte[] { 65, 0, 255 };
                Check(
                    (await ReadAsync(peer.GetStream(), expected.Length)).SequenceEqual(expected),
                    "sample wire"
                );
                await peer.GetStream().WriteAsync(new byte[] { 66, 10 }, 0, 2);
                await UntilAsync(() => session.Drain().Contains("RX B"), "sample receive");
                await session.StopAsync();
                Check(session.Status == "未连接", "sample stop");
            }
        }
        finally
        {
            listener.Stop();
            await session.StopAsync();
        }
    }
    #endregion

    #region 服务端验收
    /// <summary>
    /// 校验双向正常下线、快照隔离与关闭中的串行请求
    /// </summary>
    /// <returns>完成全部代次与退出断言的任务</returns>
    private static async Task CheckShutdownAsync()
    {
        using var server = new TcpSocketServer(
            new TcpServerOptions(
                new IPEndPoint(IPAddress.Loopback, 0),
                decoderFactory: () => new FixedLengthFrameDecoder(1)
            )
        );
        int errors = 0;
        server.Diagnostic += (_, _) => Interlocked.Increment(ref errors);
        int events = 0;
        server.DataReceived += (_, e) =>
        {
            var ep = e.RemoteEndPoint;
            Check(ep.Port != 0 && e.Data[0] == 42, "snapshot isolation");
            ep.Port = 0;
            e.Data[0] = 0;
            Interlocked.Increment(ref events);
        };
        await server.StartAsync();
        using var client = new TcpSocketClient(
            new TcpClientOptions(server.LocalEndPoint!)
            {
                Heartbeat = new HeartbeatOptions(
                    new byte[] { 99 },
                    _ => false,
                    TimeSpan.FromSeconds(30),
                    TimeSpan.FromSeconds(3)
                ),
            }
        );
        client.Diagnostic += (_, _) => Interlocked.Increment(ref errors);
        for (int i = 0; i < 12; i++)
        {
            await client.ConnectAsync();
            await client.SendAsync(new byte[] { 42, 42 });
            await UntilAsync(() => events == 2 * (i + 1), "two frames");
            if (i % 2 == 0)
                await server.DisconnectAllAsync();
            else
                await client.DisconnectAsync();
            await UntilAsync(
                () => server.SessionCount == 0 && client.State == ConnectionState.Disconnected,
                "clean shutdown"
            );
        }
        await client.ConnectAsync();
        var requests = Enumerable
            .Range(0, 32)
            .Select(_ => client.RequestAsync(new byte[] { 42 }, _ => true, TimeSpan.FromSeconds(5)))
            .ToArray();
        await UntilAsync(() => events == 25, "first request");
        client.Dispose();
        await client.StopAsync();
        foreach (var task in requests)
        {
            try
            {
                await task;
                throw new Exception("request survived shutdown");
            }
            catch (CommunicationException) { }
        }
        await server.StopAsync();
        Check(errors == 0 && events == 25, "no reset or replay");
    }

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
        Check(
            server.Statistics
                is {
                    BytesReceived: 262144,
                    BytesSent: 262144,
                    ClientCount: 2,
                    FirstConnectedAt: not null,
                    LastConnectedAt: not null,
                    LastReceivedAt: not null,
                    LastSentAt: not null
                }
                && first.Statistics.FirstConnectedAt == first.Info.ConnectedAt,
            "server totals"
        );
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


    #region 服务端空闲回收
    /// <summary>
    /// 验证禁用、极值、接收续期和双向续期
    /// </summary>
    /// <returns>空闲策略验证任务</returns>
    private static async Task CheckIdleAsync()
    {
        var address = new IPEndPoint(IPAddress.Loopback, 0);
        foreach (
            var invalid in new[] { TimeSpan.MinValue, TimeSpan.Zero, TimeSpan.FromTicks(9999) }
        )
        {
            try
            {
                _ = new TcpServerOptions(address) { SessionIdleTimeout = invalid };
                Check(false, "invalid idle timeout");
            }
            catch (ArgumentOutOfRangeException) { }
        }
        try
        {
            _ = new TcpServerOptions(address) { SessionIdleMode = (SessionIdleMode)99 };
            Check(false, "invalid idle mode");
        }
        catch (ArgumentOutOfRangeException) { }

        foreach (
            var timeout in new TimeSpan?[] { null, TimeSpan.MaxValue, TimeSpan.FromMilliseconds(1) }
        )
        {
            using var server = new TcpSocketServer(
                timeout == null
                    ? new TcpServerOptions(address)
                    : new TcpServerOptions(address) { SessionIdleTimeout = timeout }
            );
            int closed = 0;
            server.SessionClosed += (_, _) => Interlocked.Increment(ref closed);
            await server.StartAsync();
            using var peer = new TcpClient();
            await peer.ConnectAsync(IPAddress.Loopback, server.LocalEndPoint!.Port);
            if (timeout == TimeSpan.FromMilliseconds(1))
                await UntilAsync(() => Volatile.Read(ref closed) == 1, "minimum timeout");
            else
            {
                await UntilAsync(() => server.SessionCount == 1, "idle accepted");
                await Task.Delay(timeout == null ? 1200 : 1100);
                Check(
                    server.SessionCount == 1 && server.IdleScan.IsCompleted == (timeout == null),
                    "disabled or long idle"
                );
            }
            await server.StopAsync();
            Check(server.IdleScan.IsCompleted && closed == 1, "stop scan");
        }

        foreach (var mode in new[] { SessionIdleMode.ReceiveOnly, SessionIdleMode.Bidirectional })
        {
            using var server = new TcpSocketServer(
                new TcpServerOptions(address)
                {
                    SessionIdleTimeout = TimeSpan.FromMilliseconds(350),
                    SessionIdleMode = mode,
                }
            );
            await server.StartAsync();
            using var peer = new TcpClient();
            await peer.ConnectAsync(IPAddress.Loopback, server.LocalEndPoint!.Port);
            await UntilAsync(() => server.SessionCount == 1, "push accepted");
            var session = server.Sessions.Single();
            var activity = session.Info.Activity!;
            for (int i = 0; i < 10 && server.SessionCount != 0; i++)
            {
                var sent = await session.SendAsync(new byte[] { 1 });
                if (mode == SessionIdleMode.Bidirectional)
                    Check(sent.Status == SendStatus.Sent, "bidirectional push");
                await Task.Delay(80);
            }
            Check(
                activity.LastSentAt?.Offset == TimeSpan.Zero
                    && activity.LastReceivedAt == null
                    && activity.LastBusinessActivityAt == null,
                "push is not inbound activity"
            );
            Check(
                server.SessionCount == (mode == SessionIdleMode.ReceiveOnly ? 0 : 1),
                "push policy"
            );
            await UntilAsync(() => server.SessionCount == 0, "push ended");
            await server.StopAsync();
        }

        await CheckIdleCapacityAsync();
        await CheckIdleCleanupAsync();
        await CheckIdleRacesAsync();
    }

    /// <summary>
    /// 在满载时交错发送半帧和完整帧，只清除沉默会话并复用名额
    /// </summary>
    /// <returns>容量及临界活动验证任务</returns>
    private static async Task CheckIdleCapacityAsync()
    {
        var timeout = TimeSpan.FromMilliseconds(600);
        using var server = new TcpSocketServer(
            new TcpServerOptions(
                new IPEndPoint(IPAddress.Loopback, 0),
                maxSessions: 2,
                decoderFactory: () => new FixedLengthFrameDecoder(2)
            )
            {
                SessionIdleTimeout = timeout,
            }
        );
        var diagnostics = new System.Collections.Concurrent.ConcurrentQueue<Guid?>();
        var closed = new System.Collections.Concurrent.ConcurrentQueue<Guid>();
        int rejected = 0;
        server.Diagnostic += (_, e) =>
        {
            if (e.Error.Error == CommunicationError.SessionIdleTimeout)
                diagnostics.Enqueue(e.SessionId);
            if (e.Error.Error == CommunicationError.Accept)
                Interlocked.Increment(ref rejected);
        };
        server.SessionClosed += (_, e) => closed.Enqueue(e.Session.Info.Id);
        await server.StartAsync();
        int port = server.LocalEndPoint!.Port;
        using var live = new TcpClient();
        using var idle = new TcpClient();
        using var excess = new TcpClient();
        await live.ConnectAsync(IPAddress.Loopback, port);
        await UntilAsync(() => server.SessionCount == 1, "live accepted");
        var session = (TcpSession)server.Sessions.Single();
        var activity = session.Info.Activity!;
        Check(
            session.Info.ConnectedAt.Offset == TimeSpan.Zero && activity.LastReceivedAt == null,
            "connect UTC"
        );
        await idle.ConnectAsync(IPAddress.Loopback, port);
        await UntilAsync(() => server.SessionCount == 2, "full");
        var silent = (TcpSession)server.Sessions.Single(s => s != session);
        await excess.ConnectAsync(IPAddress.Loopback, port);
        await UntilAsync(() => Volatile.Read(ref rejected) == 1, "max sessions");
        var waiting = silent.RequestAsync(new byte[] { 1 }, _ => false, TimeSpan.FromSeconds(10));
        await Task.Delay(450);
        var beforeRead = System.Diagnostics.Stopwatch.GetTimestamp();
        await live.GetStream().WriteAsync(new byte[] { 1 }, 0, 1);
        await UntilAsync(() => activity.LastReceivedAt != null, "partial receive");
        Check(
            activity.LastBusinessActivityAt == null
                && activity.LastReceivedAt?.Offset == TimeSpan.Zero,
            "partial only"
        );
        // 模拟扫描选中旧连接后、实际清理前读到新字节。
        session.ExpireIfIdle(beforeRead, TimeSpan.FromMilliseconds(1));
        for (int i = 0; i < 6; i++)
        {
            await Task.Delay(120);
            await live.GetStream().WriteAsync(new byte[] { 2, 3 }, 0, 2);
        }
        await UntilAsync(() => session.Statistics.BytesReceived == 13, "periodic receive");
        Check(
            activity.LastBusinessActivityAt?.Offset == TimeSpan.Zero
                && server.Sessions.Single() == session,
            "active survived"
        );
        try
        {
            await waiting;
            Check(false, "pending request survived");
        }
        catch (CommunicationException) { }
        await silent.StopAsync();
        Check(
            diagnostics.Single() == silent.Info.Id && closed.Single() == silent.Info.Id,
            "idle identity"
        );
        using var replacement = new TcpClient();
        await replacement.ConnectAsync(IPAddress.Loopback, port);
        await UntilAsync(() => server.SessionCount == 2, "capacity recovered");
        await server.StopAsync();
        Check(
            closed.Count == 3 && closed.Distinct().Count() == 3 && diagnostics.Count == 1,
            "unique close"
        );
    }

    /// <summary>
    /// 阻塞异步订阅者并制造在途写入，验证关闭不等待回调且排队发送全部结束
    /// </summary>
    /// <returns>收发资源回收任务</returns>
    private static async Task CheckIdleCleanupAsync()
    {
        using var server = new TcpSocketServer(
            new TcpServerOptions(new IPEndPoint(IPAddress.Loopback, 0))
            {
                SessionIdleTimeout = TimeSpan.FromMilliseconds(450),
                Messages = new MessageOptions { DataEvents = new DataEventOptions(4, 4) },
            }
        );
        using var release = new ManualResetEventSlim();
        int blocked = 0,
            closed = 0;
        server.DataReceived += (_, _) =>
        {
            Interlocked.Increment(ref blocked);
            release.Wait(5000);
        };
        server.SessionClosed += (_, _) => Interlocked.Increment(ref closed);
        await server.StartAsync();
        using var peer = new TcpClient { ReceiveBufferSize = 1024 };
        try
        {
            await peer.ConnectAsync(IPAddress.Loopback, server.LocalEndPoint!.Port);
            await peer.GetStream().WriteAsync(new byte[] { 1 }, 0, 1);
            await UntilAsync(() => Volatile.Read(ref blocked) == 1, "idle callback blocked");
            var session = server.Sessions.Single();
            var writing = session.SendAsync(new byte[8 * 1024 * 1024]);
            var queued = session.SendAsync(new byte[1]);
            await UntilAsync(() => Volatile.Read(ref closed) == 1, "idle during callback");
            Check(
                (await writing).Status == SendStatus.Unknown
                    && (await queued).Status == SendStatus.Unavailable
                    && session.Info.Activity!.LastSentAt == null,
                "partial write does not refresh"
            );
            Check(
                server.SessionCount == 0
                    && server.Statistics.SendQueueLength == 0
                    && server.Statistics.DataEventWorkers > 0,
                "idle drain"
            );
        }
        finally
        {
            release.Set();
            await server.StopAsync();
        }
        await UntilAsync(() => server.Statistics.DataEventWorkers == 0, "idle event worker exit");
    }

    /// <summary>
    /// 多轮批量超时后并发断开、停止和释放，核对扫描、会话终态和进程句柄趋势
    /// </summary>
    /// <returns>批量生命周期验证任务</returns>
    private static async Task CheckIdleRacesAsync()
    {
        const int size = 24;
        using var process = System.Diagnostics.Process.GetCurrentProcess();
        using var server = new TcpSocketServer(
            new TcpServerOptions(new IPEndPoint(IPAddress.Loopback, 0))
            {
                SessionIdleTimeout = TimeSpan.FromMilliseconds(250),
            }
        );
        var closed = new System.Collections.Concurrent.ConcurrentQueue<Guid>();
        server.SessionClosed += (_, e) => closed.Enqueue(e.Session.Info.Id);
        var handles = new int[6];
        var threads = new int[6];
        for (int round = 0; round < handles.Length; round++)
        {
            await server.StartAsync();
            var peers = Enumerable.Range(0, size).Select(_ => new TcpClient()).ToArray();
            try
            {
                int port = server.LocalEndPoint!.Port;
                await Task.WhenAll(peers.Select(p => p.ConnectAsync(IPAddress.Loopback, port)));
                await UntilAsync(() => server.SessionCount == size, "idle batch accepted");
                var sessions = server.Sessions;
                var scan = server.IdleScan;
                Check(!scan.IsCompleted, "scan running");
                if (round % 2 == 0)
                    await UntilAsync(() => server.SessionCount == 0, "idle batch expired");
                else
                {
                    await Task.Delay(245);
                    var disconnect = Task.Run(() =>
                        Task.WhenAll(sessions.Select(s => s.StopAsync()))
                    );
                    var stop = Task.Run(() => server.StopAsync());
                    if (round == handles.Length - 1)
                        server.Dispose();
                    await Task.WhenAll(disconnect, stop);
                }
                await server.StopAsync();
                Check(
                    scan.IsCompleted
                        && server.SessionCount == 0
                        && sessions.All(s =>
                            s.StopAsync().IsCompleted && s.State == ConnectionState.Stopped
                        )
                        && closed.Count == size * (round + 1)
                        && closed.Distinct().Count() == closed.Count,
                    "idle batch tasks and close count"
                );
                foreach (var peer in peers)
                    Check(
                        await peer.GetStream().ReadAsync(new byte[1], 0, 1) == 0,
                        "idle socket EOF"
                    );
            }
            finally
            {
                foreach (var peer in peers)
                    peer.Dispose();
            }
            // 首两轮分别预热超时和并发停止，统一在终结器排空后采样进程资源。
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
            process.Refresh();
            threads[round] = process.Threads.Count;
            handles[round] = process.HandleCount;
        }
        Console.WriteLine(
            $"S04 sessions closed={closed.Count}, handles={string.Join(",", handles)}, threads={string.Join(",", threads)}"
        );
        Check(handles[handles.Length - 1] <= handles[1] + size, "idle handle growth");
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
            Check(
                sender.Statistics is { LastSentAt: not null, FirstConnectedAt: null, Requests: 0 },
                "datagram metrics"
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

    #region 分帧与编码
    /// <summary>
    /// 按随机增长的可见前缀验证结束符回退、长度计算和跨块字符
    /// </summary>
    private static void CheckDecoders()
    {
        var rng = new Random(917);
        var wire = Payload.Encode(string.Concat(Enumerable.Repeat("中aaab", 400)));
        var decoder = new DelimiterFrameDecoder(Payload.Encode("aab"));
        int offset = 0,
            end = 0,
            frames = 0;
        while (end < wire.Length)
        {
            end = Math.Min(wire.Length, end + rng.Next(1, 27));
            while (
                decoder.TryDecode(
                    new ArraySegment<byte>(wire, offset, end - offset),
                    out var used,
                    out var part
                )
            )
            {
                Check(
                    used == 7
                        && Encoding.UTF8.GetString(part.Array!, part.Offset, part.Count) == "中a",
                    "random split"
                );
                offset += used;
                frames++;
            }
        }
        Check(frames == 400 && offset == wire.Length, "sticky");
        var text = Encoding.UTF8.GetDecoder();
        Check(
            string.Concat(
                Payload.Encode("中文🌙").Select(b => Payload.DecodeBlock(text, new[] { b }))
            ) == "中文🌙",
            "UTF8 stream"
        );
        Check(Payload.ToHex(Payload.Hex(" af 00\t10 ")) == "AF 00 10", "HEX");
        foreach (string bad in new[] { "1", "0 G", "A B", "0xFF", "11G0" })
        {
            try
            {
                Payload.Hex(bad);
                throw new Exception("HEX accepted");
            }
            catch (FormatException) { }
        }
        var field = new LengthFieldFrameDecoder(1, 2, true, 1, true, 3);
        Check(
            field.TryDecode(
                new ArraySegment<byte>(new byte[] { 7, 4, 0, 6, 5, 4 }),
                out var n,
                out var frame
            )
                && n == 5
                && frame.Offset == 3
                && frame.Count == 2,
            "little endian adjustment"
        );
        Check(
            new LengthFieldFrameDecoder(0, 2).TryDecode(
                new ArraySegment<byte>(new byte[] { 0, 1, 4 }),
                out n,
                out _
            )
                && n == 3,
            "big endian"
        );
        foreach (var bytes in new[] { new byte[8], Enumerable.Repeat((byte)255, 8).ToArray() })
        {
            try
            {
                new LengthFieldFrameDecoder(0, 8, includesHeader: true).TryDecode(
                    new ArraySegment<byte>(bytes),
                    out _,
                    out _
                );
                throw new Exception("illegal length accepted");
            }
            catch (FormatException) { }
        }
        Check(
            new DelimiterFrameDecoder(new byte[] { 13 }, true).TryDecode(
                new ArraySegment<byte>(new byte[] { 13 }),
                out _,
                out frame
            )
                && frame.Count == 1,
            "keep CR"
        );
    }

    /// <summary>
    /// 验证独立解码状态、大帧、满载策略及异常尾帧
    /// </summary>
    /// <returns>全部服务端场景的完成任务</returns>
    private static async Task CheckFramingAsync()
    {
        using var server = new TcpSocketServer(
            new TcpServerOptions(
                new IPEndPoint(IPAddress.Loopback, 0),
                decoderFactory: () => new DelimiterFrameDecoder(new byte[] { 13, 10 })
            )
            {
                Messages = new MessageOptions(
                    maxFrameLength: 262144,
                    deliverEmpty: false,
                    receiveCapacity: 2,
                    receiveBytes: 20
                )
                {
                    DropOldest = true,
                },
            }
        );
        var events = new System.Collections.Concurrent.ConcurrentQueue<string>();
        int errors = 0;
        server.Diagnostic += (_, e) =>
        {
            if (e.Error.Error == CommunicationError.Decode)
                Interlocked.Increment(ref errors);
        };
        server.DataReceived += (_, e) =>
            events.Enqueue(e.Length > 20 ? e.Length.ToString() : e.GetText());
        await server.StartAsync();
        var ep = server.LocalEndPoint!;
        using var a = new TcpClient();
        using var b = new TcpClient();
        await a.ConnectAsync(ep.Address, ep.Port);
        await UntilAsync(() => server.SessionCount == 1, "first");
        var session = (TcpSession)server.Sessions.Single();
        await b.ConnectAsync(ep.Address, ep.Port);
        var first = a.GetStream();
        var second = b.GetStream();
        var data = Payload.Encode("甲\r\n");
        await first.WriteAsync(data, 0, 1);
        await UntilAsync(() => session.Statistics.BytesReceived == 1, "fragment");
        await second.WriteAsync(Payload.Encode("乙\r\n"), 0, 5);
        await UntilAsync(() => events.Count == 1, "second");
        await first.WriteAsync(data, 1, 3);
        await UntilAsync(() => session.Statistics.BytesReceived == 4, "pending CR");
        var tail = Payload.Encode("\n\r\n2\r\n3\r\n4\r\n");
        await first.WriteAsync(tail, 0, tail.Length);
        await UntilAsync(() => events.Count == 5, "framed");
        Check(
            events.SequenceEqual(new[] { "乙", "甲", "2", "3", "4" })
                && session.Inbox.Count == 2
                && session.Statistics.DroppedMessages == 2,
            "bounded order"
        );
        Check(session.Inbox.TryRead(out var item) && item!.GetText() == "3", "oldest");
        session.Inbox.Clear();
        Check(session.Inbox.Count == 0 && server.Statistics.ClientCount == 2, "clear");
        var query = session.RequestAsync(
            new byte[] { 55 },
            x => x.GetText() == "ok",
            TimeSpan.FromSeconds(2)
        );
        Check((await ReadAsync(first, 1))[0] == 55, "server request");
        await first.WriteAsync(Payload.Encode("ok\r\n"), 0, 4);
        Check((await query).GetText() == "ok" && events.Count == 5, "server response");
        var large = Payload.Encode(new string('x', 262142) + "\r\n");
        await first.WriteAsync(large, 0, large.Length);
        await UntilAsync(() => events.Contains("262142"), "large");
        // 每轮结束前一帧并留下下一帧的半个结束符，覆盖缩容时的尾帧迁移。
        a.NoDelay = true;
        int before = events.Count;
        DataReceivedEventArgs? held = null;
        void Keep(object? sender, DataReceivedEventArgs e) => held = e;
        server.DataReceived += Keep;
        var fragment = Payload.Encode("a\r\nb\r");
        await first.WriteAsync(fragment, 0, fragment.Length);
        await UntilAsync(() => Volatile.Read(ref held) != null, "snapshot");
        server.DataReceived -= Keep;
        var next = Payload.Encode("\nb\r");
        for (int i = 0; i < 70; i++)
        {
            await first.WriteAsync(next, 0, next.Length);
            await UntilAsync(() => events.Count == before + i + 2, "small frames");
        }
        await first.WriteAsync(new byte[] { 10 }, 0, 1);
        await UntilAsync(() => events.Count == before + 72, "last fragment");
        Check(
            held!.GetText() == "a" && events.Skip(before + 1).All(x => x == "b"),
            "retained frame"
        );
        await first.WriteAsync(large, 0, large.Length);
        await UntilAsync(() => events.Count == before + 73, "regrow");
        Check(events.Last() == "262142", "large after small frames");
        await first.WriteAsync(new byte[262144], 0, 262144);
        await UntilAsync(() => Volatile.Read(ref errors) == 1, "oversize");
        await second.WriteAsync(new byte[] { 13 }, 0, 1);
        b.Client.Shutdown(SocketShutdown.Send);
        await UntilAsync(() => Volatile.Read(ref errors) == 2, "trailing");
        await server.StopAsync();
        Check(
            server.Statistics.ReceiveErrors == 2 && server.Statistics.ReceiveQueueLength == 0,
            "fault stats"
        );
    }
    #endregion

    #region 半包期限
    /// <summary>
    /// 核验配置边界、完整帧、合法拆包、跨会话隔离及两种超时
    /// </summary>
    /// <returns>各协议回环检查的完成任务</returns>
    private static async Task CheckFrameDeadlinesAsync()
    {
        var defaults = new MessageOptions();
        Check(
            defaults.FrameIdleTimeout == null && defaults.FrameAssemblyTimeout == null,
            "disabled"
        );
        foreach (
            var value in new[]
            {
                TimeSpan.Zero,
                TimeSpan.FromTicks(-1),
                TimeSpan.FromTicks(9999),
                TimeSpan.FromMilliseconds(int.MaxValue) + TimeSpan.FromTicks(1),
            }
        )
        {
            foreach (bool idle in new[] { true, false })
            {
                try
                {
                    _ = idle
                        ? new MessageOptions { FrameIdleTimeout = value }
                        : new MessageOptions { FrameAssemblyTimeout = value };
                    throw new InvalidOperationException("invalid frame timeout accepted");
                }
                catch (ArgumentOutOfRangeException ex)
                {
                    Check(
                        ex.ParamName == (idle ? "FrameIdleTimeout" : "FrameAssemblyTimeout"),
                        "timeout parameter"
                    );
                }
            }
        }
        _ = new MessageOptions
        {
            FrameIdleTimeout = TimeSpan.FromMilliseconds(1),
            FrameAssemblyTimeout = TimeSpan.FromMilliseconds(int.MaxValue),
        };
        var ep = new IPEndPoint(IPAddress.Loopback, 0);
        using var server = new TcpSocketServer(
            new TcpServerOptions(
                ep,
                decoderFactory: () => new DelimiterFrameDecoder(new byte[] { 13, 10 })
            )
            {
                Messages = new MessageOptions
                {
                    FrameIdleTimeout = TimeSpan.FromMilliseconds(300),
                    FrameAssemblyTimeout = TimeSpan.FromMilliseconds(650),
                },
            }
        );
        var frames = new System.Collections.Concurrent.ConcurrentQueue<string>();
        var errors = new System.Collections.Concurrent.ConcurrentQueue<DiagnosticEventArgs>();
        server.Diagnostic += (_, e) => errors.Enqueue(e);
        server.DataReceived += (_, e) => frames.Enqueue(e.GetText());
        await server.StartAsync();
        using var a = new TcpClient();
        using var b = new TcpClient();
        await a.ConnectAsync(ep.Address, server.LocalEndPoint!.Port);
        await UntilAsync(() => server.SessionCount == 1, "idle session");
        var first = server.Sessions.Single();
        await b.ConnectAsync(ep.Address, server.LocalEndPoint.Port);
        await UntilAsync(() => server.SessionCount == 2, "second session");
        var second = server.Sessions.Single(x => x.Info.Id != first.Info.Id);
        await a.GetStream().WriteAsync(Payload.Encode("a\r"), 0, 2);
        await UntilAsync(() => first.Statistics.BytesReceived == 2, "pending delimiter");
        await a.GetStream().WriteAsync(Payload.Encode("\nb\r\nc\r"), 0, 6);
        await UntilAsync(() => errors.Count == 1, "idle tail");
        Check(
            frames.SequenceEqual(new[] { "a", "b" })
                && errors.Single().SessionId == first.Info.Id
                && errors.Single().Stage == "Framing"
                && first.Statistics
                    is {
                        FrameTimeouts: 1,
                        DecodeFailures: 0,
                        Disconnects: 1,
                        LastDisconnectReason: "FrameIdleTimeout"
                    }
                && errors.Single().Error.Error == CommunicationError.FrameIdleTimeout,
            "idle isolation"
        );
        await Task.Delay(750);
        await b.GetStream().WriteAsync(Payload.Encode("d\r\n"), 0, 3);
        await UntilAsync(() => frames.Count == 3, "idle survivor");
        for (int i = 0; i < 20 && errors.Count == 1; i++)
        {
            try
            {
                await b.GetStream().WriteAsync(new byte[] { 1 }, 0, 1);
            }
            catch (System.IO.IOException)
            {
                break;
            }
            await Task.Delay(70);
        }
        await UntilAsync(() => errors.Count == 2, "slow frame");
        Check(
            errors.Last().SessionId == second.Info.Id
                && errors.Last().Error.Error == CommunicationError.FrameAssemblyTimeout
                && second.Statistics.FrameTimeouts == 1
                && server.Statistics.FrameTimeouts == 2
                && second.Statistics.BytesReceived > 7
                && frames.Last() == "d",
            "assembly limit"
        );
        await server.StopAsync();
        await CheckFrameRacesAsync();
        await CheckFrameReleaseAsync();
    }

    /// <summary>
    /// 在期限附近提交尾段或关闭会话，只允许一次交付或一次超时
    /// </summary>
    /// <returns>各竞争场景的完成任务</returns>
    private static async Task CheckFrameRacesAsync()
    {
        for (int i = 0; i < 12; i++)
        {
            using var server = new TcpSocketServer(
                new TcpServerOptions(
                    new IPEndPoint(IPAddress.Loopback, 0),
                    decoderFactory: () => new LengthFieldFrameDecoder(0, 1)
                )
                {
                    Messages = new MessageOptions
                    {
                        FrameAssemblyTimeout = TimeSpan.FromMilliseconds(60),
                    },
                }
            );
            int frames = 0,
                errors = 0,
                unexpected = 0;
            server.DataReceived += (_, _) => Interlocked.Increment(ref frames);
            server.Diagnostic += (_, e) =>
            {
                if (e.Error.Error != CommunicationError.FrameAssemblyTimeout)
                    Interlocked.Increment(ref unexpected);
                Interlocked.Increment(ref errors);
            };
            await server.StartAsync();
            using var peer = new TcpClient();
            await peer.ConnectAsync(IPAddress.Loopback, server.LocalEndPoint!.Port);
            await UntilAsync(() => server.SessionCount == 1, "race session");
            var session = (TcpSession)server.Sessions.Single();
            await peer.GetStream().WriteAsync(new byte[] { 1 }, 0, 1);
            await UntilAsync(() => session.Statistics.BytesReceived == 1, "length header");
            await Task.Delay(45 + i / 4 * 10);
            switch (i % 4)
            {
                case 0:
                    try
                    {
                        await peer.GetStream().WriteAsync(new byte[] { 9 }, 0, 1);
                    }
                    catch (System.IO.IOException) { }
                    await UntilAsync(() => frames + errors > 0, "last byte race");
                    await Task.Delay(90);
                    Check(frames + errors == 1, "exclusive frame outcome");
                    break;
                case 1:
                    await server.DisconnectAsync(session.Info.Id);
                    break;
                case 2:
                    await server.StopAsync();
                    break;
                default:
                    session.Dispose();
                    break;
            }
            await server.StopAsync();
            Check(errors <= 1 && unexpected == 0 && (i % 4 == 0 || frames == 0), "close race");
        }
    }

    /// <summary>
    /// 重复超时并验证退出的有状态解码器可回收
    /// </summary>
    /// <returns>会话排空及弱引用检查任务</returns>
    private static async Task CheckFrameReleaseAsync()
    {
        var decoders = new System.Collections.Concurrent.ConcurrentQueue<WeakReference>();
        using var server = new TcpSocketServer(
            new TcpServerOptions(
                new IPEndPoint(IPAddress.Loopback, 0),
                decoderFactory: () =>
                {
                    var decoder = new PendingDecoder();
                    decoders.Enqueue(new WeakReference(decoder));
                    return decoder;
                }
            )
            {
                Messages = new MessageOptions { FrameIdleTimeout = TimeSpan.FromMilliseconds(20) },
            }
        );
        int expired = 0;
        server.Diagnostic += (_, e) =>
        {
            if (e.Error.Error == CommunicationError.FrameIdleTimeout)
                Interlocked.Increment(ref expired);
        };
        await server.StartAsync();
        for (int i = 1; i <= 128; i++)
        {
            using var peer = new TcpClient();
            await peer.ConnectAsync(IPAddress.Loopback, server.LocalEndPoint!.Port);
            await peer.GetStream().WriteAsync(new byte[] { 1 }, 0, 1);
            await UntilAsync(() => Volatile.Read(ref expired) == i, "repeat timeout");
        }
        await server.StopAsync();
        GC.Collect();
        GC.WaitForPendingFinalizers();
        GC.Collect();
        Check(
            server.SessionCount == 0
                && server.Statistics.ReceiveErrors == 128
                && decoders.Count == 128
                && decoders.Count(x => x.IsAlive) <= 1,
            "release decoders"
        );
    }

    /// <summary>
    /// 验证超时重连后首帧不继承旧字节，空闲时旧期限不会关闭新连接
    /// </summary>
    /// <param name="listener">独占的回环监听器</param>
    /// <returns>重连及新连接收包的完成任务</returns>
    private static async Task CheckFrameReconnectAsync(TcpListener listener)
    {
        using var client = new TcpSocketClient(
            new TcpClientOptions(
                (IPEndPoint)listener.LocalEndpoint,
                reconnect: new ReconnectOptions(1, TimeSpan.FromMilliseconds(20)),
                decoderFactory: () => new FixedLengthFrameDecoder(2)
            )
            {
                Messages = new MessageOptions(receiveCapacity: 1)
                {
                    FrameIdleTimeout = TimeSpan.FromMilliseconds(150),
                },
            }
        );
        var errors = new System.Collections.Concurrent.ConcurrentQueue<DiagnosticEventArgs>();
        client.Diagnostic += (_, e) => errors.Enqueue(e);
        await client.ConnectAsync();
        using var old = await listener.AcceptTcpClientAsync();
        var id = client.CurrentSession!.Id;
        await old.GetStream().WriteAsync(new byte[] { 1 }, 0, 1);
        await UntilAsync(() => errors.Count == 1, "client timeout");
        using var next = await listener.AcceptTcpClientAsync();
        await next.GetStream().WriteAsync(new byte[] { 2, 3 }, 0, 2);
        await UntilAsync(() => client.Inbox?.Count == 1, "fresh frame");
        await Task.Delay(350);
        Check(
            client.CurrentSession!.Id != id
                && errors.Single().SessionId == id
                && errors.Single().Stage == "Framing"
                && client.Statistics
                    is {
                        FrameTimeouts: 1,
                        DecodeFailures: 0,
                        Disconnects: 1,
                        LastDisconnectReason: "FrameIdleTimeout",
                        ReconnectSuccesses: 1
                    }
                && errors.Single().Error.Error == CommunicationError.FrameIdleTimeout
                && client.Statistics.ReceiveErrors == 1
                && client.Inbox!.TryRead(out var msg)
                && msg!.Data.SequenceEqual(new byte[] { 2, 3 }),
            "fresh generation"
        );
        await client.DisconnectAsync();
    }
    #endregion

    #region 有界数据事件
    /// <summary>
    /// 首个通知阻塞期间完成应答和多轮心跳，并核对两种投递共享帧快照
    /// </summary>
    /// <param name="listener">本机对端</param>
    /// <returns>分流与订阅隔离验收任务</returns>
    private static async Task CheckEventRoutingAsync(TcpListener listener)
    {
        using var client = new TcpSocketClient(
            new TcpClientOptions(
                (IPEndPoint)listener.LocalEndpoint,
                decoderFactory: () => new FixedLengthFrameDecoder(1)
            )
            {
                Messages = new MessageOptions(receiveCapacity: 8)
                {
                    DataEvents = new DataEventOptions(8, 8),
                    PublishResponses = true,
                },
                Heartbeat = new HeartbeatOptions(
                    new byte[] { 100 },
                    e => e.Data[0] == 101,
                    TimeSpan.FromMilliseconds(250),
                    TimeSpan.FromMilliseconds(600)
                ),
            }
        );
        using var release = new ManualResetEventSlim();
        var elapsed = new System.Diagnostics.Stopwatch();
        var seen = new System.Collections.Concurrent.ConcurrentQueue<DataReceivedEventArgs>();
        int faults = 0;
        client.Diagnostic += (_, _) => throw new Exception();
        client.Diagnostic += (_, e) =>
        {
            if (e.Error.Error == CommunicationError.Callback)
                Interlocked.Increment(ref faults);
        };
        client.DataReceived += (_, _) => throw new Exception();
        client.DataReceived += (_, e) =>
        {
            if (e.Data[0] == 1)
            {
                elapsed.Start();
                client.SendAsync(new byte[] { 9 }).GetAwaiter().GetResult();
                release.Wait(5000);
            }
            seen.Enqueue(e);
        };
        await client.ConnectAsync();
        using var peer = await listener.AcceptTcpClientAsync();
        var stream = peer.GetStream();
        try
        {
            await stream.WriteAsync(new byte[] { 1 }, 0, 1);
            Check((await ReadAsync(stream, 1))[0] == 9, "send in handler");
            var request = client.RequestAsync(
                new byte[] { 7 },
                e => e.Data[0] == 3,
                TimeSpan.FromSeconds(2)
            );
            Check((await ReadAsync(stream, 1))[0] == 7, "request wire");
            await stream.WriteAsync(new byte[] { 2, 3, 4 }, 0, 3);
            var response = await request;
            for (int i = 0; i < 6; i++)
            {
                Check((await ReadAsync(stream, 1))[0] == 100, "probe during callback");
                await stream.WriteAsync(new byte[] { 101 }, 0, 1);
            }
            await UntilAsync(() => client.Statistics.MessagesReceived == 10, "all probes");
            Check(
                elapsed.ElapsedMilliseconds >= 1000
                    && seen.IsEmpty
                    && client.Statistics.PendingDataEvents == 3
                    && client.Inbox!.Count == 4,
                "independent inbox"
            );
            release.Set();
            await UntilAsync(() => seen.Count == 4, "ordered events");
            int index = 0;
            foreach (var item in seen)
            {
                Check(
                    item.Data[0] == ++index
                        && client.Inbox!.TryRead(out var queued)
                        && ReferenceEquals(item, queued),
                    "single snapshot"
                );
                if (index == 3)
                    Check(ReferenceEquals(item, response), "shared response");
            }
            Check(
                faults == 4
                    && client.Statistics
                        is { CallbackErrors: 8, SlowCallbacks: >= 1, PeakPendingDataEvents: 3 },
                "subscriber isolation"
            );
        }
        finally
        {
            release.Set();
            await client.StopAsync();
        }
        await UntilAsync(() => client.Statistics.DataEventWorkers == 0, "routing worker exit");
    }

    /// <summary>
    /// 分别触发条数拒绝和字节超限断开，确认清理计数
    /// </summary>
    /// <param name="listener">本机对端</param>
    /// <returns>双上限验收任务</returns>
    private static async Task CheckEventLimitsAsync(TcpListener listener)
    {
        using (
            var inboxOnly = new TcpSocketClient(
                new TcpClientOptions(
                    (IPEndPoint)listener.LocalEndpoint,
                    decoderFactory: () => new FixedLengthFrameDecoder(2)
                )
                {
                    Messages = new MessageOptions(receiveCapacity: 1)
                    {
                        DataEvents = new DataEventOptions(1, 1),
                    },
                }
            )
        )
        {
            await inboxOnly.ConnectAsync();
            using var sender = await listener.AcceptTcpClientAsync();
            await sender.GetStream().WriteAsync(new byte[] { 1, 2 }, 0, 2);
            await UntilAsync(() => inboxOnly.Inbox?.Count == 1, "inbox only");
            await inboxOnly.StopAsync();
            Check(inboxOnly.Statistics.RejectedDataEvents == 0, "skip absent listeners");
        }
        foreach (bool reject in new[] { true, false })
        {
            using var client = new TcpSocketClient(
                new TcpClientOptions(
                    (IPEndPoint)listener.LocalEndpoint,
                    decoderFactory: () => new FixedLengthFrameDecoder(2)
                )
                {
                    Messages = new MessageOptions()
                    {
                        DataEvents = new DataEventOptions(reject ? 1 : 8, reject ? 20 : 3)
                        {
                            RejectNewest = reject,
                        },
                    },
                }
            );
            using var release = new ManualResetEventSlim();
            int count = 0,
                faults = 0;
            client.DataReceived += (_, e) =>
            {
                if (Interlocked.Increment(ref count) == 1)
                    release.Wait(5000);
                else if (e.Data[0] != 2)
                    Interlocked.Increment(ref faults);
            };
            client.Diagnostic += (_, e) =>
            {
                if (e.Error.Error == CommunicationError.DataEventCapacity)
                    Interlocked.Increment(ref faults);
            };
            await client.ConnectAsync();
            using var peer = await listener.AcceptTcpClientAsync();
            try
            {
                await peer.GetStream().WriteAsync(new byte[] { 1, 1 }, 0, 2);
                await UntilAsync(() => Volatile.Read(ref count) == 1, "blocked worker");
                await peer.GetStream().WriteAsync(new byte[] { 2, 2, 3, 3 }, 0, 4);
                await UntilAsync(() => client.Statistics.RejectedDataEvents == 1, "overflow");
                if (reject)
                {
                    Check(
                        client.State == ConnectionState.Connected
                            && client.Statistics.PendingDataEvents == 1,
                        "reject newest"
                    );
                    release.Set();
                    await UntilAsync(() => Volatile.Read(ref count) == 2, "kept first");
                }
                else
                {
                    await UntilAsync(() => Volatile.Read(ref faults) == 1, "overflow diagnostic");
                    Check(
                        client.State == ConnectionState.Faulted
                            && client.Statistics.DiscardedDataEvents == 1,
                        "overflow close"
                    );
                }
            }
            finally
            {
                release.Set();
                await client.StopAsync();
            }
            await UntilAsync(() => client.Statistics.DataEventWorkers == 0, "limit worker exit");
            Check(count == (reject ? 2 : 1) && faults == (reject ? 0 : 1), "overflow delivery");
        }
    }

    /// <summary>
    /// 验证重连撤销积压和后续订阅者，并在新回调中反复断开和释放
    /// </summary>
    /// <param name="listener">本机对端</param>
    /// <returns>代次隔离验收任务</returns>
    private static async Task CheckEventReconnectAsync(TcpListener listener)
    {
        using var client = new TcpSocketClient(
            new TcpClientOptions(
                (IPEndPoint)listener.LocalEndpoint,
                decoderFactory: () => new FixedLengthFrameDecoder(1)
            )
            {
                Messages = new MessageOptions() { DataEvents = new DataEventOptions(8, 8) },
            }
        );
        using var release = new ManualResetEventSlim();
        int entered = 0,
            completed = 0,
            stale = 0;
        client.DataReceived += (_, e) =>
        {
            if (e.Data[0] == 1)
            {
                Interlocked.Increment(ref entered);
                release.Wait(5000);
                return;
            }
            if (e.SessionId != client.CurrentSession?.Id)
                Interlocked.Increment(ref stale);
            if (e.Data[0] == 3)
                client.Dispose();
            else
                client.DisconnectAsync().GetAwaiter().GetResult();
            Interlocked.Increment(ref completed);
        };
        client.DataReceived += (_, _) => Interlocked.Increment(ref stale);
        await client.ConnectAsync();
        using var old = await listener.AcceptTcpClientAsync();
        try
        {
            await old.GetStream().WriteAsync(new byte[] { 1, 1, 1 }, 0, 3);
            await UntilAsync(
                () => Volatile.Read(ref entered) == 1 && client.Statistics.PendingDataEvents == 2,
                "old backlog"
            );
            await client.ReconnectAsync();
            for (int i = 1; i <= 64; i++)
            {
                if (i > 1)
                    await client.ConnectAsync();
                using var peer = await listener.AcceptTcpClientAsync();
                await peer.GetStream().WriteAsync(new byte[] { (byte)(i == 64 ? 3 : 2) }, 0, 1);
                await UntilAsync(() => Volatile.Read(ref completed) == i, "callback disconnect");
                if (i == 1)
                    release.Set();
            }
        }
        finally
        {
            release.Set();
            await client.StopAsync();
        }
        await UntilAsync(() => client.Statistics.DataEventWorkers == 0, "reconnect workers exit");
        Check(
            stale == 0
                && entered == 1
                && client.Statistics.DiscardedDataEvents == 2
                && client.State == ConnectionState.Disposed,
            "generation isolation"
        );
    }

    /// <summary>
    /// 验证会话先于服务端通知，慢连接不影响另一连接在回调中停止服务
    /// </summary>
    /// <returns>服务端隔离验收任务</returns>
    private static async Task CheckServerEventsAsync()
    {
        using var server = new TcpSocketServer(
            new TcpServerOptions(
                new IPEndPoint(IPAddress.Loopback, 0),
                decoderFactory: () => new FixedLengthFrameDecoder(1)
            )
            {
                Messages = new MessageOptions() { DataEvents = new DataEventOptions(4, 4) },
            }
        );
        using var release = new ManualResetEventSlim();
        int blocked = 0,
            fast = 0,
            stopped = 0;
        server.SessionOpened += (_, e) =>
            e.Session.DataReceived += (_, data) =>
            {
                if (data.Data[0] == 1)
                {
                    Interlocked.Increment(ref blocked);
                    release.Wait(5000);
                }
                else
                    Interlocked.Increment(ref fast);
            };
        server.DataReceived += (_, data) =>
        {
            if (data.Data[0] == 2 && Volatile.Read(ref fast) == 1)
            {
                server.StopAsync().GetAwaiter().GetResult();
                Interlocked.Increment(ref stopped);
            }
        };
        await server.StartAsync();
        using var slow = new TcpClient();
        using var other = new TcpClient();
        try
        {
            await slow.ConnectAsync(IPAddress.Loopback, server.LocalEndPoint!.Port);
            await slow.GetStream().WriteAsync(new byte[] { 1 }, 0, 1);
            await UntilAsync(() => Volatile.Read(ref blocked) == 1, "slow session");
            await other.ConnectAsync(IPAddress.Loopback, server.LocalEndPoint!.Port);
            await other.GetStream().WriteAsync(new byte[] { 2 }, 0, 1);
            await UntilAsync(() => Volatile.Read(ref stopped) == 1, "server reentry");
            Check(
                server.SessionCount == 0 && server.Statistics.DataEventWorkers >= 1,
                "independent stop"
            );
        }
        finally
        {
            release.Set();
            await server.StopAsync();
        }
        await UntilAsync(() => server.Statistics.DataEventWorkers == 0, "server workers exit");
    }
    #endregion

    #region 应答竞争
    /// <summary>
    /// 核对隔离协议的登记限制、反序响应、迟到帧和异常分流
    /// </summary>
    /// <param name="listener">复用的本机监听端</param>
    /// <returns>客户端断开并清空等待请求的任务</returns>
    private static async Task CheckIsolationAsync(TcpListener listener)
    {
        var ep = (IPEndPoint)listener.LocalEndpoint;
        var limit = TimeSpan.FromSeconds(5);
        using var client = new TcpSocketClient(
            new TcpClientOptions(ep, decoderFactory: () => new FixedLengthFrameDecoder(1))
            {
                Messages = new MessageOptions(receiveCapacity: 16)
                {
                    Correlation = e =>
                        e.Data[0] switch
                        {
                            0 => null,
                            255 => throw new FormatException(),
                            var id => id,
                        },
                    IsolatedRequestId = data =>
                        data[0] == 255 ? throw new FormatException() : data[0],
                },
            }
        );
        int errors = 0;
        client.Diagnostic += (_, e) =>
        {
            if (e.Error.Error == CommunicationError.Callback)
                Interlocked.Increment(ref errors);
        };
        await client.ConnectAsync();
        using var peer = await listener.AcceptTcpClientAsync();
        var stream = peer.GetStream();
        Task<DataReceivedEventArgs> Query(int id, CancellationToken token = default) =>
            client.RequestAsync(new[] { (byte)id }, _ => true, limit, token, id);
        await ExpectRequestErrorAsync<ArgumentException>(
            client.RequestAsync(new byte[] { 1 }, _ => true, limit, correlationId: 2)
        );
        await ExpectRequestErrorAsync<CommunicationException>(Query(255));
        var requests = Enumerable.Range(1, 64).Select(i => Query(i)).ToArray();
        var bytes = await ReadAsync(stream, 64);
        Check(client.Statistics.PendingRequests == 64, "pending requests");
        Array.Reverse(bytes);
        await stream.WriteAsync(bytes, 0, bytes.Length);
        Check(
            (await Task.WhenAll(requests))
                .Select(e => (int)e.Data[0])
                .SequenceEqual(Enumerable.Range(1, 64)),
            "64 reversed"
        );
        await ExpectRequestErrorAsync<InvalidOperationException>(Query(64));
        var late = client.RequestAsync(
            new byte[] { 65 },
            _ => true,
            TimeSpan.FromMilliseconds(250),
            correlationId: 65
        );
        var survivor = Query(66);
        await ReadAsync(stream, 2);
        await ExpectRequestErrorAsync<TimeoutException>(late);
        await ExpectRequestErrorAsync<InvalidOperationException>(Query(65));
        await stream.WriteAsync(new byte[] { 65, 64, 220, 0, 66, 66 }, 0, 6);
        Check((await survivor).Data[0] == 66, "survives timeout");
        using var cancel = new CancellationTokenSource();
        var canceled = Query(67, cancel.Token);
        // 对端读到字节时，本地发送回调可能尚未退出。后续写成功才证明前一笔已完整提交。
        Check((await client.SendAsync(new byte[] { 0 })).Status == SendStatus.Sent, "send barrier");
        Check(
            (await ReadAsync(stream, 2)).SequenceEqual(new byte[] { 67, 0 }),
            "cancel after send"
        );
        cancel.Cancel();
        await ExpectRequestErrorAsync<OperationCanceledException>(canceled);
        await stream.WriteAsync(new byte[] { 67, 0 }, 0, 2);
        var inbox = client.Inbox!;
        await UntilAsync(() => inbox.Count >= 3, "late without pending");
        Check(
            inbox.Count == 3 && inbox.TryRead(out var unknown) && unknown!.Data[0] == 220,
            "duplicate and unknown"
        );
        inbox.Clear();
        int calls = 0;
        var guarded = client.RequestAsync(
            new byte[] { 68 },
            _ => ++calls == 1 ? throw new FormatException() : true,
            limit,
            correlationId: 68
        );
        await ReadAsync(stream, 1);
        await stream.WriteAsync(new byte[] { 255, 68, 68 }, 0, 3);
        Check(
            (await guarded).Data[0] == 68 && errors == 2 && inbox.Count == 2,
            "callback failures"
        );
        var metrics = client.Statistics;
        Check(
            metrics
                is {
                    Requests: 72,
                    SuccessfulRequests: 66,
                    TimedOutRequests: 1,
                    CanceledRequests: 1,
                    FailedRequests: 4,
                    PendingRequests: 0,
                    UnexpectedResponses: 4,
                    CallbackErrors: 3
                }
                && metrics.LastResponseTime > TimeSpan.Zero
                && metrics.MaxResponseTime >= metrics.LastResponseTime
                && metrics.AverageResponseTime > TimeSpan.Zero
                && metrics.MaxResponseTime >= metrics.AverageResponseTime,
            "request outcomes"
        );
        var outstanding = Enumerable.Range(69, 16).Select(i => Query(i)).ToArray();
        await ReadAsync(stream, 16);
        await client.DisconnectAsync();
        foreach (var request in outstanding)
            await ExpectRequestErrorAsync<CommunicationException>(request);
        await client.ConnectAsync();
        using var fresh = await listener.AcceptTcpClientAsync();
        Check(
            client.Statistics
                is {
                    FailedRequests: 20,
                    PendingRequests: 0,
                    Disconnects: 1,
                    LastDisconnectReason: "Stopped"
                }
                && client.Statistics.FirstConnectedAt == metrics.FirstConnectedAt
                && client.Statistics.LastConnectedAt == client.CurrentSession!.ConnectedAt,
            "lifetime across reconnect"
        );
        var next = Query(69);
        await ReadAsync(fresh.GetStream(), 1);
        try
        {
            await stream.WriteAsync(new byte[] { 69 }, 0, 1);
        }
        catch (System.IO.IOException) { }
        await fresh.GetStream().WriteAsync(new byte[] { 0 }, 0, 1);
        await UntilAsync(() => client.Inbox!.Count == 1, "new generation barrier");
        Check(!next.IsCompleted, "old connection response");
        await fresh.GetStream().WriteAsync(new byte[] { 69 }, 0, 1);
        await next;

        using var writing = new CancellationTokenSource();
        fresh.ReceiveBufferSize = 1024;
        var large = new byte[12 * 1024 * 1024];
        large[0] = 70;
        var blocked = client.RequestAsync(large, _ => true, limit, writing.Token, 70);
        await ReadAsync(fresh.GetStream(), 1);
        using var queued = new CancellationTokenSource();
        var pending = Query(71, queued.Token);
        queued.Cancel();
        await ExpectRequestErrorAsync<OperationCanceledException>(pending);
        Check(client.State == ConnectionState.Connected, "queued preserves connection");
        writing.Cancel();
        await ExpectRequestErrorAsync<OperationCanceledException>(blocked);
        await UntilAsync(() => client.State != ConnectionState.Connected, "unknown closes");
        await client.StopAsync();
    }

    /// <summary>
    /// 在可控的路由入口验证超时竞争、容量释放及心跳优先级
    /// </summary>
    /// <param name="listener">提供真实写端的监听器</param>
    /// <returns>写循环退出的任务</returns>
    private static async Task CheckIsolationLimitsAsync(TcpListener listener)
    {
        var ep = (IPEndPoint)listener.LocalEndpoint;
        var limit = TimeSpan.FromSeconds(3);
        using var socket = new Socket(
            AddressFamily.InterNetwork,
            SocketType.Stream,
            ProtocolType.Tcp
        );
        await socket.ConnectAsync(ep);
        using var peer = await listener.AcceptTcpClientAsync();
        var stream = peer.GetStream();
        var traffic = new Traffic();
        var queue = new SendQueue(socket, new QueueOptions(), traffic.Sent);
        var options = new MessageOptions(maxRequestBytes: 256, receiveCapacity: 1)
        {
            IsolatedRequestId = b => BitConverter.ToInt32(b, 0),
            Correlation = e => BitConverter.ToInt32(e.Data, 0),
            PublishResponses = true,
        };
        var router = new MessageRouter(
            queue,
            options,
            traffic,
            new HeartbeatOptions(new byte[] { 1 }, e => e.Length == 1, limit, limit)
        );
        var writer = queue.RunAsync();
        Task<DataReceivedEventArgs> Query(int id) =>
            router.RequestAsync(
                BitConverter.GetBytes(id),
                _ => true,
                TimeSpan.FromMilliseconds(150),
                default,
                id
            );
        for (int batch = 0; batch < 8; batch++)
        {
            var requests = Enumerable.Range(batch * 64, 64).Select(Query).ToArray();
            await ReadAsync(stream, 256);
            foreach (var request in requests)
                await ExpectRequestErrorAsync<TimeoutException>(request);
            Check(router.PendingCount == 0, "timeout capacity released");
        }
        await ExpectRequestErrorAsync<InvalidOperationException>(Query(0));
        using var entered = new ManualResetEventSlim();
        using var resume = new ManualResetEventSlim();
        var race = router.RequestAsync(
            BitConverter.GetBytes(512),
            _ =>
            {
                entered.Set();
                resume.Wait(3000);
                return true;
            },
            TimeSpan.FromMilliseconds(300),
            default,
            512
        );
        await ReadAsync(stream, 4);
        void Route(byte[] frame) =>
            router.Route(
                new DataReceivedEventArgs(frame, ep),
                _ => throw new Exception("parse"),
                _ => { }
            );
        var match = Task.Run(() => Route(BitConverter.GetBytes(512)));
        await UntilAsync(() => entered.IsSet, "timeout matcher");
        await ExpectRequestErrorAsync<TimeoutException>(race);
        resume.Set();
        await match;
        Check(router.Inbox.Count == 0, "timeout wins once");
        using var stop = new CancellationTokenSource();
        var won = router.RequestAsync(
            BitConverter.GetBytes(513),
            _ => true,
            limit,
            stop.Token,
            513
        );
        await queue.Submit(new byte[] { 0 }, 0, 1, default).Completion;
        await ReadAsync(stream, 5);
        Route(new byte[] { 1 });
        Route(BitConverter.GetBytes(513));
        stop.Cancel();
        Check(
            router.Inbox.TryRead(out var published)
                && ReferenceEquals(await won, published)
                && router.PendingCount == 0,
            "response wins once"
        );
        router.Close();
        await writer;
    }

    /// <summary>
    /// 验证请求以指定异常结束，意外成功或其他异常均视为失败
    /// </summary>
    /// <typeparam name="T">预期的终止异常</typeparam>
    /// <param name="request">待检查的请求任务</param>
    /// <returns>终态检查任务</returns>
    private static async Task ExpectRequestErrorAsync<T>(Task request)
        where T : Exception
    {
        try
        {
            await request;
        }
        catch (T)
        {
            return;
        }
        throw new Exception("Expected " + typeof(T).Name);
    }

    /// <summary>
    /// 验证主动上报、串行候位、迟到隔离、取消竞争及乱序关联
    /// </summary>
    /// <param name="listener">回环对端</param>
    /// <returns>请求验收任务</returns>
    private static async Task CheckRequestsAsync(TcpListener listener)
    {
        var ep = (IPEndPoint)listener.LocalEndpoint;
        var timeout = TimeSpan.FromSeconds(3);
        using (
            var socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp)
        )
        {
            var traffic = new Traffic();
            var queue = new SendQueue(socket, new QueueOptions(), traffic.Sent);
            var router = new MessageRouter(queue, new MessageOptions(receiveCapacity: 1), traffic);
            using var stop = new CancellationTokenSource();
            var queued = router.RequestAsync(
                new byte[] { 1 },
                _ => true,
                timeout,
                stop.Token,
                null
            );
            router.Route(new DataReceivedEventArgs(new byte[] { 9 }, ep), _ => { }, _ => { });
            Check(router.Inbox.Count == 1, "report before write");
            stop.Cancel();
            try
            {
                await queued;
                throw new Exception("queued cancel");
            }
            catch (OperationCanceledException) { }
            Check(router.Inbox.Count == 1, "queue cancel preserves connection");
            router.Close();
            await queue.RunAsync();
        }
        using (
            var broken = new TcpSocketClient(
                new TcpClientOptions(ep, decoderFactory: () => new InvalidDecoder())
            )
        )
        {
            await broken.ConnectAsync();
            using var badPeer = await listener.AcceptTcpClientAsync();
            await badPeer.GetStream().WriteAsync(new byte[] { 1 }, 0, 1);
            await UntilAsync(() => broken.State == ConnectionState.Faulted, "invalid custom slice");
            Check(
                broken.Statistics is { ReceiveErrors: 1, DecodeFailures: 1, FrameTimeouts: 0 },
                "custom decoder guard"
            );
            await broken.StopAsync();
        }
        using var client = new TcpSocketClient(
            new TcpClientOptions(ep, decoderFactory: () => new FixedLengthFrameDecoder(1))
            {
                Messages = new MessageOptions(maxPendingRequests: 2, receiveCapacity: 1),
            }
        );
        int callbacks = 0;
        client.Diagnostic += (_, e) =>
        {
            if (e.Error.Error == CommunicationError.Callback && e.Error.InnerException == null)
                Interlocked.Increment(ref callbacks);
        };
        await client.ConnectAsync();
        using var old = await listener.AcceptTcpClientAsync();
        var stream = old.GetStream();
        var inbox = client.Inbox!;
        var first = client.RequestAsync(
            new byte[] { 1 },
            e => e.Data[0] == 9 ? throw new Exception("private") : e.Data[0] == 2,
            timeout
        );
        using var permission = new CancellationTokenSource();
        var withdrawn = client.RequestAsync(
            new byte[] { 99 },
            _ => true,
            timeout,
            permission.Token
        );
        permission.Cancel();
        await ExpectRequestErrorAsync<OperationCanceledException>(withdrawn);
        var second = client.RequestAsync(new byte[] { 3 }, e => e.Data[0] == 4, timeout);
        try
        {
            await client.RequestAsync(new byte[] { 5 }, _ => true, timeout);
            throw new Exception("limit");
        }
        catch (InvalidOperationException) { }
        Check((await ReadAsync(stream, 1))[0] == 1 && !stream.DataAvailable, "serial");
        await stream.WriteAsync(new byte[] { 9, 8, 2 }, 0, 3);
        Check(
            (await first).Data[0] == 2
                && callbacks == 1
                && inbox.TryRead(out var push)
                && push!.Data[0] == 9
                && client.Statistics.DroppedMessages == 1,
            "mixed"
        );
        Check((await ReadAsync(stream, 1))[0] == 3, "next serial");
        await stream.WriteAsync(new byte[] { 4 }, 0, 1);
        await second;
        var late = client.RequestAsync(new byte[] { 5 }, _ => true, TimeSpan.FromMilliseconds(150));
        await ReadAsync(stream, 1);
        var waiting = client.RequestAsync(new byte[] { 6 }, _ => true, timeout);
        try
        {
            await late;
            throw new Exception("timeout");
        }
        catch (TimeoutException) { }
        try
        {
            await waiting;
            throw new Exception("queued replay");
        }
        catch (CommunicationException) { }
        await client.DisconnectAsync();
        await client.ConnectAsync();
        using var fresh = await listener.AcceptTcpClientAsync();
        var next = client.RequestAsync(new byte[] { 7 }, _ => true, timeout);
        await ReadAsync(fresh.GetStream(), 1);
        try
        {
            await stream.WriteAsync(new byte[] { 66 }, 0, 1);
        }
        catch (System.IO.IOException) { }
        await fresh.GetStream().WriteAsync(new byte[] { 77 }, 0, 1);
        Check((await next).Data[0] == 77 && inbox != client.Inbox, "late generation");
        using var cancel = new CancellationTokenSource();
        using var entered = new ManualResetEventSlim();
        using var resume = new ManualResetEventSlim();
        var race = client.RequestAsync(
            new byte[] { 8 },
            _ =>
            {
                entered.Set();
                resume.Wait(3000);
                return true;
            },
            timeout,
            cancel.Token
        );
        await ReadAsync(fresh.GetStream(), 1);
        await fresh.GetStream().WriteAsync(new byte[] { 88 }, 0, 1);
        await UntilAsync(() => entered.IsSet, "matcher entered");
        cancel.Cancel();
        resume.Set();
        try
        {
            await race;
            throw new Exception("cancel");
        }
        catch (OperationCanceledException) { }
        await client.DisconnectAsync();
        using var parallel = new TcpSocketClient(
            new TcpClientOptions(ep, decoderFactory: () => new FixedLengthFrameDecoder(1))
            {
                Messages = new MessageOptions(receiveCapacity: 20)
                {
                    Correlation = e => e.Data[0],
                    PublishResponses = true,
                },
            }
        );
        await parallel.ConnectAsync();
        using var peer = await listener.AcceptTcpClientAsync();
        var requests = Enumerable
            .Range(1, 16)
            .Select(i =>
                parallel.RequestAsync(new[] { (byte)i }, _ => true, timeout, correlationId: i)
            )
            .ToArray();
        var bytes = await ReadAsync(peer.GetStream(), 16);
        Array.Reverse(bytes);
        await peer.GetStream().WriteAsync(bytes, 0, 16);
        var results = await Task.WhenAll(requests);
        await UntilAsync(() => parallel.Inbox!.Count == 16, "publish responses");
        Check(
            results.Select(e => (int)e.Data[0]).SequenceEqual(Enumerable.Range(1, 16)),
            "correlation"
        );
        var unfinished = parallel.RequestAsync(
            new byte[] { 21 },
            _ => true,
            timeout,
            correlationId: 21
        );
        await ReadAsync(peer.GetStream(), 1);
        peer.Close();
        try
        {
            await unfinished;
            throw new Exception("disconnect");
        }
        catch (CommunicationException) { }
        await parallel.StopAsync();
        await parallel.ConnectAsync();
        using var defaultPeer = await listener.AcceptTcpClientAsync();
        var expired = parallel.RequestAsync(
            new byte[] { 31 },
            _ => true,
            TimeSpan.FromMilliseconds(250),
            correlationId: 31
        );
        var sibling = parallel.RequestAsync(
            new byte[] { 32 },
            _ => true,
            timeout,
            correlationId: 32
        );
        await ReadAsync(defaultPeer.GetStream(), 2);
        await ExpectRequestErrorAsync<TimeoutException>(expired);
        await ExpectRequestErrorAsync<CommunicationException>(sibling);
        await parallel.StopAsync();
        using var invalid = new TcpSocketClient(
            new TcpClientOptions(ep)
            {
                Messages = new MessageOptions { IsolatedRequestId = b => b[0] },
            }
        );
        await invalid.ConnectAsync();
        using var unused = await listener.AcceptTcpClientAsync();
        await ExpectRequestErrorAsync<InvalidOperationException>(
            invalid.RequestAsync(new byte[] { 1 }, _ => true, timeout)
        );
        await invalid.StopAsync();
    }
    #endregion

    #region 重连与探测
    /// <summary>
    /// 验证首次失败、快速掉线、预算重置和停止退避
    /// </summary>
    /// <param name="listener">本地监听器</param>
    /// <returns>重连验收任务</returns>
    private static async Task CheckRecoveryAsync(TcpListener listener)
    {
        var ep = (IPEndPoint)listener.LocalEndpoint;
        var options = new ReconnectOptions(2, TimeSpan.FromMilliseconds(20))
        {
            RetryInitial = true,
            Exponential = true,
            StablePeriod = TimeSpan.FromSeconds(10),
            MaxDelay = TimeSpan.FromMilliseconds(30),
        };
        var plan = new RetrySchedule(options);
        Check(
            plan.Next(null) == options.Delay
                && plan.Next(TimeSpan.Zero) == options.MaxDelay
                && plan.Next(null) == null
                && plan.Next(options.StablePeriod) == options.Delay,
            "backoff"
        );
        int attempts = 0;
        using var client = new TcpSocketClient(
            new TcpClientOptions(
                ep,
                reconnect: options,
                decoderFactory: () => new DelimiterFrameDecoder(new byte[] { 10 })
            )
            {
                Messages = new MessageOptions(receiveCapacity: 1),
            },
            (o, t) =>
                Interlocked.Increment(ref attempts) == 1
                    ? throw new SocketException()
                    : SocketPlatform.ConnectAsync(o, t)
        );
        await client.ConnectAsync();
        using var old = await listener.AcceptTcpClientAsync();
        var id = client.CurrentSession!.Id;
        await old.GetStream().WriteAsync(new byte[] { 1 }, 0, 1);
        await UntilAsync(() => client.Statistics.BytesReceived == 1, "old tail");
        old.Close();
        using var next = await listener.AcceptTcpClientAsync();
        await next.GetStream().WriteAsync(new byte[] { 2, 10 }, 0, 2);
        await UntilAsync(() => client.Inbox?.Count == 1, "auto");
        Check(
            client.CurrentSession!.Id != id
                && client.Inbox!.TryRead(out var msg)
                && msg!.Length == 1
                && msg.Data[0] == 2,
            "clean frame"
        );
        next.Close();
        await UntilAsync(() => client.State == ConnectionState.Disconnected, "exhaustion");
        Check(
            client.Statistics
                is {
                    ReconnectAttempts: 2,
                    ReconnectSuccesses: 2,
                    ReconnectFailures: 0,
                    Disconnects: 2,
                    LastDisconnectedAt: not null
                }
                && attempts == 3,
            "budget"
        );
        foreach (bool dispose in new[] { true, false })
        {
            using var retry = new TcpSocketClient(
                new TcpClientOptions(
                    ep,
                    reconnect: new ReconnectOptions(delay: TimeSpan.FromMilliseconds(100))
                    {
                        Unlimited = true,
                        RetryInitial = true,
                        Jitter = 0.1,
                    }
                ),
                (_, _) => throw new SocketException()
            );
            var start = retry.ConnectAsync();
            await UntilAsync(() => retry.State == ConnectionState.Reconnecting, "waiting");
            if (dispose)
                retry.Dispose();
            await retry.StopAsync();
            try
            {
                await start;
                throw new Exception("retry stopped");
            }
            catch (OperationCanceledException) { }
            Check(retry.Statistics.ReconnectAttempts == 0, "stop backoff");
        }
    }

    /// <summary>
    /// 验证保留心跳响应、业务请求隔离和连续失败阈值
    /// </summary>
    /// <param name="listener">本地监听器</param>
    /// <returns>心跳验收任务</returns>
    private static async Task CheckHeartbeatAsync(TcpListener listener)
    {
        using var client = new TcpSocketClient(
            new TcpClientOptions(
                (IPEndPoint)listener.LocalEndpoint,
                decoderFactory: () => new FixedLengthFrameDecoder(1)
            )
            {
                Heartbeat = new HeartbeatOptions(
                    new byte[] { 100 },
                    e => e.Data[0] == 101,
                    TimeSpan.FromMilliseconds(100),
                    TimeSpan.FromMilliseconds(200),
                    2
                ),
            }
        );
        int failures = 0;
        client.Diagnostic += (_, e) =>
        {
            if (e.Error.Error == CommunicationError.Heartbeat)
                Interlocked.Increment(ref failures);
        };
        await client.ConnectAsync();
        using var peer = await listener.AcceptTcpClientAsync();
        var stream = peer.GetStream();
        var request = client.RequestAsync(new byte[] { 1 }, _ => true, TimeSpan.FromSeconds(3));
        Check(
            (await ReadAsync(stream, 2)).OrderBy(x => x).SequenceEqual(new byte[] { 1, 100 }),
            "probe"
        );
        await stream.WriteAsync(new byte[] { 101, 2 }, 0, 2);
        Check((await request).Data[0] == 2, "reserved response");
        Check((await ReadAsync(stream, 2)).All(b => b == 100), "heartbeat threshold");
        await UntilAsync(() => Volatile.Read(ref failures) == 1, "heartbeat failure");
        Check(
            client.State == ConnectionState.Faulted
                && client.Statistics
                    is {
                        HeartbeatSuccesses: 1,
                        HeartbeatFailures: 2,
                        SuccessfulRequests: 1,
                        LastDisconnectReason: "Heartbeat"
                    },
            "heartbeat closed"
        );
        await client.StopAsync();
    }

    /// <summary>
    /// 用类型字节区分心跳、业务与上报，即使编号相同也不能互相完成
    /// </summary>
    /// <param name="kind">协议帧类型</param>
    /// <param name="id">被回显的编号</param>
    /// <returns>九字节定长帧</returns>
    private static byte[] ProbeFrame(byte kind, long id) =>
        new[] { kind }.Concat(BitConverter.GetBytes(id)).ToArray();

    /// <summary>
    /// 验证失败重置、跨轮隔离、业务乱序与重连预算
    /// </summary>
    /// <param name="listener">回环监听器</param>
    /// <returns>新旧会话的分流验收任务</returns>
    private static async Task CheckProbeRoundsAsync(TcpListener listener)
    {
        int attempts = 0,
            failures = 0,
            reports = 0,
            business = 0;
        var options = new TcpClientOptions(
            (IPEndPoint)listener.LocalEndpoint,
            reconnect: new ReconnectOptions(2, TimeSpan.FromMilliseconds(30))
            {
                StablePeriod = TimeSpan.FromMinutes(1),
                Exponential = true,
                Jitter = 0.2,
            },
            decoderFactory: () => new FixedLengthFrameDecoder(9)
        )
        {
            Heartbeat = HeartbeatOptions.CreateCorrelated(
                id => ProbeFrame(1, id),
                e => e.Data[0] == 2 ? BitConverter.ToInt64(e.Data, 1) : null,
                TimeSpan.FromMilliseconds(50),
                TimeSpan.FromMilliseconds(250),
                2
            ),
            Messages = new MessageOptions(receiveCapacity: 8)
            {
                Correlation = e =>
                {
                    Interlocked.Increment(ref business);
                    return e.Data[0] == 4 ? BitConverter.ToInt64(e.Data, 1) : null;
                },
                IsolatedRequestId = b => BitConverter.ToInt64(b, 1),
            },
        };
        using var client = new TcpSocketClient(
            options,
            (o, t) =>
                Interlocked.Increment(ref attempts) == 2
                    ? throw new SocketException()
                    : SocketPlatform.ConnectAsync(o, t)
        );
        client.Diagnostic += (_, e) =>
        {
            if (e.Error.Error == CommunicationError.Heartbeat)
                Interlocked.Increment(ref failures);
        };
        client.DataReceived += (_, _) => Interlocked.Increment(ref reports);
        async Task<long> NextAsync(NetworkStream stream)
        {
            var frame = await ReadAsync(stream, 9);
            Check(frame[0] == 1, "probe type, no business replay");
            return BitConverter.ToInt64(frame, 1);
        }
        await client.ConnectAsync();
        using var peer = await listener.AcceptTcpClientAsync();
        var wire = peer.GetStream();
        var oldSession = client.CurrentSession!.Id;
        var inbox = client.Inbox!;
        long first = await NextAsync(wire);
        long second = await NextAsync(wire);
        Check(second > first, "new probe after one miss");
        Task<DataReceivedEventArgs> Query(long id) =>
            client.RequestAsync(
                ProbeFrame(3, id),
                _ => true,
                TimeSpan.FromSeconds(3),
                correlationId: id
            );
        var a = Query(second);
        var b = Query(second + 1);
        Check(
            (await ReadAsync(wire, 18)).SequenceEqual(
                ProbeFrame(3, second).Concat(ProbeFrame(3, second + 1))
            ),
            "parallel queries"
        );
        var frames = ProbeFrame(2, first)
            .Concat(ProbeFrame(4, second + 1))
            .Concat(ProbeFrame(5, second))
            .Concat(ProbeFrame(2, second))
            .Concat(ProbeFrame(2, second))
            .Concat(ProbeFrame(4, second))
            .ToArray();
        await wire.WriteAsync(frames, 0, frames.Length);
        Check(
            (await a).Data.SequenceEqual(ProbeFrame(4, second))
                && (await b).Data.SequenceEqual(ProbeFrame(4, second + 1)),
            "business overlap"
        );
        await UntilAsync(() => Volatile.Read(ref reports) == 1, "report during probe");
        Check(
            inbox.TryRead(out var item) && item!.Data[0] == 5 && inbox.Count == 0,
            "report only in inbox"
        );
        long third = await NextAsync(wire);
        long fourth = await NextAsync(wire);
        Check(
            fourth > third && third > second && client.CurrentSession!.Id == oldSession,
            "success reset misses"
        );
        var stale = ProbeFrame(2, third)
            .Concat(ProbeFrame(2, second))
            .Concat(ProbeFrame(2, -1))
            .ToArray();
        await wire.WriteAsync(stale, 0, stale.Length);
        using var restored = await listener.AcceptTcpClientAsync();
        Check(failures == 1 && !wire.DataAvailable, "two misses despite stale and wrong IDs");
        Check(business == 3 && reports == 1, "reserved frames stay private");
        var fresh = restored.GetStream();
        long fifth = await NextAsync(fresh);
        Check(
            client.CurrentSession!.Id != oldSession
                && fifth > fourth
                && client.Statistics is { ReconnectSuccesses: 1, ReconnectFailures: 1 }
                && client.Statistics.ReconnectAttempts == 2,
            "recovered after failed dial"
        );
        await fresh.WriteAsync(ProbeFrame(2, fourth), 0, 9);
        Check(await NextAsync(fresh) > fifth, "new session gets full failure budget");
        await UntilAsync(() => Volatile.Read(ref failures) == 2, "old session replay rejected");
        await client.StopAsync();
        Check(
            !fresh.DataAvailable
                && attempts == 3
                && reports == 1
                && client.Statistics.ReconnectAttempts == 2
                && client.Statistics.UnexpectedResponses >= 4,
            "bounded retries"
        );
    }

    /// <summary>
    /// 核验回调异常隔离、反复替换连接和释放时撤销探测
    /// </summary>
    /// <param name="listener">回环监听器</param>
    /// <returns>连接代次及停止验收任务</returns>
    private static async Task CheckProbeShutdownAsync(TcpListener listener)
    {
        int calls = 0,
            errors = 0;
        using var client = new TcpSocketClient(
            new TcpClientOptions(
                (IPEndPoint)listener.LocalEndpoint,
                decoderFactory: () => new FixedLengthFrameDecoder(9),
                reconnect: new ReconnectOptions(1, TimeSpan.FromMilliseconds(50))
            )
            {
                Heartbeat = HeartbeatOptions.CreateCorrelated(
                    id =>
                        Interlocked.Increment(ref calls) == 1
                            ? throw new InvalidOperationException("private")
                            : ProbeFrame(1, id),
                    e =>
                        e.Data[0] == 9 ? throw new FormatException("private")
                        : e.Data[0] == 2 ? BitConverter.ToInt64(e.Data, 1)
                        : null,
                    TimeSpan.FromMilliseconds(40),
                    TimeSpan.FromMilliseconds(150)
                ),
            }
        );
        client.Diagnostic += (_, e) =>
        {
            if (
                e.Error.Error == CommunicationError.Callback
                && !e.Error.ToString().Contains("private")
            )
                Interlocked.Increment(ref errors);
        };
        await client.ConnectAsync();
        for (int i = 0; i < 5; i++)
        {
            using var peer = await listener.AcceptTcpClientAsync();
            var wire = peer.GetStream();
            var frame = await ReadAsync(wire, 9);
            if (i == 0)
            {
                await wire.WriteAsync(ProbeFrame(9, 0), 0, 9);
                await UntilAsync(() => Volatile.Read(ref errors) == 2, "safe probe callbacks");
                frame = await ReadAsync(wire, 9);
                frame[0] = 2;
                await wire.WriteAsync(frame, 0, 9);
                await ReadAsync(wire, 9);
            }
            if (i < 4)
                await client.ReconnectAsync();
            else
            {
                client.Dispose();
                await client.StopAsync();
                int stopped = Volatile.Read(ref calls);
                await Task.Delay(220);
                Check(
                    calls == stopped
                        && client.State == ConnectionState.Disposed
                        && !wire.DataAvailable,
                    "disposed monitor stopped"
                );
            }
        }
        Check(client.Statistics.ReconnectAttempts == 0 && calls == 8, "one monitor per generation");
    }

    /// <summary>
    /// 暂停写循环，区分容量拒绝、排队超时与完整发送后的应答期限
    /// </summary>
    /// <param name="listener">回环监听器</param>
    /// <returns>本地拥塞恢复验收任务</returns>
    private static async Task CheckProbeQueueAsync(TcpListener listener)
    {
        var ep = (IPEndPoint)listener.LocalEndpoint;
        using var socket = new Socket(
            AddressFamily.InterNetwork,
            SocketType.Stream,
            ProtocolType.Tcp
        );
        await socket.ConnectAsync(ep);
        using var peer = await listener.AcceptTcpClientAsync();
        var traffic = new Traffic();
        var queue = new SendQueue(
            socket,
            new QueueOptions(capacity: 1, sendTimeout: TimeSpan.FromMilliseconds(700)),
            traffic.Sent,
            traffic: traffic
        );
        int rounds = 0,
            congestion = 0;
        long latest = 0;
        var heartbeat = HeartbeatOptions.CreateCorrelated(
            id =>
            {
                Interlocked.Exchange(ref latest, id);
                Interlocked.Increment(ref rounds);
                return ProbeFrame(1, id);
            },
            e => BitConverter.ToInt64(e.Data, 1),
            TimeSpan.FromMilliseconds(40),
            TimeSpan.FromMilliseconds(250)
        );
        var router = new MessageRouter(queue, new MessageOptions(), traffic, heartbeat);
        using var stop = new CancellationTokenSource();
        var blocker = queue.Submit(new byte[] { 1 }, 0, 1, stop.Token);
        void Report(CommunicationException ex)
        {
            Check(ex.Error == CommunicationError.HeartbeatQueue, "queue diagnostic");
            Interlocked.Increment(ref congestion);
        }
        var monitor = router.MonitorAsync(Task.CompletedTask, Report);
        await router.MonitorAsync(Task.CompletedTask, Report);
        Task writer = Task.CompletedTask;
        try
        {
            await UntilAsync(() => Volatile.Read(ref congestion) >= 1, "full queue");
            stop.Cancel();
            Check((await blocker.Completion).Status == SendStatus.Canceled, "release queue");
            int before = Volatile.Read(ref congestion);
            await UntilAsync(
                () => Volatile.Read(ref congestion) > before,
                "probe expired in queue"
            );
            int queued = Volatile.Read(ref rounds);
            await UntilAsync(() => Volatile.Read(ref rounds) > queued, "new queued probe");
            await Task.Delay(310);
            router.Route(
                new DataReceivedEventArgs(ProbeFrame(2, Interlocked.Read(ref latest)), ep),
                Report,
                _ => throw new Exception("queued probe leak")
            );
            writer = queue.RunAsync();
            var packet = await ReadAsync(peer.GetStream(), 9);
            Check(!monitor.IsCompleted && rounds == queued + 1, "queue wait outside reply timeout");
            await Task.Delay(100);
            Check(rounds == queued + 1, "pre-write reply rejected");
            router.Route(
                new DataReceivedEventArgs(packet, ep),
                Report,
                _ => throw new Exception("probe leak")
            );
            await ReadAsync(peer.GetStream(), 9);
        }
        finally
        {
            router.Close();
            await Task.WhenAll(writer, monitor);
        }
    }

    /// <summary>
    /// 在未连接的套接字上触发真实写入失败，不能等待多轮应答超时
    /// </summary>
    /// <returns>发送与探测任务均已观察到发送故障的验收任务</returns>
    private static async Task CheckProbeWriteFailureAsync()
    {
        using var socket = new Socket(
            AddressFamily.InterNetwork,
            SocketType.Stream,
            ProtocolType.Tcp
        );
        var traffic = new Traffic();
        var queue = new SendQueue(socket, new QueueOptions(), traffic.Sent, traffic: traffic);
        var router = new MessageRouter(
            queue,
            new MessageOptions(),
            traffic,
            new HeartbeatOptions(
                new byte[] { 1 },
                _ => false,
                TimeSpan.FromMilliseconds(20),
                TimeSpan.FromSeconds(2),
                3
            )
        );
        var writer = queue.RunAsync();
        var monitor = router.MonitorAsync(
            Task.CompletedTask,
            _ => throw new Exception("unexpected queue rejection")
        );
        try
        {
            await Task.WhenAll(writer, monitor);
            throw new Exception("send failure expected");
        }
        catch (CommunicationException ex) when (ex.Error == CommunicationError.Send)
        {
            Check(
                writer.Exception?.InnerException
                    is CommunicationException { Error: CommunicationError.Send }
                    && monitor.Exception?.InnerException
                        is CommunicationException { Error: CommunicationError.Send }
                    && traffic.Snapshot.SendFailures == 1,
                "send failure distinct from missed reply"
            );
        }
        finally
        {
            router.Close();
        }
    }
    #endregion

    #region 嵌套类型
    /// <summary>
    /// 模拟无法重置扫描进度的第三方解码器
    /// </summary>
    private sealed class PendingDecoder : IFrameDecoder
    {
        #region Field
        /// <summary>
        /// 当前会话已扫描的前缀长度
        /// </summary>
        private int _scanned;
        #endregion

        #region Override IFrameDecoder
        /// <inheritdoc />
        public bool TryDecode(
            ArraySegment<byte> buffer,
            out int consumed,
            out ArraySegment<byte> frame
        )
        {
            if (buffer.Count <= _scanned)
                throw new FormatException();
            _scanned = buffer.Count;
            consumed = 0;
            frame = default;
            return false;
        }
        #endregion
    }

    /// <summary>
    /// 模拟违反消费约定的外部解码器
    /// </summary>
    private sealed class InvalidDecoder : IFrameDecoder
    {
        #region Override IFrameDecoder
        /// <inheritdoc />
        public bool TryDecode(
            ArraySegment<byte> buffer,
            out int consumed,
            out ArraySegment<byte> frame
        )
        {
            consumed = 1;
            frame = new ArraySegment<byte>(new byte[1]);
            return true;
        }
        #endregion
    }
    #endregion
}
