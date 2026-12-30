using System;
using System.Diagnostics;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using Communication.Sockets;

#region 负载选择与进程采样
if (args.Length != 2 || !int.TryParse(args[1], out int size) || size < 1)
    throw new ArgumentException(
        "burst|alternate|tail|multi|response|asyncslow|frames|single|split|connect|recover|clients|ramp|writers|large|slow|budget|soak <count or seconds>"
    );
var mode = args[0];
var duration = mode == "soak";
Require(!duration || size <= 259200);
using var process = Process.GetCurrentProcess();
var cpu = process.TotalProcessorTime;
#if NET8_0
long baseline = GC.GetTotalAllocatedBytes(true);
#endif
long verified = 0;
long sendErrors = 0,
    receiveErrors = 0;
int gen0 = GC.CollectionCount(0),
    gen1 = GC.CollectionCount(1),
    gen2 = GC.CollectionCount(2);
int errors = 0;
void Observe(object? sender, UnobservedTaskExceptionEventArgs e)
{
    Fault(e.Exception);
    e.SetObserved();
}
TaskScheduler.UnobservedTaskException += Observe;
var watch = Stopwatch.StartNew();
Sample("start");
try
{
    var run = Task.Run(async () =>
    {
        switch (mode)
        {
            case "burst":
            case "alternate":
            case "tail":
            case "multi":
            case "response":
                await SizedFrames();
                break;
            case "budget":
                await Budget();
                break;
            case "split":
                Split();
                break;
            case "clients":
            case "ramp":
            case "connect":
            case "recover":
                await Connections();
                break;
            case "writers":
            case "asyncslow":
            case "slow":
            case "large":
            case "single":
            case "frames":
            case "soak":
                await Transfer();
                break;
            default:
                throw new ArgumentException(mode);
        }
    });
    long last = 0;
    double progress = 0;
    while (!run.IsCompleted)
    {
        using var cancel = new CancellationTokenSource();
        if (await Task.WhenAny(run, Task.Delay(duration ? 30000 : 2000, cancel.Token)) == run)
        {
            cancel.Cancel();
            break;
        }
        Sample("tick");
        long current = Interlocked.Read(ref verified);
        if (current != last)
        {
            last = current;
            progress = watch.Elapsed.TotalSeconds;
        }
        if (
            watch.Elapsed.TotalSeconds - progress > 45
            || watch.Elapsed.TotalSeconds > (duration ? size + 90 : 900)
        )
            throw new TimeoutException(mode);
    }
    await run;
    Sample("load");
    GC.Collect();
    GC.WaitForPendingFinalizers();
    // 首次回收后终结器才会释放部分对象，分开报告两个阶段。
    Sample("finalized");
    GC.Collect();
    Require(
        errors == 0
            && sendErrors == 0
            && receiveErrors == 0
            && (duration ? verified > 0 && watch.Elapsed.TotalSeconds >= size : verified == size)
    );
    Sample("pass");
}
catch (Exception ex)
{
    Fault(ex);
    Sample("FAIL");
    return 1;
}
finally
{
    TaskScheduler.UnobservedTaskException -= Observe;
}
return 0;

void Sample(string stage)
{
    process.Refresh();
    double t = watch.Elapsed.TotalSeconds;
    long count = Interlocked.Read(ref verified);
    long allocated = -1;
#if NET8_0
    allocated = GC.GetTotalAllocatedBytes(true) - baseline;
#endif
    Console.WriteLine(
        FormattableString.Invariant(
            $"{mode} {stage} n={count} sec={t:F3} rate={count / t:F1} cpuSec={(process.TotalProcessorTime - cpu).TotalSeconds:F3} wsMiB={process.WorkingSet64 / 1048576.0:F1} peakMiB={process.PeakWorkingSet64 / 1048576.0:F1} privateMiB={process.PrivateMemorySize64 / 1048576.0:F1} heapMiB={GC.GetTotalMemory(false) / 1048576.0:F1} threads={process.Threads.Count} handles={process.HandleCount} alloc={allocated} gc={GC.CollectionCount(0) - gen0}/{GC.CollectionCount(1) - gen1}/{GC.CollectionCount(2) - gen2} sendErrors={sendErrors} receiveErrors={receiveErrors} errors={errors}"
        )
    );
}
void Record(SocketStatistics stats)
{
    sendErrors += stats.SendFailures;
    receiveErrors += stats.ReceiveErrors;
}
void Fault(Exception ex)
{
    if (Interlocked.Increment(ref errors) <= 3)
        Console.Error.WriteLine(ex);
}
void Diagnose(object? sender, DiagnosticEventArgs e) => Fault(e.Error);
static void Require(bool ok)
{
    if (!ok)
        throw new InvalidOperationException("Validation failed");
}
async Task Until(Func<bool> ready)
{
    var timer = Stopwatch.StartNew();
    while (!ready())
    {
        if (errors != 0 || timer.Elapsed.TotalSeconds > 15)
            throw new TimeoutException(mode);
        await Task.Delay(1);
    }
}
#endregion

#region 低预算并发广播
async Task Budget()
{
    const int limit = 128;
    using var server = new TcpSocketServer(
        new TcpServerOptions(
            new IPEndPoint(IPAddress.Loopback, 0),
            new QueueOptions(8, QueueFullMode.Wait)
        )
        {
            MaxTotalSendBytes = limit,
        }
    );
    server.Diagnostic += Diagnose;
    await server.StartAsync();
    var peers = Enumerable
        .Range(0, 8)
        .Select(_ => new TcpClient(AddressFamily.InterNetwork))
        .ToArray();
    long sent = 0;
    long rejected = 0;
    void Inspect()
    {
        var s = server.Statistics;
        Require(
            s.SendQueueLength >= 0
                && s.SendQueueBytes >= 0
                && s.SendQueueBytes <= s.SendBufferBytes
                && s.SendBufferBytes <= s.PeakSendBufferBytes
                && s.PeakSendBufferBytes <= limit
        );
    }
    using var stop = new CancellationTokenSource();
    var monitor = Task.Run(async () =>
    {
        while (!stop.IsCancellationRequested)
        {
            Inspect();
            await Task.Delay(1);
        }
    });
    try
    {
        await Task.WhenAll(
            peers.Select(p => p.ConnectAsync(IPAddress.Loopback, server.LocalEndPoint!.Port))
        );
        await Until(() => server.SessionCount == peers.Length);
        var ids = peers
            .Select(p =>
                server
                    .Sessions.Single(s => s.Info.RemoteEndPoint.Equals(p.Client.LocalEndPoint))
                    .Info.Id
            )
            .ToArray();
        while (verified < size)
        {
            int count = (int)Math.Min(32, size - verified);
            var results = await Task.WhenAll(
                Enumerable
                    .Range(1, count)
                    .Select(i =>
                        Task.Run(async () =>
                        {
                            int length = i % 2 == 0 ? 8 : 64;
                            var data = Enumerable.Repeat((byte)i, length).ToArray();
                            var pending = server.BroadcastAsync(data);
                            data[0] = 0;
                            Inspect();
                            var replies = await pending;
                            Require(replies.Count == peers.Length);
                            foreach (var r in replies.Values)
                            {
                                if (r.Status == SendStatus.Sent)
                                {
                                    Require(r.BytesSent == length);
                                    Interlocked.Increment(ref sent);
                                }
                                else
                                {
                                    Require(r.Status == SendStatus.QueueFull && r.BytesSent == 0);
                                    Interlocked.Increment(ref rejected);
                                }
                            }
                            Inspect();
                            return replies;
                        })
                    )
            );
            // 并发调用没有预设顺序，按目标核对每个成功编号恰好收到一份完整数据。
            for (int j = 0; j < peers.Length; j++)
            {
                var expected = results.Select(r => r[ids[j]].BytesSent).ToArray();
                var bytes = new byte[expected.Sum()];
                for (int offset = 0; offset < bytes.Length; )
                {
                    int n = await peers[j]
                        .GetStream()
                        .ReadAsync(bytes, offset, bytes.Length - offset);
                    Require(n > 0);
                    offset += n;
                }
                for (int offset = 0; offset < bytes.Length; )
                {
                    int id = bytes[offset];
                    Require(id > 0 && id <= count && expected[id - 1] > 0);
                    int length = expected[id - 1];
                    expected[id - 1] = 0;
                    for (int k = 0; k < length; k++)
                        Require(bytes[offset++] == id);
                }
                Require(expected.All(n => n == 0));
            }
            Require(server.Statistics.SendBufferBytes == 0);
            Interlocked.Add(ref verified, count);
        }
        await server.StopAsync();
        var stats = server.Statistics;
        Require(
            stats is { SendBufferBytes: 0, SendQueueBytes: 0, SendQueueLength: 0 }
                && sent > 0
                && sent + rejected == (long)size * peers.Length
                && rejected == stats.RejectedSends
                && stats.SendBudgetRejections <= rejected
        );
        Console.WriteLine(
            $"sent={sent} rejected={rejected} budgetRejected={stats.SendBudgetRejections} peak={stats.PeakSendBufferBytes}"
        );
    }
    finally
    {
        stop.Cancel();
        foreach (var peer in peers)
            peer.Dispose();
        await monitor;
    }
}
#endregion

#region 随机分帧
void Split()
{
    var random = new Random(5027);
    var buffer = new byte[512];
    var decoder = new DelimiterFrameDecoder(new byte[] { 255, 254, 255 });
    for (int n = 0; n < size; n++)
    {
        var frames = Enumerable
            .Range(0, random.Next(3, 7))
            .Select(_ =>
                Enumerable.Range(0, random.Next(64)).Select(_ => (byte)random.Next(254)).ToArray()
            )
            .ToArray();
        var wire = frames.SelectMany(f => f.Concat(new byte[] { 255, 254, 255 })).ToArray();
        int end = 0,
            index = 0;
        for (int pos = 0; pos < wire.Length; )
        {
            // 第一块截断首帧，第二块至少包含前两帧的结束符。
            int chunk =
                pos == 0 ? random.Next(1, frames[0].Length + 3)
                : index == 0
                    ? random.Next(frames[0].Length + frames[1].Length + 6, wire.Length + 1) - pos
                : Math.Min(random.Next(1, 96), wire.Length - pos);
            Buffer.BlockCopy(wire, pos, buffer, end, chunk);
            pos += chunk;
            end += chunk;
            while (
                decoder.TryDecode(
                    new ArraySegment<byte>(buffer, 0, end),
                    out int used,
                    out var frame
                )
            )
            {
                Require(frame.SequenceEqual(frames[index++]));
                end -= used;
                Buffer.BlockCopy(buffer, used, buffer, 0, end);
            }
        }
        Require(end == 0 && index == frames.Length);
        Interlocked.Increment(ref verified);
    }
}
#endregion

#region 连接代次与并发接入
async Task Connections()
{
    int width = mode is "clients" or "ramp" ? size : 1;
    Require(width <= 500);
    using var server = new TcpSocketServer(
        new TcpServerOptions(new IPEndPoint(IPAddress.Loopback, 0), 512, maxSessions: 500)
    );
    server.Diagnostic += Diagnose;
    int delivered = 0;
    server.DataReceived += (_, e) =>
    {
        Require(e.Length == 1 && e.Data[0] == 42);
        Interlocked.Increment(ref delivered);
    };
    await server.StartAsync();
    var clients = Enumerable
        .Range(0, width)
        .Select(_ => new TcpSocketClient(
            new TcpClientOptions(
                server.LocalEndPoint!,
                reconnect: new ReconnectOptions(
                    mode == "recover" ? 1 : 0,
                    TimeSpan.FromMilliseconds(10)
                )
            )
        ))
        .ToArray();
    foreach (var c in clients)
        c.Diagnostic += Diagnose;
    try
    {
        if (mode == "recover")
        {
            await clients[0].ConnectAsync();
            await Until(() => server.SessionCount == 1);
        }
        for (int i = 0; i < size; i += width)
        {
            if (mode == "recover")
            {
                var old = clients[0].CurrentSession!.Id;
                await server.DisconnectAllAsync();
                await Until(() =>
                    clients[0].CurrentSession is { } s && s.Id != old && server.SessionCount == 1
                );
                Require(clients[0].Statistics.ReconnectAttempts == i + 1);
            }
            else
            {
                if (mode == "ramp")
                {
                    for (int start = 0; start < width; start += 50)
                    {
                        await Task.WhenAll(
                            clients.Skip(start).Take(50).Select(c => c.ConnectAsync())
                        );
                        await Until(() => server.SessionCount == Math.Min(width, start + 50));
                    }
                }
                else
                    await Task.WhenAll(clients.Select(c => c.ConnectAsync()));
                await Until(() => server.SessionCount == width);
            }
            await Task.WhenAll(
                clients.Select(async c =>
                    Require((await c.SendAsync(new byte[] { 42 })).Status == SendStatus.Sent)
                )
            );
            // 字节计数在解码前递增，等待业务交付后才能主动关闭会话。
            await Until(() => Volatile.Read(ref delivered) == i + width);
            Require(server.Statistics.BytesReceived == i + width);
            if (mode != "recover")
            {
                await Task.WhenAll(clients.Select(c => c.DisconnectAsync()));
                await Until(() => server.SessionCount == 0);
            }
            Interlocked.Add(ref verified, width);
        }
        await Task.WhenAll(clients.Select(c => c.DisconnectAsync()));
        await server.StopAsync();
        Record(server.Statistics);
        foreach (var c in clients)
            Record(c.Statistics);
        Require(server.SessionCount == 0 && server.Statistics.MessagesReceived == size);
    }
    finally
    {
        foreach (var c in clients)
            c.Dispose();
    }
}
#endregion

#region 有序传输与慢消费
async Task Transfer()
{
    bool concurrent = mode == "writers";
    Require(!concurrent || size <= 100);
    int length = mode == "large" ? 524288 : 8;
    using var server = new TcpSocketServer(
        new TcpServerOptions(
            new IPEndPoint(IPAddress.Loopback, 0),
            decoderFactory: () => new FixedLengthFrameDecoder(length)
        )
        {
            Messages = new MessageOptions
            {
                DataEvents = mode == "asyncslow" ? new DataEventOptions(16384, 1024 * 1024) : null,
            },
        }
    );
    server.Diagnostic += Diagnose;
    var seen = new bool[concurrent ? size : 0];
    server.DataReceived += (_, e) =>
    {
        if (mode is "slow" or "asyncslow")
            Thread.Sleep(2);
        byte[] data = e.Data;
        int id = BitConverter.ToInt32(data, 0);
        if (concurrent)
        {
            Require(!seen[id]);
            seen[id] = true;
        }
        else
            Require(id == unchecked((int)verified));
        for (int j = 4; j < data.Length; j++)
            Require(data[j] == (byte)(id + j));
        Interlocked.Increment(ref verified);
    };
    await server.StartAsync();
    using var client = new TcpSocketClient(new TcpClientOptions(server.LocalEndPoint!));
    client.Diagnostic += Diagnose;
    await client.ConnectAsync();
    long submitted = 0;
    async Task Send(long first, int count)
    {
        var data = new byte[count * length];
        for (int k = 0; k < count; k++)
        {
            int id = unchecked((int)(first + k));
            Buffer.BlockCopy(BitConverter.GetBytes(id), 0, data, k * length, 4);
            for (int j = 4; j < length; j++)
                data[k * length + j] = (byte)(id + j);
        }
        Require((await client.SendAsync(data)).Status == SendStatus.Sent);
    }
    if (concurrent)
    {
        var gate = new TaskCompletionSource<bool>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var tasks = Enumerable
            .Range(0, size)
            .Select(async i =>
            {
                await gate.Task;
                await Send(i, 1);
            })
            .ToArray();
        gate.SetResult(true);
        await Task.WhenAll(tasks);
        submitted = size;
    }
    else
    {
        var active = Stopwatch.StartNew();
        do
        {
            int batch =
                mode is "large" or "single" ? 1
                : duration ? 256
                : (int)Math.Min(256, size - submitted);
            await Send(submitted, batch);
            submitted += batch;
            if (duration || mode == "large")
                await Task.Delay(100);
            if (submitted - Interlocked.Read(ref verified) > 8192)
                await Until(() => Interlocked.Read(ref verified) == submitted);
        } while (duration ? active.Elapsed.TotalSeconds < size : submitted < size);
    }
    await Until(() => Interlocked.Read(ref verified) == submitted);
    await client.DisconnectAsync();
    await Until(() => server.SessionCount == 0);
    await server.StopAsync();
    Record(server.Statistics);
    Record(client.Statistics);
    Require(
        server.Statistics.MessagesReceived == submitted
            && server.Statistics.BytesReceived == submitted * length
            && client.Statistics.BytesSent == submitted * length
            && seen.All(x => x)
    );
}
#endregion

#region 变长帧与应答
async Task SizedFrames()
{
    int width = mode == "multi" ? 8 : 1;
    Require(size >= width);
    bool reply = mode == "response";
    static IFrameDecoder Decoder() => new LengthFieldFrameDecoder(0, 4, true);
    using var server = new TcpSocketServer(
        new TcpServerOptions(new IPEndPoint(IPAddress.Loopback, 0), decoderFactory: Decoder)
    );
    server.Diagnostic += Diagnose;
    int[] next = Enumerable.Range(0, width).ToArray();
    int published = 0;
    Task<SendResult>? echo = null;
    int Length(int id) =>
        (mode == "burst" || (mode == "alternate" && id % 2 == 0) || (mode == "tail" && id == 0))
            ? 524288
            : 12;
    server.DataReceived += (_, e) =>
    {
        var bytes = e.Data;
        int id = BitConverter.ToInt32(bytes, 4);
        Require(id >= 0 && id < size && id == next[id % width] && bytes.Length == Length(id));
        next[id % width] += width;
        for (int j = 8; j < bytes.Length; j++)
            Require(bytes[j] == (byte)(id + j));
        if (reply)
            Volatile.Write(ref echo, server.SendAsync(e.SessionId!.Value, bytes));
        Interlocked.Increment(ref verified);
    };
    await server.StartAsync();
    var clients = Enumerable
        .Range(0, width)
        .Select(_ => new TcpSocketClient(
            new TcpClientOptions(server.LocalEndPoint!, decoderFactory: Decoder)
            {
                Messages = new MessageOptions { PublishResponses = reply },
            }
        ))
        .ToArray();
    try
    {
        await Task.WhenAll(
            clients.Select(
                async (client, index) =>
                {
                    client.Diagnostic += Diagnose;
                    if (reply)
                        client.DataReceived += (_, e) =>
                        {
                            var copy = e.Data;
                            Require(BitConverter.ToInt32(copy, 4) == published);
                            copy[4] ^= 255;
                            Interlocked.Increment(ref published);
                        };
                    await client.ConnectAsync();
                    for (int id = index; id < size; id += width)
                    {
                        var bytes = new byte[Length(id)];
                        Buffer.BlockCopy(BitConverter.GetBytes(bytes.Length - 4), 0, bytes, 0, 4);
                        Buffer.BlockCopy(BitConverter.GetBytes(id), 0, bytes, 4, 4);
                        for (int j = 8; j < bytes.Length; j++)
                            bytes[j] = (byte)(id + j);
                        if (reply)
                        {
                            var response = await client.RequestAsync(
                                bytes,
                                e => BitConverter.ToInt32(e.Data, 4) == id,
                                TimeSpan.FromSeconds(5)
                            );
                            // 应答可能在发送端保存任务引用前到达。
                            await Until(() => Interlocked.Read(ref verified) > id);
                            Require(
                                response.Data.SequenceEqual(bytes)
                                    && (await Volatile.Read(ref echo)!).Status == SendStatus.Sent
                            );
                        }
                        else
                            Require((await client.SendAsync(bytes)).Status == SendStatus.Sent);
                    }
                }
            )
        );
        await Until(() =>
            Interlocked.Read(ref verified) == size
            && (!reply || Volatile.Read(ref published) == size)
        );
        if (mode == "tail")
        {
            // 保持连接，单独观察小帧阶段结束时仍被引用的接收缓存。
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
            Require(server.SessionCount == 1);
            Sample("connected");
        }
        await Task.WhenAll(clients.Select(c => c.DisconnectAsync()));
        await Until(() => server.SessionCount == 0);
        await server.StopAsync();
        Record(server.Statistics);
        foreach (var c in clients)
            Record(c.Statistics);
        Require(server.Statistics.MessagesReceived == size);
    }
    finally
    {
        foreach (var c in clients)
            c.Dispose();
    }
}
#endregion
