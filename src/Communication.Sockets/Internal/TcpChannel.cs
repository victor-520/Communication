using System;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;

namespace Communication.Sockets;

/// <summary>
/// 每次 TCP 连接独占读写循环，接收缓存及后续解码状态限定在本次运行内
/// </summary>
internal static class TcpChannel
{
    #region 双向传输
    /// <summary>
    /// 启动写循环后发布上线事件，再串行读取完整帧
    /// </summary>
    /// <param name="socket">本次连接</param>
    /// <param name="queue">独立发送队列</param>
    /// <param name="info">原始身份</param>
    /// <param name="traffic">会话统计</param>
    /// <param name="opened">上线通知入口</param>
    /// <param name="dispatch">接收事件入口</param>
    /// <param name="router">会话请求及消息入口</param>
    /// <param name="factory">每次连接调用一次的分帧工厂</param>
    /// <param name="limit">待解析缓存上限</param>
    /// <param name="messages">每会话的分帧期限及长度约束</param>
    /// <param name="report">会话诊断入口</param>
    /// <param name="token">本次停止令牌</param>
    /// <returns>读写循环、可选心跳及所有发送请求退出的任务</returns>
    internal static async Task RunAsync(
        Socket socket,
        SendQueue queue,
        SessionInfo info,
        Traffic traffic,
        Func<Task> opened,
        Action<DataReceivedEventArgs> dispatch,
        MessageRouter router,
        Func<IFrameDecoder>? factory,
        int limit,
        MessageOptions messages,
        Action<CommunicationException> report,
        CancellationToken token
    )
    {
        var send = queue.RunAsync();
        using var registration = token.Register(router.Close);
        var opening = opened();
        var monitor = router.MonitorAsync(opening, report);
        var receive = ReceiveAsync(
            socket,
            info,
            traffic,
            opening,
            dispatch,
            router,
            factory,
            Math.Min(limit, messages.MaxFrameLength),
            messages,
            report,
            token
        );
        if (monitor.Status == TaskStatus.RanToCompletion)
        {
            await Task.WhenAny(send, receive).ConfigureAwait(false);
        }
        else
        {
            await Task.WhenAny(send, receive, monitor).ConfigureAwait(false);
        }
        router.Close();
        try
        {
            await Task.WhenAll(send, receive, monitor).ConfigureAwait(false);
        }
        catch (Exception) when (monitor.IsFaulted)
        {
            await monitor.ConfigureAwait(false);
        }
        catch (Exception) when (send.IsFaulted)
        {
            // 套接字关闭也可能令读取失败，优先保留原始写入故障。
            await send.ConfigureAwait(false);
        }
    }

    /// <summary>
    /// 等待上线通知并按接收顺序交付独立副本
    /// </summary>
    /// <param name="socket">本次连接</param>
    /// <param name="info">会话身份</param>
    /// <param name="traffic">接收统计</param>
    /// <param name="opening">上线通知任务</param>
    /// <param name="dispatch">完整帧分发入口</param>
    /// <param name="router">会话请求及消息入口</param>
    /// <param name="factory">每次连接调用一次的分帧工厂</param>
    /// <param name="limit">单帧及待解析缓存的共同上限</param>
    /// <param name="messages">每会话的分帧期限及长度约束</param>
    /// <param name="report">会话诊断入口</param>
    /// <param name="token">本次停止令牌</param>
    /// <returns>读端退出任务</returns>
    private static async Task ReceiveAsync(
        Socket socket,
        SessionInfo info,
        Traffic traffic,
        Task opening,
        Action<DataReceivedEventArgs> dispatch,
        MessageRouter router,
        Func<IFrameDecoder>? factory,
        int limit,
        MessageOptions messages,
        Action<CommunicationException> report,
        CancellationToken token
    )
    {
        await opening.ConfigureAwait(false);

        IFrameDecoder decoder;
        try
        {
            decoder =
                factory == null ? new RawFrameDecoder() : factory() ?? throw new FormatException();
        }
        catch (Exception)
        {
            throw InvalidFrame();
        }
        using var deadline =
            messages.FrameIdleTimeout.HasValue || messages.FrameAssemblyTimeout.HasValue
                ? new FrameDeadline(messages, router)
                : null;
        const int readSize = 16384;
        const int retainedSize = 2 * readSize;
        int smallReads = 0;
        var buffer = new byte[Math.Min(limit, readSize)];
        int end = 0;
        var remote = info.RemoteEndPoint;
        while (!token.IsCancellationRequested)
        {
            int count;
            try
            {
                count = await SocketPlatform
                    .ReceiveAsync(
                        socket,
                        new ArraySegment<byte>(buffer, end, Math.Min(readSize, buffer.Length - end))
                    )
                    .ConfigureAwait(false);
            }
            finally
            {
                // 定时关闭套接字在不同框架上可能表现为 EOF 或读取异常。
                deadline?.EndRead();
            }
            if (count == 0)
            {
                if (end != 0)
                    throw InvalidFrame();
                return;
            }
            bool newFrame = end == 0;
            traffic.Received(count);
            end += count;
            int start = 0;
            while (start < end && !token.IsCancellationRequested)
            {
                ArraySegment<byte> frame;
                int consumed;
                try
                {
                    bool ok = decoder.TryDecode(
                        new ArraySegment<byte>(buffer, start, end - start),
                        out consumed,
                        out frame
                    );
                    if (!ok)
                    {
                        if (consumed != 0 || frame.Array != null || end - start == limit)
                            throw new FormatException();
                        break;
                    }
                    if (
                        consumed <= 0
                        || consumed > end - start
                        || frame.Array != buffer
                        || frame.Offset < start
                        || frame.Offset + frame.Count > start + consumed
                    )
                        throw new FormatException();
                }
                catch (Exception)
                {
                    throw InvalidFrame();
                }
                start += consumed;
                router.Route(
                    new DataReceivedEventArgs(
                        buffer,
                        frame.Count,
                        remote,
                        info.Id,
                        frame.Offset,
                        privateSnapshot: true
                    ),
                    report,
                    dispatch
                );
            }
            // 每轮只移动未完成的尾帧，长帧按倍数扩容。
            end -= start;
            if (end > 0)
                deadline?.Arm(newFrame || start != 0, end);
            // 按读取轮次计数，单批粘包不会触发缩容。长帧组装期间重置。
            if (buffer.Length >= 128 * 1024)
            {
                smallReads = start > 0 && start + end <= retainedSize ? smallReads + 1 : 0;
                if (smallReads == 64)
                {
                    // 解码已结束，只迁移有效尾帧，保留下一次读取的空间。
                    var smaller = new byte[retainedSize];
                    Buffer.BlockCopy(buffer, start, smaller, 0, end);
                    buffer = smaller;
                    smallReads = 0;
                    continue;
                }
            }
            if (end > 0 && start != 0)
                Buffer.BlockCopy(buffer, start, buffer, 0, end);
            if (end == buffer.Length)
                Array.Resize(ref buffer, (int)Math.Min(limit, 2L * end));
        }
    }

    /// <summary>
    /// 隐藏第三方解码器异常中可能包含的载荷
    /// </summary>
    /// <returns>统一的分帧错误</returns>
    private static CommunicationException InvalidFrame() =>
        new(CommunicationError.Decode, "帧格式或长度无效，或远端关闭时仍有残帧。");
    #endregion
}
