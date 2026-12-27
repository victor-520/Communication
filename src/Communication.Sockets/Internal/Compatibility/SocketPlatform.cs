using System;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;

namespace Communication.Sockets;

/// <summary>
/// 集中处理双目标下的收发、地址解析、建连取消和等待中断
/// </summary>
internal static class SocketPlatform
{
    #region TCP 分段收发
    /// <summary>
    /// 将一次读取限制在当前套接字及其有效缓冲区内
    /// </summary>
    /// <param name="socket">会话独占的套接字</param>
    /// <param name="target">剩余可写区间</param>
    /// <returns>实际读取字节数，零表示远端结束</returns>
    internal static Task<int> ReceiveAsync(Socket socket, ArraySegment<byte> target)
    {
#if NET472
        // 桌面 CLR 高频换连接时，任务扩展路径会持续留存会话缓冲区。
        return Task<int>.Factory.FromAsync(
            (callback, state) =>
                socket.BeginReceive(
                    target.Array!,
                    target.Offset,
                    target.Count,
                    SocketFlags.None,
                    callback,
                    state
                ),
            socket.EndReceive,
            null
        );
#else
        return socket.ReceiveAsync(target, SocketFlags.None);
#endif
    }

    /// <summary>
    /// 提交一个 TCP 片段，短写由发送队列续传
    /// </summary>
    /// <param name="socket">会话独占的套接字</param>
    /// <param name="source">本次提交的字节区间</param>
    /// <returns>本次实际写入字节数</returns>
    internal static Task<int> SendAsync(Socket socket, ArraySegment<byte> source)
    {
#if NET472
        return Task<int>.Factory.FromAsync(
            (callback, state) =>
                socket.BeginSend(
                    source.Array!,
                    source.Offset,
                    source.Count,
                    SocketFlags.None,
                    callback,
                    state
                ),
            socket.EndSend,
            null
        );
#else
        return socket.SendAsync(source, SocketFlags.None);
#endif
    }
    #endregion

    #region 连接建立
    /// <summary>
    /// 按解析顺序尝试各地址，每次失败均销毁原套接字
    /// </summary>
    /// <param name="options">客户端配置</param>
    /// <param name="token">覆盖解析与所有地址尝试的令牌</param>
    /// <returns>调用方负责释放的已连接套接字</returns>
    internal static async Task<Socket> ConnectAsync(
        TcpClientOptions options,
        CancellationToken token
    )
    {
        token.ThrowIfCancellationRequested();
        IPAddress[] addresses;
        if (IPAddress.TryParse(options.Host, out var ip))
            addresses = new[] { ip };
        else
        {
#if NET472
            var lookup = Dns.GetHostAddressesAsync(options.Host);
            await WaitAsync(lookup, token).ConfigureAwait(false);
            addresses = await lookup.ConfigureAwait(false);
#else
            addresses = await Dns.GetHostAddressesAsync(options.Host, token).ConfigureAwait(false);
#endif
        }
        Exception? last = null;
        foreach (var address in addresses)
        {
            token.ThrowIfCancellationRequested();
            Socket? socket = null;
            try
            {
                socket = new Socket(address.AddressFamily, SocketType.Stream, ProtocolType.Tcp);
                socket.NoDelay = options.NoDelay;
                socket.SetSocketOption(
                    SocketOptionLevel.Socket,
                    SocketOptionName.KeepAlive,
                    options.KeepAlive
                );
                var endpoint = new IPEndPoint(address, options.Port);
#if NET472
                using (token.Register(socket.Dispose))
                {
                    await socket.ConnectAsync(endpoint).ConfigureAwait(false);
                }
#else
                await socket.ConnectAsync(endpoint, token).ConfigureAwait(false);
#endif
                token.ThrowIfCancellationRequested();
                return socket;
            }
            catch (Exception ex)
            {
                socket?.Dispose();
                token.ThrowIfCancellationRequested();
                last = ex;
            }
        }
        throw last ?? new SocketException((int)SocketError.HostNotFound);
    }
    #endregion


    #region 数据报选项
    /// <summary>
    /// 仅按显式配置开放广播发送
    /// </summary>
    /// <param name="socket">已绑定的 UDP 套接字</param>
    /// <param name="options">数据报配置</param>
    internal static void ConfigureDatagram(Socket socket, UdpOptions options)
    {
        if (options.EnableBroadcast)
            socket.EnableBroadcast = true;
    }
    #endregion


    #region 取消等待
    /// <summary>
    /// 只取消等待，旧框架下观察无法中止的解析任务的迟到异常
    /// </summary>
    /// <param name="task">原始任务</param>
    /// <param name="token">等待令牌</param>
    /// <returns>原操作完成或等待取消的任务</returns>
    internal static async Task WaitAsync(Task task, CancellationToken token)
    {
#if NET472
        if (!task.IsCompleted && token.CanBeCanceled)
        {
            var canceled = new TaskCompletionSource<bool>(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            using (token.Register(() => canceled.TrySetResult(true)))
            {
                if (await Task.WhenAny(task, canceled.Task).ConfigureAwait(false) != task)
                {
                    _ = task.ContinueWith(
                        t =>
                        {
                            _ = t.Exception;
                        },
                        CancellationToken.None,
                        TaskContinuationOptions.OnlyOnFaulted
                            | TaskContinuationOptions.ExecuteSynchronously,
                        TaskScheduler.Default
                    );
                    token.ThrowIfCancellationRequested();
                }
            }
        }
        await task.ConfigureAwait(false);
#else
        await task.WaitAsync(token).ConfigureAwait(false);
#endif
    }
    #endregion
}
