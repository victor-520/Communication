using System;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;

namespace Communication.Sockets;

/// <summary>
/// 集中处理双目标下的地址解析、建连取消和等待中断
/// </summary>
internal static class SocketPlatform
{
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
