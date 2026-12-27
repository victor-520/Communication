using System;
using System.Net;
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
    /// 启动写循环后发布上线事件，再串行读取原始块
    /// </summary>
    /// <param name="socket">本次连接</param>
    /// <param name="queue">独立发送队列</param>
    /// <param name="info">原始身份</param>
    /// <param name="traffic">会话统计</param>
    /// <param name="opened">上线通知入口</param>
    /// <param name="dispatch">接收事件入口</param>
    /// <param name="token">本次停止令牌</param>
    /// <returns>两个循环和所有发送请求退出的任务</returns>
    internal static async Task RunAsync(
        Socket socket,
        SendQueue queue,
        SessionInfo info,
        Traffic traffic,
        Func<Task> opened,
        Action<DataReceivedEventArgs> dispatch,
        CancellationToken token
    )
    {
        var send = queue.RunAsync();
        var receive = ReceiveAsync(socket, info, traffic, opened, dispatch, token);
        await Task.WhenAny(send, receive).ConfigureAwait(false);
        queue.Close();
        try
        {
            await Task.WhenAll(send, receive).ConfigureAwait(false);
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
    /// <param name="opened">上线通知入口</param>
    /// <param name="dispatch">原始块分发入口</param>
    /// <param name="token">本次停止令牌</param>
    /// <returns>读端退出任务</returns>
    private static async Task ReceiveAsync(
        Socket socket,
        SessionInfo info,
        Traffic traffic,
        Func<Task> opened,
        Action<DataReceivedEventArgs> dispatch,
        CancellationToken token
    )
    {
        await opened().ConfigureAwait(false);
        var buffer = new byte[16384];
        while (!token.IsCancellationRequested)
        {
            int count = await socket
                .ReceiveAsync(new ArraySegment<byte>(buffer), SocketFlags.None)
                .ConfigureAwait(false);
            if (count == 0)
                return;
            traffic.Received(count);
            if (token.IsCancellationRequested)
                return;
            dispatch(new DataReceivedEventArgs(buffer, count, info.RemoteEndPoint, info.Id));
        }
    }

    #endregion
}
