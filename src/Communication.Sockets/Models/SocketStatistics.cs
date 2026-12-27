using System;

namespace Communication.Sockets;

/// <summary>
/// 通信量快照
/// </summary>
public sealed class SocketStatistics
{
    #region Prop
    /// <summary>
    /// 本地套接字累计接受的字节数
    /// </summary>
    public long BytesSent { get; }

    /// <summary>
    /// 从套接字读取的累计字节数，含帧头
    /// </summary>
    public long BytesReceived { get; }

    /// <summary>
    /// 因队列已满而拒绝的累计请求数
    /// </summary>
    public long RejectedSends { get; }
    #endregion


    #region Ctor
    /// <summary>
    /// 创建通信量快照
    /// </summary>
    /// <param name="bytesSent">本地套接字累计接受的字节数</param>
    /// <param name="bytesReceived">从套接字读取的累计字节数，含帧头</param>
    /// <param name="rejectedSends">因队列已满而拒绝的累计请求数</param>
    public SocketStatistics(long bytesSent, long bytesReceived, long rejectedSends)
    {
        if (bytesSent < 0)
            throw new ArgumentOutOfRangeException(nameof(bytesSent));
        if (bytesReceived < 0)
            throw new ArgumentOutOfRangeException(nameof(bytesReceived));
        if (rejectedSends < 0)
            throw new ArgumentOutOfRangeException(nameof(rejectedSends));
        BytesSent = bytesSent;
        BytesReceived = bytesReceived;
        RejectedSends = rejectedSends;
    }
    #endregion
}
