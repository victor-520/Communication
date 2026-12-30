using System;

namespace Communication.Sockets;

/// <summary>
/// 通信量快照
/// </summary>
public sealed class SocketStatistics
{
    #region Prop
    /// <summary>
    /// 因容量限制而拒绝的数据事件帧数
    /// </summary>
    public long RejectedDataEvents { get; internal init; }

    /// <summary>
    /// 连接关闭时清除的待通知帧数
    /// </summary>
    public long DiscardedDataEvents { get; internal init; }

    /// <summary>
    /// 当前等待通知的帧数，不含执行中的回调
    /// </summary>
    public long PendingDataEvents { get; internal init; }

    /// <summary>
    /// 尚未退出的数据分发线程数，包含旧连接仍在执行的回调
    /// </summary>
    public long DataEventWorkers { get; internal init; }

    /// <summary>
    /// 等待发送的消息数，含候位区，不含写入中的消息
    /// </summary>
    public long SendQueueLength { get; internal init; }

    /// <summary>
    /// 正式队列和候位区的有效载荷字节数，不含在途写入
    /// </summary>
    public long SendQueueBytes { get; internal init; }

    /// <summary>
    /// 从复制前预留到最终释放的发送字节数，含在途写入，服务端汇总所有会话
    /// </summary>
    public long SendBufferBytes { get; internal init; }

    /// <summary>
    /// 当前统计对象生命周期内发送占用的最高字节数
    /// </summary>
    public long PeakSendBufferBytes { get; internal init; }

    /// <summary>
    /// 因共享预算或会话份额不足而拒绝的次数，包含在 RejectedSends 中
    /// </summary>
    public long SendBudgetRejections { get; internal init; }

    /// <summary>
    /// 完整接收帧或数据报数量
    /// </summary>
    public long MessagesReceived { get; internal init; }

    /// <summary>
    /// 写入失败或结果未知的次数
    /// </summary>
    public long SendFailures { get; internal init; }

    /// <summary>
    /// 接收或解码故障次数
    /// </summary>
    public long ReceiveErrors { get; internal init; }

    /// <summary>
    /// 实际发起的自动重连次数
    /// </summary>
    public long ReconnectAttempts { get; internal init; }

    /// <summary>
    /// 接收队列因容量不足丢弃的帧数
    /// </summary>
    public long DroppedMessages { get; internal init; }

    /// <summary>
    /// 当前接收队列消息数
    /// </summary>
    public long ReceiveQueueLength { get; internal init; }

    /// <summary>
    /// 当前连接的持续时间，非活动连接及汇总统计为零
    /// </summary>
    public TimeSpan ConnectedDuration { get; internal init; }

    /// <summary>
    /// 当前在线的 TCP 客户端数量
    /// </summary>
    public int ClientCount { get; internal init; }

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
