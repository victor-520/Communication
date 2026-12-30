using System;

namespace Communication.Sockets;

/// <summary>
/// 通信量快照
/// </summary>
public sealed class SocketStatistics
{
    #region Prop
    /// <summary>
    /// 已占用请求容量的业务请求总数，含未结束请求
    /// </summary>
    public long Requests { get; internal init; }

    /// <summary>
    /// 已成功返回匹配帧的请求数
    /// </summary>
    public long SuccessfulRequests { get; internal init; }

    /// <summary>
    /// 超过请求总期限的次数
    /// </summary>
    public long TimedOutRequests { get; internal init; }

    /// <summary>
    /// 调用方取消的业务请求数
    /// </summary>
    public long CanceledRequests { get; internal init; }

    /// <summary>
    /// 已准入后因断线、校验或发送等原因失败的请求数
    /// </summary>
    public long FailedRequests { get; internal init; }

    /// <summary>
    /// 占用请求容量的未结束请求数，含串行候位
    /// </summary>
    public long PendingRequests { get; internal init; }

    /// <summary>
    /// 最近一次成功请求耗时，含排队，无样本为零
    /// </summary>
    public TimeSpan LastResponseTime { get; internal init; }

    /// <summary>
    /// 全部成功请求的平均耗时，含排队，无样本为零
    /// </summary>
    public TimeSpan AverageResponseTime { get; internal init; }

    /// <summary>
    /// 成功请求的最大耗时，含排队，无样本为零
    /// </summary>
    public TimeSpan MaxResponseTime { get; internal init; }

    /// <summary>
    /// 候位和排队消息总数的历史峰值
    /// </summary>
    public long PeakSendQueueLength { get; internal init; }

    /// <summary>
    /// 候位和排队字节总数的历史峰值，不含在途写入
    /// </summary>
    public long PeakSendQueueBytes { get; internal init; }

    /// <summary>
    /// 接收缓存中待消费帧数的历史峰值
    /// </summary>
    public long PeakReceiveQueueLength { get; internal init; }

    /// <summary>
    /// 异步数据事件等待帧数的历史峰值
    /// </summary>
    public long PeakPendingDataEvents { get; internal init; }

    /// <summary>
    /// 发送结果的中断原因为超时的次数，含结果未知
    /// </summary>
    public long TimedOutSends { get; internal init; }

    /// <summary>
    /// 发送结果的中断原因为取消的次数，含结果未知
    /// </summary>
    public long CanceledSends { get; internal init; }

    /// <summary>
    /// 关闭队列时清除的尚未开始写入的消息数
    /// </summary>
    public long DiscardedSends { get; internal init; }

    /// <summary>
    /// 首次建立 TCP 会话的 UTC 时间，尚未连接时为空
    /// </summary>
    public DateTimeOffset? FirstConnectedAt { get; internal init; }

    /// <summary>
    /// 最近建立 TCP 会话的 UTC 时间，尚未连接时为空
    /// </summary>
    public DateTimeOffset? LastConnectedAt { get; internal init; }

    /// <summary>
    /// 最近结束 TCP 会话的 UTC 时间，尚未断开时为空
    /// </summary>
    public DateTimeOffset? LastDisconnectedAt { get; internal init; }

    /// <summary>
    /// 最近一次会话结束原因，尚未断开时为空，不含业务内容
    /// </summary>
    public string? LastDisconnectReason { get; internal init; }

    /// <summary>
    /// 已结束的 TCP 会话数，含主动停止
    /// </summary>
    public long Disconnects { get; internal init; }

    /// <summary>
    /// 自动连接尝试中成功建立会话的次数
    /// </summary>
    public long ReconnectSuccesses { get; internal init; }

    /// <summary>
    /// 自动连接尝试失败次数，不含主动取消
    /// </summary>
    public long ReconnectFailures { get; internal init; }

    /// <summary>
    /// 最近一次完整提交消息或数据报的 UTC 时间，无记录时为空
    /// </summary>
    public DateTimeOffset? LastSentAt { get; internal init; }

    /// <summary>
    /// 最近一次套接字读取成功的 UTC 时间，含未解码数据，无记录时为空
    /// </summary>
    public DateTimeOffset? LastReceivedAt { get; internal init; }

    /// <summary>
    /// 因解码失败结束的会话数，含远端关闭时的残帧
    /// </summary>
    public long DecodeFailures { get; internal init; }

    /// <summary>
    /// 因半包空闲或组帧总期限超时结束的会话数
    /// </summary>
    public long FrameTimeouts { get; internal init; }

    /// <summary>
    /// 已发送且收到有效应答的心跳轮数
    /// </summary>
    public long HeartbeatSuccesses { get; internal init; }

    /// <summary>
    /// 已发送且等待有效心跳应答超时的轮数，不含解析异常
    /// </summary>
    public long HeartbeatFailures { get; internal init; }

    /// <summary>
    /// 确认迟到或重复的隔离响应及无法匹配的心跳响应帧数
    /// </summary>
    public long UnexpectedResponses { get; internal init; }

    /// <summary>
    /// 事件订阅者或请求及心跳协议回调抛出异常的次数，含诊断订阅者
    /// </summary>
    public long CallbackErrors { get; internal init; }

    /// <summary>
    /// 按系统计时粒度估算同步耗时达到 100 毫秒的事件订阅者调用次数，含诊断事件
    /// </summary>
    public long SlowCallbacks { get; internal init; }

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
