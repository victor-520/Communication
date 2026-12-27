namespace Communication.Sockets;

/// <summary>
/// 本次发送的本地处理结果
/// </summary>
public enum SendStatus
{
    /// <summary>
    /// 全部字节已交给本地套接字，对端处理情况未知
    /// </summary>
    Sent = 0,

    /// <summary>
    /// 队列已满，未提交任何字节
    /// </summary>
    QueueFull = 1,

    /// <summary>
    /// 未激活或原会话已结束，未提交任何字节
    /// </summary>
    Unavailable = 2,

    /// <summary>
    /// 已进入发送队列，尚无最终写入结论
    /// </summary>
    Queued = 3,

    /// <summary>
    /// 期限已到，未开始写入
    /// </summary>
    TimedOut = 4,

    /// <summary>
    /// 调用方取消，未开始写入
    /// </summary>
    Canceled = 5,

    /// <summary>
    /// 确认未写入且发送失败
    /// </summary>
    Failed = 6,

    /// <summary>
    /// 发生部分写入或无法确认写入结果，禁止自动重发
    /// </summary>
    Unknown = 7,
}
