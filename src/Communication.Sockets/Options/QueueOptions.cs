using System;

namespace Communication.Sockets;

/// <summary>
/// 单条发送通道的不可变配置
/// </summary>
public sealed class QueueOptions
{
    #region Prop
    /// <summary>
    /// 最大排队请求数，须为正数，不含正在写入的请求，默认 128
    /// </summary>
    public int Capacity { get; }

    /// <summary>
    /// 满载策略，默认 QueueFullMode.Reject
    /// </summary>
    public QueueFullMode FullMode { get; }

    /// <summary>
    /// 排队和写入的总期限，范围为 1 至 2147483647 毫秒，默认 5 秒
    /// </summary>
    public TimeSpan SendTimeout { get; }

    /// <summary>
    /// 单条通道的队列字节上限，默认 16 MiB，单条请求也不能超过此值
    /// </summary>
    public int MaxQueuedBytes { get; }
    #endregion


    #region Ctor
    /// <summary>
    /// 创建单条发送通道配置
    /// </summary>
    /// <param name="capacity">最大排队请求数，须为正数，不含正在写入的请求，默认 128</param>
    /// <param name="fullMode">满载策略，默认 QueueFullMode.Reject</param>
    /// <param name="sendTimeout">排队和写入的总期限，范围为 1 至 2147483647 毫秒，默认 5 秒</param>
    /// <param name="maxQueuedBytes">最大排队字节数，须为正数</param>
    public QueueOptions(
        int capacity = 128,
        QueueFullMode fullMode = QueueFullMode.Reject,
        TimeSpan? sendTimeout = null,
        int maxQueuedBytes = 16 * 1024 * 1024
    )
    {
        if (capacity <= 0)
            throw new ArgumentOutOfRangeException(nameof(capacity));
        Capacity = capacity;
        if (maxQueuedBytes <= 0)
            throw new ArgumentOutOfRangeException(nameof(maxQueuedBytes));
        MaxQueuedBytes = maxQueuedBytes;
        if (!Enum.IsDefined(typeof(QueueFullMode), fullMode))
            throw new ArgumentOutOfRangeException(nameof(fullMode));
        FullMode = fullMode;
        SendTimeout = Guard.Duration(sendTimeout ?? TimeSpan.FromSeconds(5), nameof(sendTimeout));
    }
    #endregion
}
