using System;

namespace Communication.Sockets;

/// <summary>
/// 为每个 TCP 连接启用独立的串行后台通知，容量仅计算等待中的帧
/// </summary>
public sealed class DataEventOptions
{
    #region Prop
    /// <summary>
    /// 等待通知的最大帧数
    /// </summary>
    public int Capacity { get; }

    /// <summary>
    /// 等待通知的载荷字节总上限
    /// </summary>
    public int MaxBytes { get; }

    /// <summary>
    /// 满载时只拒绝新通知并累计计数，默认断开连接并报告故障
    /// </summary>
    public bool RejectNewest { get; init; }
    #endregion

    #region Ctor
    /// <summary>
    /// 设置每条连接的两项硬上限
    /// </summary>
    /// <param name="capacity">正数帧数上限</param>
    /// <param name="maxBytes">正数字节上限</param>
    public DataEventOptions(int capacity, int maxBytes)
    {
        Capacity =
            capacity > 0 ? capacity : throw new ArgumentOutOfRangeException(nameof(capacity));
        MaxBytes =
            maxBytes > 0 ? maxBytes : throw new ArgumentOutOfRangeException(nameof(maxBytes));
    }
    #endregion
}
