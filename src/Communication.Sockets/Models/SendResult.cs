using System;

namespace Communication.Sockets;

/// <summary>
/// 本地发送结果
/// </summary>
public sealed class SendResult
{
    #region Prop
    /// <summary>
    /// 本地写入或拒绝状态
    /// </summary>
    public SendStatus Status { get; }

    /// <summary>
    /// 本地已接受的字节数，拒绝时为零
    /// </summary>
    public int BytesSent { get; }

    /// <summary>
    /// 结果未知时记录中断原因，其他情况与 Status 相同
    /// </summary>
    public SendStatus Reason { get; }

    /// <summary>
    /// 写入失败的原始异常或发送预算拒绝的具体原因，无异常时为空
    /// </summary>
    public Exception? Error { get; }
    #endregion


    #region Ctor
    /// <summary>
    /// 创建本地发送结果
    /// </summary>
    /// <param name="status">本地写入或拒绝状态</param>
    /// <param name="bytesSent">本地已接受的字节数，拒绝时为零</param>
    public SendResult(SendStatus status, int bytesSent)
        : this(status, bytesSent, status, null) { }

    /// <summary>
    /// 保留写入进度和中断原因
    /// </summary>
    /// <param name="status">终态</param>
    /// <param name="bytesSent">已确认写入量</param>
    /// <param name="reason">中断原因</param>
    /// <param name="error">原始异常</param>
    internal SendResult(SendStatus status, int bytesSent, SendStatus reason, Exception? error)
    {
        Reason = reason;
        Error = error;
        if (!Enum.IsDefined(typeof(SendStatus), status))
            throw new ArgumentOutOfRangeException(nameof(status));
        if (
            bytesSent < 0
            || (status != SendStatus.Sent && status != SendStatus.Unknown && bytesSent != 0)
        )
            throw new ArgumentOutOfRangeException(nameof(bytesSent));
        Status = status;
        BytesSent = bytesSent;
    }
    #endregion
}
