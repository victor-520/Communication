using System;

namespace Communication.Sockets;

/// <summary>
/// 后台故障通知
/// </summary>
public sealed class DiagnosticEventArgs : EventArgs
{
    #region Prop
    /// <summary>
    /// 故障所属的处理阶段，具体错误类别和原因见 Error
    /// </summary>
    public string Stage =>
        Error.Error switch
        {
            CommunicationError.Connect or CommunicationError.Bind or CommunicationError.Accept =>
                "Connection",
            CommunicationError.FrameAssemblyTimeout
            or CommunicationError.FrameIdleTimeout
            or CommunicationError.Decode => "Framing",
            CommunicationError.Heartbeat or CommunicationError.HeartbeatQueue => "Heartbeat",
            CommunicationError.Callback or CommunicationError.DataEventCapacity => "Dispatch",
            CommunicationError.SessionIdleTimeout => "Session",
            _ => Error.Error.ToString(),
        };

    /// <summary>
    /// 保留原始异常和失败环节的故障信息
    /// </summary>
    public CommunicationException Error { get; }

    /// <summary>
    /// 发生故障的 TCP 会话标识，无关联时为空
    /// </summary>
    public Guid? SessionId { get; }
    #endregion


    #region Ctor
    /// <summary>
    /// 创建后台故障通知
    /// </summary>
    /// <param name="error">保留原始异常和失败环节的故障信息</param>
    /// <param name="sessionId">发生故障的 TCP 会话标识，无关联时为空</param>
    public DiagnosticEventArgs(CommunicationException error, Guid? sessionId = null)
    {
        if (sessionId == Guid.Empty)
            throw new ArgumentException("会话标识无效。", nameof(sessionId));
        Error = error ?? throw new ArgumentNullException(nameof(error));
        SessionId = sessionId;
    }
    #endregion
}
