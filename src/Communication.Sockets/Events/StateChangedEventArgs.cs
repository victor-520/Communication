using System;

namespace Communication.Sockets;

/// <summary>
/// 生命周期状态变化通知
/// </summary>
public sealed class StateChangedEventArgs : EventArgs
{
    #region Prop
    /// <summary>
    /// 切换前的状态
    /// </summary>
    public ConnectionState Previous { get; }

    /// <summary>
    /// 切换后的状态
    /// </summary>
    public ConnectionState Current { get; }

    /// <summary>
    /// 关联的 TCP 会话标识，无关联时为空
    /// </summary>
    public Guid? SessionId { get; }
    #endregion


    #region Ctor
    /// <summary>
    /// 创建生命周期状态变化通知
    /// </summary>
    /// <param name="previous">切换前的状态</param>
    /// <param name="current">切换后的状态</param>
    /// <param name="sessionId">关联的 TCP 会话标识，无关联时为空</param>
    public StateChangedEventArgs(
        ConnectionState previous,
        ConnectionState current,
        Guid? sessionId = null
    )
    {
        if (!Enum.IsDefined(typeof(ConnectionState), previous))
            throw new ArgumentOutOfRangeException(nameof(previous));
        if (!Enum.IsDefined(typeof(ConnectionState), current))
            throw new ArgumentOutOfRangeException(nameof(current));
        if (previous == current)
            throw new ArgumentException("状态未变化。", nameof(current));
        if (sessionId == Guid.Empty)
            throw new ArgumentException("会话标识无效。", nameof(sessionId));
        Previous = previous;
        Current = current;
        SessionId = sessionId;
    }
    #endregion
}
