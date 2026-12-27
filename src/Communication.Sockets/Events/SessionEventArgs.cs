using System;

namespace Communication.Sockets;

/// <summary>
/// 服务端会话变更通知
/// </summary>
public sealed class SessionEventArgs : EventArgs
{
    #region Prop
    /// <summary>
    /// 本次接入或离开的会话
    /// </summary>
    public ITcpSession Session { get; }
    #endregion


    #region Ctor
    /// <summary>
    /// 创建服务端会话变更通知
    /// </summary>
    /// <param name="session">本次接入或离开的会话</param>
    public SessionEventArgs(ITcpSession session)
    {
        Session = session ?? throw new ArgumentNullException(nameof(session));
    }
    #endregion
}
