namespace Communication.Sockets;

/// <summary>
/// 服务端会话空闲计时的重置条件
/// </summary>
public enum SessionIdleMode
{
    /// <summary>
    /// 仅收到远端字节时重置，包括未收齐的帧
    /// </summary>
    ReceiveOnly = 0,

    /// <summary>
    /// 收到字节或成功提交整条发送时重置，本地提交不能证明远端已处理
    /// </summary>
    Bidirectional = 1,
}
