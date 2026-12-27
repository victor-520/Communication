namespace Communication.Sockets;

/// <summary>
/// 通信故障发生的环节
/// </summary>
public enum CommunicationError
{
    /// <summary>
    /// 建立连接失败
    /// </summary>
    Connect = 0,

    /// <summary>
    /// 本地绑定或监听失败
    /// </summary>
    Bind = 1,

    /// <summary>
    /// 接受连接失败
    /// </summary>
    Accept = 2,

    /// <summary>
    /// 接收数据失败
    /// </summary>
    Receive = 3,

    /// <summary>
    /// 发送数据失败，可能已有部分字节提交
    /// </summary>
    Send = 4,

    /// <summary>
    /// 帧内容无效或超过限制
    /// </summary>
    Decode = 5,

    /// <summary>
    /// 事件订阅者同步抛出异常
    /// </summary>
    Callback = 6,

    /// <summary>
    /// 应用层心跳连续失败
    /// </summary>
    Heartbeat = 7,
}
