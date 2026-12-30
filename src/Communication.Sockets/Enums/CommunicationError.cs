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
    /// 事件订阅者或协议回调异常
    /// </summary>
    Callback = 6,

    /// <summary>
    /// 完整发送后连续等待心跳应答超时
    /// </summary>
    Heartbeat = 7,

    /// <summary>
    /// 残帧在指定间隔内没有收到新字节
    /// </summary>
    FrameIdleTimeout = 8,

    /// <summary>
    /// 从收到首批字节起未在总期限内收齐整帧
    /// </summary>
    FrameAssemblyTimeout = 9,

    /// <summary>
    /// 数据事件队列满载或后台分发资源不足
    /// </summary>
    DataEventCapacity = 10,

    /// <summary>
    /// 服务端会话达到配置的空闲期限
    /// </summary>
    SessionIdleTimeout = 11,

    /// <summary>
    /// 心跳未获得发送容量或写入前排队超时
    /// </summary>
    HeartbeatQueue = 12,
}
