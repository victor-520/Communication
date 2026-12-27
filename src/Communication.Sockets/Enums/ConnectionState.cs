namespace Communication.Sockets;

/// <summary>
/// 端点或会话的生命周期状态
/// </summary>
public enum ConnectionState
{
    /// <summary>
    /// 已停止或尚未启动
    /// </summary>
    Stopped = 0,

    /// <summary>
    /// 正在连接、监听或绑定
    /// </summary>
    Starting = 1,

    /// <summary>
    /// 已连接、正在监听或已绑定
    /// </summary>
    Active = 2,

    /// <summary>
    /// 客户端正在等待或尝试恢复连接
    /// </summary>
    Reconnecting = 3,

    /// <summary>
    /// 正在停止并回收资源
    /// </summary>
    Stopping = 4,

    /// <summary>
    /// 已永久释放
    /// </summary>
    Disposed = 5,

    /// <summary>
    /// 客户端尚未连接或已断开
    /// </summary>
    Disconnected = Stopped,

    /// <summary>
    /// 首次或再次主动建连
    /// </summary>
    Connecting = Starting,

    /// <summary>
    /// 客户端已连接
    /// </summary>
    Connected = Active,

    /// <summary>
    /// 客户端正在断开
    /// </summary>
    Disconnecting = Stopping,

    /// <summary>
    /// 连接尝试或会话发生故障
    /// </summary>
    Faulted = 6,
}
