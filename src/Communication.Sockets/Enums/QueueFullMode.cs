namespace Communication.Sockets;

/// <summary>
/// 待发送队列满载时的处理方式
/// </summary>
public enum QueueFullMode
{
    /// <summary>
    /// 立即拒绝新请求并返回队列满状态
    /// </summary>
    Reject = 0,

    /// <summary>
    /// 等待可用位置，受发送期限和取消令牌约束
    /// </summary>
    Wait = 1,
}
