using System;
using System.Net;

namespace Communication.Sockets;

/// <summary>
/// UDP 端点的不可变配置
/// </summary>
public sealed class UdpOptions
{
    #region Field
    /// <summary>
    /// 构造时保存的地址快照
    /// </summary>
    private readonly IPEndPoint _address;
    #endregion


    #region Prop
    /// <summary>
    /// 本地绑定地址，端口零表示自动分配，每次返回副本
    /// </summary>
    public IPEndPoint LocalEndPoint => Guard.Copy(_address, nameof(LocalEndPoint));

    /// <summary>
    /// 各发送通道的队列策略，省略时使用默认策略
    /// </summary>
    public QueueOptions Queue { get; }
    #endregion


    #region Ctor
    /// <summary>
    /// 创建UDP 端点配置
    /// </summary>
    /// <param name="localEndPoint">本地绑定地址，端口零表示自动分配</param>
    /// <param name="queue">各发送通道的队列策略，省略时使用默认策略</param>
    public UdpOptions(IPEndPoint localEndPoint, QueueOptions? queue = null)
    {
        _address = Guard.Copy(localEndPoint, nameof(localEndPoint), false);
        Queue = queue ?? new QueueOptions();
    }
    #endregion
}
