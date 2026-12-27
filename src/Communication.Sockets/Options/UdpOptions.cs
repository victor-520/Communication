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

    /// <summary>
    /// 可省略的默认目标，每次读取返回副本
    /// </summary>
    private readonly IPEndPoint? _remote;

    /// <summary>
    /// 未设置时须在发送时指定目标
    /// </summary>
    public IPEndPoint? DefaultRemoteEndPoint =>
        _remote == null ? null : Guard.Copy(_remote, nameof(DefaultRemoteEndPoint));

    /// <summary>
    /// 可交付的单报字节上限，默认 65535
    /// </summary>
    public int ReceiveCapacity { get; }

    /// <summary>
    /// 是否允许 IPv4 广播发送，默认关闭
    /// </summary>
    public bool EnableBroadcast { get; }
    #endregion


    #region Ctor
    /// <summary>
    /// 创建UDP 端点配置
    /// </summary>
    /// <param name="localEndPoint">本地绑定地址，端口零表示自动分配</param>
    /// <param name="queue">各发送通道的队列策略，省略时使用默认策略</param>
    public UdpOptions(IPEndPoint localEndPoint, QueueOptions? queue = null)
        : this(localEndPoint, 65535, null, false, queue) { }

    /// <summary>
    /// 配置数据报容量和目标
    /// </summary>
    /// <param name="localEndPoint">本地地址，端口零表示自动分配</param>
    /// <param name="receiveCapacity">单报交付上限，范围为 1 至 65535</param>
    /// <param name="defaultRemoteEndPoint">同地址族的默认目标，端口须非零</param>
    /// <param name="enableBroadcast">允许 IPv4 广播</param>
    /// <param name="queue">端点发送队列配置</param>
    public UdpOptions(
        IPEndPoint localEndPoint,
        int receiveCapacity,
        IPEndPoint? defaultRemoteEndPoint = null,
        bool enableBroadcast = false,
        QueueOptions? queue = null
    )
    {
        if (receiveCapacity < 1 || receiveCapacity > 65535)
            throw new ArgumentOutOfRangeException(nameof(receiveCapacity));
        ReceiveCapacity = receiveCapacity;
        EnableBroadcast = enableBroadcast;
        _address = Guard.Copy(localEndPoint, nameof(localEndPoint), false);
        if (
            enableBroadcast
            && _address.AddressFamily != System.Net.Sockets.AddressFamily.InterNetwork
        )
            throw new ArgumentException("仅 IPv4 支持广播。", nameof(enableBroadcast));
        if (defaultRemoteEndPoint != null)
        {
            _remote = Guard.Copy(defaultRemoteEndPoint, nameof(defaultRemoteEndPoint), true);
            if (_remote.AddressFamily != _address.AddressFamily)
                throw new ArgumentException("目标地址族不匹配。", nameof(defaultRemoteEndPoint));
        }
        Queue = queue ?? new QueueOptions();
    }
    #endregion
}
