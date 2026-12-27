using System;
using System.Net;

namespace Communication.Sockets;

/// <summary>
/// TCP 客户端的不可变配置
/// </summary>
public sealed class TcpClientOptions
{
    #region Prop
    /// <summary>
    /// 应用层探测，默认关闭
    /// </summary>
    public HeartbeatOptions? Heartbeat { get; init; }

    /// <summary>
    /// 建连时解析的主机名或 IP 字符串
    /// </summary>
    public string Host { get; } = string.Empty;

    /// <summary>
    /// 远端 TCP 端口
    /// </summary>
    public int Port { get; }

    /// <summary>
    /// 是否禁用 Nagle 算法，默认启用低延迟发送
    /// </summary>
    public bool NoDelay { get; }

    /// <summary>
    /// 是否使用系统 TCP 保活，默认关闭
    /// </summary>
    public bool KeepAlive { get; }

    private readonly IPEndPoint? _address;

    /// <summary>
    /// IP 配置的地址副本，使用主机名时抛出 InvalidOperationException
    /// </summary>
    public IPEndPoint RemoteEndPoint =>
        Guard.Copy(
            _address ?? throw new InvalidOperationException("请在连接后读取会话地址。"),
            nameof(RemoteEndPoint)
        );

    /// <summary>
    /// 各发送通道的队列策略，省略时使用默认策略
    /// </summary>
    public QueueOptions Queue { get; }

    /// <summary>
    /// 首次连接与每次重连各自的期限，范围为 1 至 2147483647 毫秒，默认 10 秒
    /// </summary>
    public TimeSpan ConnectTimeout { get; }

    /// <summary>
    /// 自动重连策略，省略时禁用
    /// </summary>
    public ReconnectOptions Reconnect { get; init; }

    /// <summary>
    /// 每个新会话须创建独立解码器，省略时按字节块通知
    /// </summary>
    public Func<IFrameDecoder>? DecoderFactory { get; init; }

    /// <summary>
    /// 每会话待解析缓存上限，单位为字节，须为正数，默认 1 MiB
    /// </summary>
    public int MaxBufferedBytes { get; }

    /// <summary>
    /// 各连接独立使用的消息策略
    /// </summary>
    public MessageOptions Messages { get; init; } = new();
    #endregion


    #region Ctor
    /// <summary>
    /// 创建 TCP 客户端配置
    /// </summary>
    /// <param name="remoteEndPoint">远端地址，端口须非零</param>
    /// <param name="queue">各发送通道的队列策略，省略时使用默认策略</param>
    /// <param name="connectTimeout">首次连接与每次重连各自的期限，范围为 1 至 2147483647 毫秒，默认 10 秒</param>
    /// <param name="reconnect">自动重连策略，省略时禁用</param>
    /// <param name="decoderFactory">每个新会话须创建独立解码器，省略时按字节块通知</param>
    /// <param name="maxBufferedBytes">每会话待解析缓存上限，单位为字节，须为正数，默认 1 MiB</param>
    /// <param name="noDelay">是否禁用 Nagle 算法</param>
    /// <param name="keepAlive">是否启用系统保活</param>
    public TcpClientOptions(
        IPEndPoint remoteEndPoint,
        QueueOptions? queue = null,
        TimeSpan? connectTimeout = null,
        ReconnectOptions? reconnect = null,
        Func<IFrameDecoder>? decoderFactory = null,
        int maxBufferedBytes = 1024 * 1024,
        bool noDelay = true,
        bool keepAlive = false
    )
        : this(queue, connectTimeout, noDelay, keepAlive)
    {
        _address = Guard.Copy(remoteEndPoint, nameof(remoteEndPoint), true);
        Host = _address.Address.ToString();
        Port = _address.Port;
        Reconnect = reconnect ?? Reconnect;
        DecoderFactory = decoderFactory;
        if (maxBufferedBytes <= 0)
            throw new ArgumentOutOfRangeException(nameof(maxBufferedBytes));
        MaxBufferedBytes = maxBufferedBytes;
    }

    /// <summary>
    /// 初始化地址无关的选项
    /// </summary>
    /// <param name="queue">发送队列配置</param>
    /// <param name="connectTimeout">建连期限</param>
    /// <param name="noDelay">是否禁用 Nagle 算法</param>
    /// <param name="keepAlive">是否启用系统保活</param>
    private TcpClientOptions(
        QueueOptions? queue,
        TimeSpan? connectTimeout,
        bool noDelay,
        bool keepAlive
    )
    {
        NoDelay = noDelay;
        KeepAlive = keepAlive;
        Queue = queue ?? new QueueOptions();
        ConnectTimeout = Guard.Duration(
            connectTimeout ?? TimeSpan.FromSeconds(10),
            nameof(connectTimeout)
        );
        Reconnect = new ReconnectOptions();
        MaxBufferedBytes = 1024 * 1024;
    }

    /// <summary>
    /// 配置按连接解析的主机名或 IP
    /// </summary>
    /// <param name="host">非空主机名或地址</param>
    /// <param name="port">远端端口，范围为 1 至 65535</param>
    /// <param name="queue">发送队列策略</param>
    /// <param name="connectTimeout">含解析在内的连接期限</param>
    /// <param name="noDelay">是否禁用 Nagle 算法</param>
    /// <param name="keepAlive">是否使用系统保活</param>
    public TcpClientOptions(
        string host,
        int port,
        QueueOptions? queue = null,
        TimeSpan? connectTimeout = null,
        bool noDelay = true,
        bool keepAlive = false
    )
        : this(queue, connectTimeout, noDelay, keepAlive)
    {
        if (port < 1 || port > 65535)
            throw new ArgumentOutOfRangeException(nameof(port));
        Port = port;
        if (host == null)
            throw new ArgumentNullException(nameof(host));
        if (string.IsNullOrWhiteSpace(host))
            throw new ArgumentException("主机名不能为空。", nameof(host));
        Host = host;
        _address = IPAddress.TryParse(host, out var ip) ? new IPEndPoint(ip, port) : null;
    }
    #endregion
}
