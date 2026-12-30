using System;
using System.Net;

namespace Communication.Sockets;

/// <summary>
/// TCP 服务端的不可变配置
/// </summary>
public sealed class TcpServerOptions
{
    #region Field
    /// <summary>
    /// 构造时保存的地址快照
    /// </summary>
    private readonly IPEndPoint _address;
    #endregion


    #region Prop
    /// <summary>
    /// 服务端发送副本预算，单位为字节
    /// </summary>
    private readonly long _maxTotalSendBytes;

    /// <summary>
    /// 候位、排队和在途发送共享的字节上限，默认零表示禁用。启用时至少两字节，多会话下单连接最多占用向上取整的一半，超限立即返回 QueueFull
    /// </summary>
    public long MaxTotalSendBytes
    {
        get => _maxTotalSendBytes;
        init =>
            _maxTotalSendBytes =
                value < 0 || value == 1
                    ? throw new ArgumentOutOfRangeException(nameof(MaxTotalSendBytes))
                    : value;
    }

    private readonly TimeSpan? _sessionIdleTimeout;

    /// <summary>
    /// 会话空闲期限，默认 null 关闭，启用时至少 1 毫秒。按建连或最近一次符合策略的收发计时，
    /// 每隔期限的四分之一检查一次（间隔限制在 10 至 1000 毫秒）。独立于 TCP KeepAlive 和半包期限
    /// </summary>
    public TimeSpan? SessionIdleTimeout
    {
        get => _sessionIdleTimeout;
        init =>
            _sessionIdleTimeout =
                value < TimeSpan.FromMilliseconds(1)
                    ? throw new ArgumentOutOfRangeException(nameof(SessionIdleTimeout))
                    : value;
    }

    private readonly SessionIdleMode _sessionIdleMode;

    /// <summary>
    /// 默认按接收字节判断，只有显式选择双向模式才允许本地发送延长期限
    /// </summary>
    public SessionIdleMode SessionIdleMode
    {
        get => _sessionIdleMode;
        init =>
            _sessionIdleMode = value is SessionIdleMode.ReceiveOnly or SessionIdleMode.Bidirectional
                ? value
                : throw new ArgumentOutOfRangeException(nameof(SessionIdleMode));
    }

    /// <summary>
    /// 各会话独立使用的消息策略
    /// </summary>
    public MessageOptions Messages { get; init; } = new();

    /// <summary>
    /// 本地绑定地址，端口零表示自动分配，每次返回副本
    /// </summary>
    public IPEndPoint LocalEndPoint => Guard.Copy(_address, nameof(LocalEndPoint));

    /// <summary>
    /// 各发送通道的队列策略，省略时使用默认策略
    /// </summary>
    public QueueOptions Queue { get; }

    /// <summary>
    /// 最大同时活动会话数，须为正数，默认 100
    /// </summary>
    public int MaxSessions { get; }

    /// <summary>
    /// 每个新会话须创建独立解码器，省略时按字节块通知
    /// </summary>
    public Func<IFrameDecoder>? DecoderFactory { get; }

    /// <summary>
    /// 每会话待解析缓存上限，单位为字节，须为正数，默认 1 MiB
    /// </summary>
    public int MaxBufferedBytes { get; }

    /// <summary>
    /// 监听积压上限，默认 128
    /// </summary>
    public int Backlog { get; }
    #endregion


    #region Ctor
    /// <summary>
    /// 创建TCP 服务端配置
    /// </summary>
    /// <param name="localEndPoint">本地绑定地址，端口零表示自动分配</param>
    /// <param name="queue">各发送通道的队列策略，省略时使用默认策略</param>
    /// <param name="maxSessions">最大同时活动会话数，须为正数，默认 100</param>
    /// <param name="decoderFactory">每个新会话须创建独立解码器，省略时按字节块通知</param>
    /// <param name="maxBufferedBytes">每会话待解析缓存上限，单位为字节，须为正数，默认 1 MiB</param>
    public TcpServerOptions(
        IPEndPoint localEndPoint,
        QueueOptions? queue = null,
        int maxSessions = 100,
        Func<IFrameDecoder>? decoderFactory = null,
        int maxBufferedBytes = 1024 * 1024
    )
        : this(localEndPoint, 128, queue, maxSessions, decoderFactory, maxBufferedBytes) { }

    /// <summary>
    /// 指定监听积压及独立会话的容量
    /// </summary>
    /// <param name="localEndPoint">本地监听地址</param>
    /// <param name="backlog">正数，限制等待接入的连接</param>
    /// <param name="queue">每会话发送配置</param>
    /// <param name="maxSessions">同时活动的会话上限</param>
    /// <param name="decoderFactory">会话解码器工厂</param>
    /// <param name="maxBufferedBytes">解码缓存上限</param>
    public TcpServerOptions(
        IPEndPoint localEndPoint,
        int backlog,
        QueueOptions? queue = null,
        int maxSessions = 100,
        Func<IFrameDecoder>? decoderFactory = null,
        int maxBufferedBytes = 1024 * 1024
    )
    {
        if (backlog <= 0)
            throw new ArgumentOutOfRangeException(nameof(backlog));
        Backlog = backlog;
        _address = Guard.Copy(localEndPoint, nameof(localEndPoint), false);
        Queue = queue ?? new QueueOptions();
        if (maxSessions <= 0)
            throw new ArgumentOutOfRangeException(nameof(maxSessions));
        MaxSessions = maxSessions;
        DecoderFactory = decoderFactory;
        if (maxBufferedBytes <= 0)
            throw new ArgumentOutOfRangeException(nameof(maxBufferedBytes));
        MaxBufferedBytes = maxBufferedBytes;
    }
    #endregion
}
