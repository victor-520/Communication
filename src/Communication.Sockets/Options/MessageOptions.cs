using System;

namespace Communication.Sockets;

/// <summary>
/// 每个 TCP 会话独立应用的分发规则
/// </summary>
public sealed class MessageOptions
{
    #region Prop
    /// <summary>
    /// TCP 数据事件的独立队列，默认空值保持同步通知
    /// </summary>
    public DataEventOptions? DataEvents { get; init; }

    private readonly TimeSpan? _frameIdleTimeout;

    /// <summary>
    /// 残帧等待下一批字节的最长间隔，每次收到数据重新计时。默认 null 表示关闭，启用范围为 1 至 2147483647 毫秒，超时断开当前会话
    /// </summary>
    public TimeSpan? FrameIdleTimeout
    {
        get => _frameIdleTimeout;
        init =>
            _frameIdleTimeout = value.HasValue
                ? Guard.Duration(value.Value, nameof(FrameIdleTimeout))
                : null;
    }

    private readonly TimeSpan? _frameAssemblyTimeout;

    /// <summary>
    /// 从收到首批字节到收齐整帧的总期限，后续数据不延长期限。默认 null 表示关闭，启用范围为 1 至 2147483647 毫秒，超时断开当前会话
    /// </summary>
    public TimeSpan? FrameAssemblyTimeout
    {
        get => _frameAssemblyTimeout;
        init =>
            _frameAssemblyTimeout = value.HasValue
                ? Guard.Duration(value.Value, nameof(FrameAssemblyTimeout))
                : null;
    }

    /// <summary>
    /// 含协议头和结束符的最大帧长，同时受待解析缓存上限约束
    /// </summary>
    public int MaxFrameLength { get; }

    /// <summary>
    /// 是否交付零字节载荷
    /// </summary>
    public bool DeliverEmpty { get; }

    /// <summary>
    /// 每个会话允许等待的业务请求数，含串行候位
    /// </summary>
    public int MaxPendingRequests { get; }

    /// <summary>
    /// 等待业务请求的载荷总字节上限
    /// </summary>
    public int MaxRequestBytes { get; }

    /// <summary>
    /// 从完整响应提取流水号，主动上报返回空，未配置时串行请求
    /// </summary>
    public Func<DataReceivedEventArgs, long?>? Correlation { get; init; }

    /// <summary>
    /// 配置后从请求副本读取流水号，允许完整发送后仅结束超时或取消的请求。默认关闭隔离。
    /// 仅适用于应答原样回显编号、上报可区分且不跨连接重放的协议。须同时配置
    /// <see cref="Correlation"/>，按严格递增顺序登记，解析器须快速返回且不得修改或保留副本
    /// </summary>
    public Func<byte[], long?>? IsolatedRequestId { get; init; }

    /// <summary>
    /// 是否将匹配成功的业务响应也交给队列和事件
    /// </summary>
    public bool PublishResponses { get; init; }

    /// <summary>
    /// 接收队列条数上限，零表示只使用事件
    /// </summary>
    public int ReceiveCapacity { get; }

    /// <summary>
    /// 接收队列载荷总字节上限
    /// </summary>
    public int ReceiveBytes { get; }

    /// <summary>
    /// 满载时丢弃最旧消息以容纳新帧，关闭时拒收新帧
    /// </summary>
    public bool DropOldest { get; init; }
    #endregion

    #region Ctor
    /// <summary>
    /// 限定解码和消息等待资源
    /// </summary>
    /// <param name="maxFrameLength">整帧最大字节数</param>
    /// <param name="deliverEmpty">是否交付空帧</param>
    /// <param name="maxPendingRequests">最大业务请求数</param>
    /// <param name="receiveCapacity">接收队列条数，默认关闭</param>
    /// <param name="receiveBytes">接收队列最大字节数</param>
    /// <param name="maxRequestBytes">等待业务请求的最大字节数</param>
    public MessageOptions(
        int maxFrameLength = int.MaxValue,
        bool deliverEmpty = true,
        int maxPendingRequests = 64,
        int receiveCapacity = 0,
        int receiveBytes = 16 * 1024 * 1024,
        int maxRequestBytes = 16 * 1024 * 1024
    )
    {
        if (maxFrameLength < 1)
            throw new ArgumentOutOfRangeException(nameof(maxFrameLength));
        if (maxPendingRequests < 1)
            throw new ArgumentOutOfRangeException(nameof(maxPendingRequests));
        if (receiveCapacity < 0)
            throw new ArgumentOutOfRangeException(nameof(receiveCapacity));
        if (receiveBytes < 1)
            throw new ArgumentOutOfRangeException(nameof(receiveBytes));
        MaxRequestBytes =
            maxRequestBytes > 0
                ? maxRequestBytes
                : throw new ArgumentOutOfRangeException(nameof(maxRequestBytes));
        MaxFrameLength = maxFrameLength;
        DeliverEmpty = deliverEmpty;
        MaxPendingRequests = maxPendingRequests;
        ReceiveCapacity = receiveCapacity;
        ReceiveBytes = receiveBytes;
    }
    #endregion
}

/// <summary>
/// 仅用于具有独立心跳响应特征的协议
/// </summary>
public sealed class HeartbeatOptions
{
    #region Prop
    /// <summary>
    /// 根据本轮编号生成报文，固定模式始终返回构造时的副本
    /// </summary>
    internal Func<long, byte[]> CreatePacket { get; private init; } = null!;

    /// <summary>
    /// 仅对保留的心跳响应返回编号，固定模式以零表示匹配
    /// </summary>
    internal Func<DataReceivedEventArgs, long?> ReadId { get; private init; } = null!;

    /// <summary>
    /// 是否按独立流水号区分探测轮次
    /// </summary>
    internal bool Correlated { get; private init; }

    /// <summary>
    /// 首次探测前及上轮结束后的等待时间
    /// </summary>
    public TimeSpan Interval { get; }

    /// <summary>
    /// 固定模式含排队及写入，关联模式从确认完整发送后开始计时
    /// </summary>
    public TimeSpan Timeout { get; }

    /// <summary>
    /// 连续应答超时断开阈值，匹配成功清零，本地拥塞和回调异常不计数
    /// </summary>
    public int FailureLimit { get; }
    #endregion

    #region Ctor
    /// <summary>
    /// 启用由调用方明确指定的应用层心跳
    /// </summary>
    /// <param name="packet">安全的探测指令，按原样发送</param>
    /// <param name="match">心跳专用识别条件，相同应答无法区分轮次</param>
    /// <param name="interval">发送间隔</param>
    /// <param name="timeout">单次期限</param>
    /// <param name="failureLimit">断开阈值</param>
    public HeartbeatOptions(
        byte[] packet,
        Func<DataReceivedEventArgs, bool> match,
        TimeSpan interval,
        TimeSpan timeout,
        int failureLimit = 1
    )
        : this(interval, timeout, failureLimit)
    {
        Guard.Stream(packet, 0, packet?.Length ?? 0);
        if (match == null)
            throw new ArgumentNullException(nameof(match));
        var copy = (byte[])packet!.Clone();
        CreatePacket = _ => copy;
        ReadId = frame => match(frame) ? 0L : null;
    }

    /// <summary>
    /// 校验两种探测模式共用的时间和次数限制
    /// </summary>
    /// <param name="interval">轮间等待时间</param>
    /// <param name="timeout">单轮期限</param>
    /// <param name="failureLimit">断开阈值</param>
    private HeartbeatOptions(TimeSpan interval, TimeSpan timeout, int failureLimit)
    {
        Interval = Guard.Duration(interval, nameof(interval));
        Timeout = Guard.Duration(timeout, nameof(timeout));
        FailureLimit =
            failureLimit > 0
                ? failureLimit
                : throw new ArgumentOutOfRangeException(nameof(failureLimit));
    }
    #endregion

    #region 关联探测
    /// <summary>
    /// 使用独立的心跳帧类型和跨重连递增的流水号，隔离迟到及重复应答
    /// </summary>
    /// <param name="createPacket">将本轮编号无损编码到非空报文，不得截断或复用编号</param>
    /// <param name="readId">仅对心跳应答返回回显编号，业务和上报返回空，非法心跳可返回零</param>
    /// <param name="interval">首轮及上轮结束后的等待时间</param>
    /// <param name="timeout">完整提交后的应答期限，排队及写入另受发送队列期限约束</param>
    /// <param name="failureLimit">连续应答超时断开阈值，默认一次</param>
    /// <returns>可在重连时复用的心跳配置</returns>
    public static HeartbeatOptions CreateCorrelated(
        Func<long, byte[]> createPacket,
        Func<DataReceivedEventArgs, long?> readId,
        TimeSpan interval,
        TimeSpan timeout,
        int failureLimit = 1
    ) =>
        new(interval, timeout, failureLimit)
        {
            CreatePacket = createPacket ?? throw new ArgumentNullException(nameof(createPacket)),
            ReadId = readId ?? throw new ArgumentNullException(nameof(readId)),
            Correlated = true,
        };
    #endregion
}
