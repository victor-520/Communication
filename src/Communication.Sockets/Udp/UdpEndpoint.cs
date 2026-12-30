using System;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace Communication.Sockets;

/// <summary>
/// 保留来源及数据报边界的无连接 UDP 端点
/// </summary>
public sealed class UdpEndpoint : IUdpEndpoint
{
    #region Field
    /// <inheritdoc />
    public event EventHandler<StateChangedEventArgs>? StateChanged;

    /// <inheritdoc />
    public event EventHandler<DiagnosticEventArgs>? Diagnostic;

    /// <inheritdoc />
    public event EventHandler<DataReceivedEventArgs>? DataReceived;

    /// <summary>
    /// 不可变的本地绑定及容量配置
    /// </summary>
    private readonly UdpOptions _options;

    /// <summary>
    /// 本地绑定与后台任务的唯一所有者
    /// </summary>
    private readonly BoundEndpoint _binding;

    /// <summary>
    /// 跨启动周期保留的流量计数
    /// </summary>
    private readonly Traffic _traffic = new();

    /// <summary>
    /// 本轮绑定独占的有界发送通道
    /// </summary>
    private SendQueue? _queue;
    #endregion


    #region Prop
    /// <inheritdoc />
    public ConnectionState State => _binding.State;

    /// <inheritdoc />
    public IPEndPoint? LocalEndPoint => _binding.Local;

    /// <inheritdoc />
    public SocketStatistics Statistics => _traffic.Snapshot;

    #endregion


    #region Ctor
    /// <summary>
    /// 创建尚未绑定的端点
    /// </summary>
    /// <param name="options">本地绑定与传输配置</param>
    public UdpEndpoint(UdpOptions options)
    {
        _options = options ?? throw new ArgumentNullException(nameof(options));

        _binding = new BoundEndpoint(
            args => Callbacks.Raise(_traffic, this, StateChanged, args, Failure),
            Failure,
            () => _queue?.Close()
        );
    }
    #endregion


    #region Override IUdpEndpoint
    /// <inheritdoc />
    public Task StartAsync(CancellationToken cancellationToken = default) =>
        _binding.Start(
            _options.LocalEndPoint,
            SocketType.Dgram,
            Configure,
            RunAsync,
            cancellationToken
        );

    /// <inheritdoc />
    public Task StopAsync(CancellationToken cancellationToken = default) =>
        _binding.Stop(false, cancellationToken);

    /// <inheritdoc />
    public Task<SendResult> SendAsync(
        byte[] data,
        IPEndPoint remoteEndPoint,
        CancellationToken cancellationToken = default
    )
    {
        if (data == null)
            throw new ArgumentNullException(nameof(data));
        var target = Guard.Copy(remoteEndPoint, nameof(remoteEndPoint), true);
        if (target.AddressFamily != _options.LocalEndPoint.AddressFamily)
            throw new ArgumentException("目标地址族不匹配。", nameof(remoteEndPoint));
        SendQueue? queue;
        lock (_binding.Gate)
            queue = _binding.Current() == null ? null : _queue;
        if (queue == null)
            return Task.FromResult(new SendResult(SendStatus.Unavailable, 0));
        return _traffic
            .Track(queue.Submit(data, 0, data.Length, cancellationToken, target))
            .Completion;
    }
    #endregion


    #region Override IDisposable
    /// <summary>
    /// 永久撤销绑定，可通过 StopAsync 等待后台退出
    /// </summary>
    public void Dispose() => _ = _binding.Stop(true, default);
    #endregion


    #region 端点诊断
    /// <summary>
    /// 报告端点故障并隔离诊断订阅者
    /// </summary>
    /// <param name="error">通信故障</param>
    private void Failure(CommunicationException error)
    {
        if (error.Error == CommunicationError.Receive)
            _traffic.ReceiveErrors();
        Callbacks.Raise(_traffic, this, Diagnostic, new DiagnosticEventArgs(error));
    }
    #endregion


    #region 数据报发送
    /// <summary>
    /// 向默认目标提交一个数据报
    /// </summary>
    /// <param name="data">允许为空数组</param>
    /// <param name="cancellationToken">发送取消令牌</param>
    /// <returns>本机提交结果</returns>
    public Task<SendResult> SendAsync(byte[] data, CancellationToken cancellationToken = default) =>
        SendAsync(data, Target(null), cancellationToken);

    /// <summary>
    /// 编码后作为单个数据报提交
    /// </summary>
    /// <param name="text">待发送文本</param>
    /// <param name="remoteEndPoint">省略时使用默认目标</param>
    /// <param name="encoding">默认 UTF-8</param>
    /// <param name="cancellationToken">发送取消令牌</param>
    /// <returns>本机提交结果</returns>
    public Task<SendResult> SendAsync(
        string text,
        IPEndPoint? remoteEndPoint = null,
        Encoding? encoding = null,
        CancellationToken cancellationToken = default
    ) => SendAsync(Payload.Encode(text, encoding), Target(remoteEndPoint), cancellationToken);

    /// <summary>
    /// 解析成对十六进制数字并提交一个数据报
    /// </summary>
    /// <param name="hex">可含空白的十六进制文本</param>
    /// <param name="remoteEndPoint">省略时使用默认目标</param>
    /// <param name="cancellationToken">发送取消令牌</param>
    /// <returns>本机提交结果</returns>
    public Task<SendResult> SendHexAsync(
        string hex,
        IPEndPoint? remoteEndPoint = null,
        CancellationToken cancellationToken = default
    ) => SendAsync(Payload.Hex(hex), Target(remoteEndPoint), cancellationToken);

    /// <summary>
    /// 优先使用调用方目标
    /// </summary>
    /// <param name="target">指定地址</param>
    /// <returns>本次数据报目标</returns>
    private IPEndPoint Target(IPEndPoint? target) =>
        target
        ?? _options.DefaultRemoteEndPoint
        ?? throw new InvalidOperationException("未配置默认目标。");
    #endregion


    #region 多播成员
    /// <summary>
    /// 在当前绑定上加入多播组，重新启动后须重新加入
    /// </summary>
    /// <param name="group">多播地址</param>
    /// <param name="interfaceIndex">本地接口索引，零使用系统默认值</param>
    public void JoinMulticastGroup(IPAddress group, int interfaceIndex = 0) =>
        Membership(group, interfaceIndex, SocketOptionName.AddMembership);

    /// <summary>
    /// 退出当前绑定的多播组
    /// </summary>
    /// <param name="group">多播地址</param>
    /// <param name="interfaceIndex">加入时使用的接口索引</param>
    public void LeaveMulticastGroup(IPAddress group, int interfaceIndex = 0) =>
        Membership(group, interfaceIndex, SocketOptionName.DropMembership);

    /// <summary>
    /// 按地址族设置组成员关系
    /// </summary>
    /// <param name="group">组地址</param>
    /// <param name="index">接口索引</param>
    /// <param name="operation">加入或退出</param>
    private void Membership(IPAddress group, int index, SocketOptionName operation)
    {
        if (group == null)
            throw new ArgumentNullException(nameof(group));
        if (index < 0)
            throw new ArgumentOutOfRangeException(nameof(index));
        var local = _options.LocalEndPoint;
        bool v6 = local.AddressFamily == AddressFamily.InterNetworkV6;
        if (
            local.AddressFamily != group.AddressFamily
            || !(v6 ? group.IsIPv6Multicast : group.GetAddressBytes()[0] is >= 224 and <= 239)
        )
            throw new ArgumentException("需要同地址族的多播地址。", nameof(group));
        lock (_binding.Gate)
        {
            var socket =
                _binding.Current() ?? throw new InvalidOperationException("端点尚未绑定。");
            if (v6)
                socket.SetSocketOption(
                    SocketOptionLevel.IPv6,
                    operation,
                    new IPv6MulticastOption(group, index)
                );
            else
                socket.SetSocketOption(
                    SocketOptionLevel.IP,
                    operation,
                    index == 0
                        ? new MulticastOption(group, local.Address)
                        : new MulticastOption(group, index)
                );
        }
    }
    #endregion


    #region 数据报接收
    /// <summary>
    /// 在发布绑定前创建独立发送队列
    /// </summary>
    /// <param name="socket">本轮套接字</param>
    private void Configure(Socket socket)
    {
        SocketPlatform.ConfigureDatagram(socket, _options);
        _queue = new SendQueue(socket, _options.Queue, _traffic.Sent, Failure, _traffic);
    }

    /// <summary>
    /// 每次接收只交付一份完整数据报，停止时等待写端回收
    /// </summary>
    /// <param name="socket">本轮绑定的套接字</param>
    /// <returns>本轮收发退出任务</returns>
    private async Task RunAsync(Socket socket)
    {
        var queue = _queue!;
        var writer = queue.RunAsync();
        try
        {
            // 多读一个字节，兼容只返回截断前缀且不提供标志的实现。
            var buffer = new ArraySegment<byte>(new byte[_options.ReceiveCapacity + 1]);
            EndPoint source = new IPEndPoint(
                socket.AddressFamily == AddressFamily.InterNetwork
                    ? IPAddress.Any
                    : IPAddress.IPv6Any,
                0
            );
            while (State == ConnectionState.Active)
            {
                SocketReceiveFromResult packet;
                try
                {
                    packet = await socket
                        .ReceiveFromAsync(buffer, SocketFlags.None, source)
                        .ConfigureAwait(false);
                }
                catch (SocketException ex)
                    when (ex.SocketErrorCode
                            is SocketError.MessageSize
                                or SocketError.ConnectionReset
                    )
                {
                    if (State == ConnectionState.Active)
                        Failure(
                            new CommunicationException(
                                CommunicationError.Receive,
                                ex.SocketErrorCode == SocketError.MessageSize
                                    ? "数据报截断，已丢弃。"
                                    : "UDP 收到端口不可达通知。",
                                ex
                            )
                        );
                    continue;
                }
                _traffic.Received(packet.ReceivedBytes);
                if (State != ConnectionState.Active)
                    break;
                if (packet.ReceivedBytes > _options.ReceiveCapacity)
                {
                    Failure(
                        new CommunicationException(
                            CommunicationError.Receive,
                            "数据报超过接收容量，已丢弃。"
                        )
                    );
                    continue;
                }
                _traffic.MessagesReceived();
                Callbacks.Raise(
                    _traffic,
                    this,
                    DataReceived,
                    new DataReceivedEventArgs(
                        buffer.Array!,
                        packet.ReceivedBytes,
                        (IPEndPoint)packet.RemoteEndPoint,
                        null
                    ),
                    Failure
                );
            }
        }
        finally
        {
            queue.Close();
            await writer.ConfigureAwait(false);
        }
    }
    #endregion
}
