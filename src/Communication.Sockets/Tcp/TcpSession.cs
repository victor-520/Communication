using System;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;

namespace Communication.Sockets;

/// <summary>
/// 单次接入的独立 TCP 会话，停止后永久失效
/// </summary>
public sealed class TcpSession : ITcpSession, IDisposable
{
    #region Field
    /// <summary>
    /// 本次接入的解码与分发配置
    /// </summary>
    private readonly TcpServerOptions _options;

    /// <summary>
    /// 会话独占的消息路由
    /// </summary>
    private readonly MessageRouter _router;

    /// <inheritdoc />
    public event EventHandler<StateChangedEventArgs>? StateChanged;

    /// <inheritdoc />
    public event EventHandler<DiagnosticEventArgs>? Diagnostic;

    /// <inheritdoc />
    public event EventHandler<DataReceivedEventArgs>? DataReceived;

    /// <summary>
    /// 本次连接独占的套接字
    /// </summary>
    private readonly Socket _socket;

    /// <summary>
    /// 本次会话的发送通道
    /// </summary>
    private readonly SendQueue _queue;

    /// <summary>
    /// 只中断本次连接
    /// </summary>
    private readonly CancellationTokenSource _stop = new();

    /// <summary>
    /// 同时计入服务端的会话流量
    /// </summary>
    private readonly Traffic _traffic;

    /// <summary>
    /// 保护停止请求和令牌回收
    /// </summary>
    private readonly object _gate = new();

    /// <summary>
    /// 区分空闲回收与调用方主动停止
    /// </summary>
    private bool _expired;

    /// <summary>
    /// 完成下线通知后结束
    /// </summary>
    private readonly TaskCompletionSource<bool> _done = new(
        TaskCreationOptions.RunContinuationsAsynchronously
    );
    #endregion


    #region Prop
    /// <summary>
    /// 单连接的有界接收队列
    /// </summary>
    public ReceiveQueue Inbox => _router.Inbox;

    /// <inheritdoc />
    public SessionInfo Info { get; }

    /// <inheritdoc />
    public SocketStatistics Statistics
    {
        get
        {
            bool active = State == ConnectionState.Active;
            return _traffic.Capture(active ? Info : null, active ? 1 : 0);
        }
    }
    private ConnectionState _state = ConnectionState.Active;

    /// <inheritdoc />
    public ConnectionState State
    {
        get
        {
            lock (_gate)
                return _state;
        }
    }
    #endregion


    #region Ctor
    /// <summary>
    /// 接管新连接，每次接入独立分配身份
    /// </summary>
    /// <param name="socket">新接入的连接</param>
    /// <param name="options">每会话收发与解码规则</param>
    /// <param name="total">服务端累计统计</param>
    internal TcpSession(Socket socket, TcpServerOptions options, Traffic total)
    {
        Info = new SessionInfo(
            Guid.NewGuid(),
            (IPEndPoint)socket.LocalEndPoint!,
            (IPEndPoint)socket.RemoteEndPoint!,
            DateTimeOffset.UtcNow
        )
        {
            Activity = new SessionActivity(options.SessionIdleMode),
        };
        _socket = socket;
        _traffic = new Traffic(total) { Activity = Info.Activity };
        _options = options;
        _queue = new SendQueue(socket, options.Queue, _traffic.Sent, traffic: _traffic);
        _router = new MessageRouter(_queue, options.Messages, _traffic);
        _traffic.Connected(Info.ConnectedAt);
    }
    #endregion


    #region Override ITcpSession
    /// <inheritdoc />
    public Task<SendResult> SendAsync(byte[] data, CancellationToken cancellationToken = default)
    {
        Guard.Stream(data, 0, data?.Length ?? 0);
        return _traffic.Track(_queue.Submit(data!, 0, data!.Length, cancellationToken)).Completion;
    }

    /// <inheritdoc />
    public Task StopAsync(CancellationToken cancellationToken = default)
    {
        lock (_gate)
        {
            RequestStop();
        }
        return SocketPlatform.WaitAsync(_done.Task, cancellationToken);
    }
    #endregion


    #region Override IDisposable
    /// <summary>
    /// 请求永久停止，等待完整退出请调用 StopAsync
    /// </summary>
    public void Dispose() => _ = StopAsync();
    #endregion


    #region 请求响应

    /// <summary>
    /// 发送一次请求并等待对应的完整响应，已提交后取消或超时会关闭本连接
    /// </summary>
    /// <param name="data">已按协议编码的请求</param>
    /// <param name="match">响应判定条件</param>
    /// <param name="timeout">含排队时间的总期限</param>
    /// <param name="cancellationToken">本次请求的取消令牌</param>
    /// <param name="correlationId">有关联策略时必须提供唯一流水号</param>
    /// <returns>成功匹配的响应快照</returns>
    /// <exception cref="ArgumentException">请求数据为空、匹配器为空、期限无效或流水号与关联策略不符</exception>
    /// <exception cref="InvalidOperationException">请求容量已满或流水号正在使用</exception>
    /// <exception cref="OperationCanceledException">调用方取消请求</exception>
    /// <exception cref="TimeoutException">请求超过总期限</exception>
    /// <exception cref="CommunicationException">会话中断或请求未完整提交</exception>
    public Task<DataReceivedEventArgs> RequestAsync(
        byte[] data,
        Func<DataReceivedEventArgs, bool> match,
        TimeSpan timeout,
        CancellationToken cancellationToken = default,
        long? correlationId = null
    ) => _router.RequestAsync(data, match, timeout, cancellationToken, correlationId);
    #endregion

    #region 会话运行
    /// <summary>
    /// 在会话锁内撤销收发和等待请求，兼容通道尚未注册取消回调的情况
    /// </summary>
    private void RequestStop()
    {
        if (_state != ConnectionState.Active || _stop.IsCancellationRequested)
            return;
        _stop.Cancel();
        _router.Close();
    }

    /// <summary>
    /// 复核活动后沿用主动停止路径，诊断及下线由会话任务统一通知
    /// </summary>
    /// <param name="now">本轮扫描的单调时间戳</param>
    /// <param name="timeout">允许的空闲时长</param>
    internal void ExpireIfIdle(long now, TimeSpan timeout)
    {
        lock (_gate)
        {
            if (
                _state != ConnectionState.Active
                || _stop.IsCancellationRequested
                || !Info.Activity!.TryExpire(now, timeout)
            )
                return;
            _expired = true;
            RequestStop();
        }
    }

    /// <summary>
    /// 上线后交付数据，退出时移除会话并通知服务端
    /// </summary>
    /// <param name="owner">登记此会话的服务端</param>
    /// <returns>下线通知完成的任务</returns>
    internal async Task RunAsync(TcpSocketServer owner)
    {
        Exception? error = null;
        try
        {
            Action<CommunicationException> sessionFailure = Report;
            Action<CommunicationException> serverFailure = e =>
                owner.Report(new DiagnosticEventArgs(e, Info.Id));
            var events = _router.Events;
            if (events != null)
                _router.HasDataSubscribers = () => DataReceived != null || owner.HasDataSubscribers;
            await TcpChannel
                .RunAsync(
                    _socket,
                    _queue,
                    Info,
                    _traffic,
                    () =>
                    {
                        owner.Opened(this);
                        return Task.CompletedTask;
                    },
                    args =>
                    {
                        Callbacks.Raise(_traffic, this, DataReceived, args, sessionFailure, events);
                        owner.Received(args, serverFailure, events);
                    },
                    _router,
                    _options.DecoderFactory,
                    _options.MaxBufferedBytes,
                    _options.Messages,
                    Report,
                    _stop.Token
                )
                .ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            error = ex;
        }
        finally
        {
            _router.Close();
            bool stopped;
            lock (_gate)
            {
                stopped = _stop.IsCancellationRequested;
                if (stopped)
                    error = null;
                _state = error == null ? ConnectionState.Stopped : ConnectionState.Faulted;
                _stop.Dispose();
            }
            if (
                error != null
                && error is not CommunicationException { Error: CommunicationError.Send }
            )
                _traffic.ReceiveErrors();
            var category = (error as CommunicationException)?.Error;
            _traffic.Disconnected(
                _expired ? nameof(CommunicationError.SessionIdleTimeout)
                    : stopped ? "Stopped"
                    : _router.RequestCloseReason
                        ?? category?.ToString()
                        ?? (error == null ? "Closed" : "Receive"),
                category
            );
            owner.Remove(this);
            if (_expired)
                Report(
                    new CommunicationException(
                        CommunicationError.SessionIdleTimeout,
                        $"服务端会话空闲超时，策略 {_options.SessionIdleMode}，期限 {_options.SessionIdleTimeout}。"
                    )
                );
            if (error != null)
                Report(
                    error as CommunicationException
                        ?? new CommunicationException(
                            CommunicationError.Receive,
                            "会话读取失败。",
                            error
                        )
                );
            Callbacks.Raise(
                _traffic,
                this,
                StateChanged,
                new StateChangedEventArgs(ConnectionState.Active, State, Info.Id),
                Report
            );
            owner.Closed(this);
            _done.TrySetResult(true);
        }
        void Report(CommunicationException failure)
        {
            var args = new DiagnosticEventArgs(failure, Info.Id);
            Callbacks.Raise(_traffic, this, Diagnostic, args);
            owner.Report(args);
        }
    }
    #endregion
}
