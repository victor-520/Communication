using System;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;

namespace Communication.Sockets;

/// <summary>
/// 每次连接独占收发通道和消息状态的 TCP 客户端
/// </summary>
public sealed class TcpSocketClient : ITcpClient
{
    #region Field
    /// <summary>
    /// 当前代次的消息入口，离线时撤销
    /// </summary>
    private MessageRouter? _router;

    /// <inheritdoc />
    public event EventHandler<StateChangedEventArgs>? StateChanged;

    /// <inheritdoc />
    public event EventHandler<DiagnosticEventArgs>? Diagnostic;

    /// <inheritdoc />
    public event EventHandler<DataReceivedEventArgs>? DataReceived;

    /// <summary>
    /// 每条有效连接退出 Connected 时通知一次，参数携带原会话标识
    /// </summary>
    public event EventHandler<StateChangedEventArgs>? Disconnected;

    /// <summary>
    /// 保护生命周期提交和当前会话引用
    /// </summary>
    private readonly object _gate = new();

    /// <summary>
    /// 所有连接共用的不可变配置
    /// </summary>
    private readonly TcpClientOptions _options;

    /// <summary>
    /// 平台建连入口，允许在测试中控制完成时机
    /// </summary>
    private readonly Func<TcpClientOptions, CancellationToken, Task<Socket>> _connect;

    /// <summary>
    /// 每次启动独立创建，兼作代次标识
    /// </summary>
    private CancellationTokenSource? _generation;

    /// <summary>
    /// 当前可接纳发送的通道
    /// </summary>
    private SendQueue? _queue;

    /// <summary>
    /// 最新一代的完整退出任务，包含上一代清理
    /// </summary>
    private Task _lifetime = Task.CompletedTask;

    /// <summary>
    /// 按状态提交顺序串行执行的通知
    /// </summary>
    private Task _notifications = Task.CompletedTask;

    /// <summary>
    /// 跨连接代次累计的流量
    /// </summary>
    private readonly Traffic _traffic = new();
    #endregion


    #region Prop
    /// <summary>
    /// 当前会话的接收队列，连接被撤销后为空
    /// </summary>
    public ReceiveQueue? Inbox
    {
        get
        {
            lock (_gate)
                return _router?.Inbox;
        }
    }

    /// <summary>
    /// 生命周期提交时更新，读取与修改均受状态锁保护
    /// </summary>
    private ConnectionState _state;

    /// <inheritdoc />
    public ConnectionState State
    {
        get
        {
            lock (_gate)
                return _state;
        }
    }

    /// <summary>
    /// 仅在活动期间向调用方公开的当前会话
    /// </summary>
    private SessionInfo? _session;

    /// <inheritdoc />
    public SessionInfo? CurrentSession
    {
        get
        {
            lock (_gate)
                return _session;
        }
    }

    /// <summary>
    /// 活动连接的本地地址副本，断开时为空
    /// </summary>
    public IPEndPoint? LocalEndPoint => CurrentSession?.LocalEndPoint;

    /// <summary>
    /// 活动连接实际选用的远端地址副本，断开时为空
    /// </summary>
    public IPEndPoint? RemoteEndPoint => CurrentSession?.RemoteEndPoint;

    /// <inheritdoc />
    public SocketStatistics Statistics
    {
        get
        {
            lock (_gate)
                return _traffic.Capture(_session, _session == null ? 0 : 1);
        }
    }
    #endregion


    #region Ctor
    /// <summary>
    /// 使用默认参数创建客户端，连接时解析主机名
    /// </summary>
    /// <param name="host">IP 地址或主机名</param>
    /// <param name="port">非零远端端口</param>
    public TcpSocketClient(string host, int port)
        : this(new TcpClientOptions(host, port)) { }

    /// <summary>
    /// 创建尚未连接的客户端
    /// </summary>
    /// <param name="options">连接及发送配置</param>
    public TcpSocketClient(TcpClientOptions options)
        : this(options, SocketPlatform.ConnectAsync) { }

    /// <summary>
    /// 指定连接适配器
    /// </summary>
    /// <param name="options">客户端配置</param>
    /// <param name="connect">建连入口</param>
    internal TcpSocketClient(
        TcpClientOptions options,
        Func<TcpClientOptions, CancellationToken, Task<Socket>> connect
    )
    {
        _connect = connect;
        _options = options ?? throw new ArgumentNullException(nameof(options));
        if (options.Reconnect == null || options.Messages == null)
            throw new ArgumentException("缺少连接或消息策略。", nameof(options));
    }
    #endregion


    #region Override ITcpClient
    /// <inheritdoc />
    public Task StartAsync(CancellationToken cancellationToken = default) =>
        ConnectAsync(cancellationToken);

    /// <inheritdoc />
    public Task StopAsync(CancellationToken cancellationToken = default) =>
        DisconnectAsync(cancellationToken);

    /// <inheritdoc />
    public Task<SendResult> SendAsync(byte[] data, CancellationToken cancellationToken = default) =>
        Enqueue(data, cancellationToken).Completion;
    #endregion


    #region Override IDisposable
    /// <summary>
    /// 永久停止接入并关闭套接字，不等待回调返回，可再调用 StopAsync 等待清理
    /// </summary>
    public void Dispose()
    {
        lock (_gate)
        {
            if (_state == ConnectionState.Disposed)
                return;
            StopLocked(ConnectionState.Disposed);
        }
    }
    #endregion


    #region 连接控制
    /// <inheritdoc cref="ITcpClient.StartAsync"/>
    public Task ConnectAsync(CancellationToken cancellationToken = default) =>
        Begin(false, cancellationToken);

    /// <summary>
    /// 结束原连接后按配置建立新连接，不迁移排队请求
    /// </summary>
    /// <param name="cancellationToken">取消本次重连的令牌</param>
    /// <returns>新连接就绪任务</returns>
    public Task ReconnectAsync(CancellationToken cancellationToken = default) =>
        Begin(true, cancellationToken);

    /// <inheritdoc cref="ITcpClient.StopAsync"/>
    public Task DisconnectAsync(CancellationToken cancellationToken = default)
    {
        lock (_gate)
        {
            if (
                _state != ConnectionState.Disposed
                && _state != ConnectionState.Disconnected
                && _state != ConnectionState.Disconnecting
            )
            {
                StopLocked(
                    _generation == null
                        ? ConnectionState.Disconnected
                        : ConnectionState.Disconnecting
                );
            }
            return SocketPlatform.WaitAsync(
                Task.WhenAll(_lifetime, _notifications),
                cancellationToken
            );
        }
    }

    /// <summary>
    /// 串行分配代次，新一代须等待旧任务退出
    /// </summary>
    /// <param name="reconnect">是否手动替换现有连接</param>
    /// <param name="token">启动取消令牌</param>
    /// <returns>本次启动的就绪任务</returns>
    private Task Begin(bool reconnect, CancellationToken token)
    {
        lock (_gate)
        {
            ThrowIfDisposed();
            if (_state == ConnectionState.Connected && !reconnect)
                return Task.CompletedTask;
            if (
                _state
                is ConnectionState.Connecting
                    or ConnectionState.Disconnecting
                    or ConnectionState.Reconnecting
            )
                throw new InvalidOperationException("连接状态正在切换。");
            if (token.IsCancellationRequested)
                return Task.FromCanceled(token);
            StopLocked(reconnect ? ConnectionState.Reconnecting : ConnectionState.Connecting);
            var generation = new CancellationTokenSource();
            _generation = generation;
            var ready = new TaskCompletionSource<bool>(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var previous = _lifetime;
            _lifetime = Task
                .Factory.StartNew(
                    () => RunAsync(previous, generation, ready, token),
                    CancellationToken.None,
                    TaskCreationOptions.DenyChildAttach,
                    TaskScheduler.Default
                )
                .Unwrap();
            return ready.Task;
        }
    }

    /// <summary>
    /// 先摘除发送入口，再中断所属代次
    /// </summary>
    /// <param name="next">提交的新状态</param>
    private void StopLocked(ConnectionState next)
    {
        var id = _session?.Id;
        _session = null;
        var queue = _queue;
        _router = null;
        _queue = null;
        Transition(next, id);
        _generation?.Cancel();
        queue?.Close();
    }

    /// <summary>
    /// 拒绝释放后的启动和发送
    /// </summary>
    private void ThrowIfDisposed()
    {
        if (_state == ConnectionState.Disposed)
            throw new ObjectDisposedException(nameof(TcpSocketClient));
    }
    #endregion


    #region 会话寿命
    /// <summary>
    /// 管理从首次解析到双循环退出的全过程
    /// </summary>
    /// <param name="previous">旧代次退出任务</param>
    /// <param name="generation">当前代次</param>
    /// <param name="ready">建连结果</param>
    /// <param name="caller">仅控制启动的令牌</param>
    /// <returns>本代次清理任务</returns>
    private async Task RunAsync(
        Task previous,
        CancellationTokenSource generation,
        TaskCompletionSource<bool> ready,
        CancellationToken caller
    )
    {
        await previous.ConfigureAwait(false);
        var schedule = new RetrySchedule(_options.Reconnect);
        bool retrying = false;
        TimeSpan? delay = null;
        while (true)
        {
            Socket? socket = null;
            SessionInfo? info = null;
            MessageRouter? router = null;
            bool attempted = false;
            Exception? error = null;
            System.Diagnostics.Stopwatch? online = null;
            try
            {
                if (delay.HasValue)
                {
                    using var wait = CancellationTokenSource.CreateLinkedTokenSource(
                        generation.Token,
                        caller
                    );
                    await Task.Delay(delay.Value, wait.Token).ConfigureAwait(false);
                }
                caller.ThrowIfCancellationRequested();
                generation.Token.ThrowIfCancellationRequested();
                attempted = true;
                if (retrying)
                    _traffic.ReconnectAttempts();
                SendQueue queue;

                Task connected;
                using (var deadline = new CancellationTokenSource(_options.ConnectTimeout))
                using (
                    var attempt = CancellationTokenSource.CreateLinkedTokenSource(
                        generation.Token,
                        caller,
                        deadline.Token
                    )
                )
                {
                    try
                    {
                        socket = await _connect(_options, attempt.Token).ConfigureAwait(false);
                        var snapshot = new SessionInfo(
                            Guid.NewGuid(),
                            (IPEndPoint)socket.LocalEndPoint!,
                            (IPEndPoint)socket.RemoteEndPoint!,
                            DateTimeOffset.UtcNow
                        );
                        queue = new SendQueue(
                            socket,
                            _options.Queue,
                            _traffic.Sent,
                            traffic: _traffic
                        );
                        lock (_gate)
                        {
                            attempt.Token.ThrowIfCancellationRequested();
                            if (_generation != generation)
                                throw new OperationCanceledException();
                            router = new MessageRouter(
                                queue,
                                _options.Messages,
                                _traffic,
                                _options.Heartbeat
                            );
                            _session = info = snapshot;
                            _traffic.Connected(info.ConnectedAt, retrying);
                            _queue = queue;
                            _router = router;
                            online = System.Diagnostics.Stopwatch.StartNew();
                            caller = CancellationToken.None;
                            Transition(ConnectionState.Connected, info.Id);
                            connected = _notifications;
                            ready.TrySetResult(true);
                        }
                    }
                    catch (Exception ex) when (attempt.IsCancellationRequested)
                    {
                        if (generation.IsCancellationRequested || caller.IsCancellationRequested)
                            throw new OperationCanceledException("连接已取消。", ex, caller);
                        throw new TimeoutException("TCP 连接超时。", ex);
                    }
                }
                if (router.Events != null)
                    router.HasDataSubscribers = () => DataReceived != null;
                Action<CommunicationException> report = error => Report(error, info.Id);
                await TcpChannel
                    .RunAsync(
                        socket,
                        queue,
                        info,
                        _traffic,
                        () => connected,
                        args =>
                            Callbacks.Raise(
                                _traffic,
                                this,
                                DataReceived,
                                args,
                                report,
                                router.Events
                            ),
                        router,
                        _options.DecoderFactory,
                        _options.MaxBufferedBytes,
                        _options.Messages,
                        report,
                        generation.Token
                    )
                    .ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                error = ex
                    is OperationCanceledException
                        or TimeoutException
                        or CommunicationException
                    ? ex
                    : new CommunicationException(
                        info == null ? CommunicationError.Connect : CommunicationError.Receive,
                        info == null ? "TCP 连接失败。" : "TCP 接收失败。",
                        ex
                    );
            }
            finally
            {
                socket?.Dispose();
            }
            Task notifications;
            lock (_gate)
            {
                bool current = _generation == generation;
                bool canceled =
                    !current
                    || generation.IsCancellationRequested
                    || caller.IsCancellationRequested
                    || error is OperationCanceledException;
                bool fault = !canceled && error != null;
                if (info != null)
                {
                    var category = (error as CommunicationException)?.Error;
                    _traffic.Disconnected(
                        canceled
                            ? "Stopped"
                            : router?.RequestCloseReason
                                ?? category?.ToString()
                                ?? (error == null ? "Closed" : "Receive"),
                        canceled ? null : category
                    );
                }
                else if (retrying && attempted && fault)
                    _traffic.RetryFailed();
                delay =
                    !canceled && (ready.Task.IsCompleted || _options.Reconnect.RetryInitial)
                        ? schedule.Next(online?.Elapsed)
                        : null;
                if (current)
                {
                    _session = null;
                    _queue = null;
                    _router = null;
                    if (!delay.HasValue)
                        _generation = null;
                    if (_state != ConnectionState.Disposed)
                    {
                        Transition(
                            delay.HasValue ? ConnectionState.Reconnecting
                                : fault ? ConnectionState.Faulted
                                : ConnectionState.Disconnected,
                            info?.Id
                        );
                        if (fault)
                        {
                            var failure =
                                error as CommunicationException
                                ?? new CommunicationException(
                                    CommunicationError.Connect,
                                    "连接尝试失败。",
                                    error
                                );
                            if (
                                info != null
                                && failure.Error
                                    is CommunicationError.Receive
                                        or CommunicationError.Decode
                                        or CommunicationError.FrameIdleTimeout
                                        or CommunicationError.FrameAssemblyTimeout
                            )
                                _traffic.ReceiveErrors();
                            Schedule(() => Report(failure, info?.Id));
                        }
                    }
                }
                notifications = _notifications;
                if (!delay.HasValue && !ready.Task.IsCompleted)
                {
                    if (canceled)
                        ready.TrySetCanceled();
                    else
                        ready.TrySetException(error!);
                }
            }
            await notifications.ConfigureAwait(false);
            if (!delay.HasValue)
            {
                generation.Dispose();
                return;
            }
            retrying = true;
        }
    }
    #endregion


    #region 请求提交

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
    /// <exception cref="InvalidOperationException">当前未连接、请求容量已满或流水号正在使用</exception>
    /// <exception cref="OperationCanceledException">调用方取消请求</exception>
    /// <exception cref="TimeoutException">请求超过总期限</exception>
    /// <exception cref="CommunicationException">会话中断或请求未完整提交</exception>
    public Task<DataReceivedEventArgs> RequestAsync(
        byte[] data,
        Func<DataReceivedEventArgs, bool> match,
        TimeSpan timeout,
        CancellationToken cancellationToken = default,
        long? correlationId = null
    )
    {
        MessageRouter? router;
        lock (_gate)
        {
            ThrowIfDisposed();
            router = _router;
        }
        if (router == null)
            throw new InvalidOperationException("当前未连接。");
        return router.RequestAsync(data, match, timeout, cancellationToken, correlationId);
    }

    /// <summary>
    /// 观察整个数组的入队和写入结果
    /// </summary>
    /// <param name="data">非空数据</param>
    /// <param name="cancellationToken">取消排队或写入</param>
    /// <returns>本次请求的两阶段结果</returns>
    public SendOperation Enqueue(byte[] data, CancellationToken cancellationToken = default) =>
        Enqueue(data, 0, data?.Length ?? 0, cancellationToken);

    /// <summary>
    /// 发送数组片段，返回任务后原数组可复用
    /// </summary>
    /// <param name="data">原始数据</param>
    /// <param name="offset">起始下标</param>
    /// <param name="count">正字节数</param>
    /// <param name="cancellationToken">取消排队或写入</param>
    /// <returns>本地写入结果</returns>
    public Task<SendResult> SendAsync(
        byte[] data,
        int offset,
        int count,
        CancellationToken cancellationToken = default
    ) => Enqueue(data, offset, count, cancellationToken).Completion;

    /// <summary>
    /// 复制指定片段并绑定当前会话
    /// </summary>
    /// <param name="data">原始数据</param>
    /// <param name="offset">起始下标</param>
    /// <param name="count">正字节数</param>
    /// <param name="cancellationToken">取消排队或写入</param>
    /// <returns>入队通知和最终结果</returns>
    public SendOperation Enqueue(
        byte[] data,
        int offset,
        int count,
        CancellationToken cancellationToken = default
    )
    {
        Guard.Stream(data, offset, count);
        SendQueue? queue;
        lock (_gate)
        {
            ThrowIfDisposed();
            queue = _queue;
        }
        if (queue == null)
            return SendOperation.Rejected(SendStatus.Unavailable);
        return _traffic.Track(queue.Submit(data, offset, count, cancellationToken));
    }
    #endregion


    #region 事件分发
    /// <summary>
    /// 提交有变化的状态并按顺序通知
    /// </summary>
    /// <param name="next">新状态</param>
    /// <param name="id">关联会话</param>
    private void Transition(ConnectionState next, Guid? id)
    {
        if (_state == next)
            return;
        var args = new StateChangedEventArgs(_state, next, id);
        _state = next;
        Schedule(() =>
        {
            Notify(StateChanged, args, id);
            if (args.Previous == ConnectionState.Connected)
                Notify(Disconnected, args, id);
        });
    }

    /// <summary>
    /// 在默认调度器串行执行生命周期通知
    /// </summary>
    /// <param name="callback">已隔离订阅异常的通知入口</param>
    private void Schedule(Action callback)
    {
        _notifications = _notifications.ContinueWith(
            _ => callback(),
            CancellationToken.None,
            TaskContinuationOptions.None,
            TaskScheduler.Default
        );
    }

    /// <summary>
    /// 逐个调用订阅者并隔离同步异常
    /// </summary>
    /// <param name="handlers">事件快照</param>
    /// <param name="args">通知参数</param>
    /// <param name="id">关联会话</param>
    /// <typeparam name="T">事件参数类型</typeparam>
    private void Notify<T>(EventHandler<T>? handlers, T args, Guid? id)
        where T : EventArgs =>
        Callbacks.Raise(_traffic, this, handlers, args, error => Report(error, id));

    /// <summary>
    /// 隔离诊断订阅异常，避免递归报告
    /// </summary>
    /// <param name="error">通信故障</param>
    /// <param name="id">关联会话</param>
    private void Report(CommunicationException error, Guid? id)
    {
        Callbacks.Raise(_traffic, this, Diagnostic, new DiagnosticEventArgs(error, id));
    }
    #endregion
}
