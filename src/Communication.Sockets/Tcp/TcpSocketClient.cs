using System;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;

namespace Communication.Sockets;

/// <summary>
/// 支持手动重连的 TCP 客户端，每次连接独占收发通道，按原始字节块通知
/// </summary>
public sealed class TcpSocketClient : ITcpClient
{
    #region Field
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
    /// 累计确认写入量
    /// </summary>
    private long _sent;

    /// <summary>
    /// 累计读取量
    /// </summary>
    private long _received;

    /// <summary>
    /// 累计满载拒绝数
    /// </summary>
    private long _rejected;
    #endregion


    #region Prop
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
    public SocketStatistics Statistics =>
        new(
            Interlocked.Read(ref _sent),
            Interlocked.Read(ref _received),
            Interlocked.Read(ref _rejected)
        );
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
    /// <exception cref="NotSupportedException">启用了自动重连或帧解码</exception>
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
        if (options.Reconnect.MaxAttempts != 0 || options.DecoderFactory != null)
            throw new NotSupportedException("当前仅支持手动重连和原始字节块。");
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
    /// 结束原连接后建立一次新连接，不迁移排队请求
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
        Socket? socket = null;
        SessionInfo? info = null;
        Exception? error = null;
        try
        {
            await previous.ConfigureAwait(false);
            generation.Token.ThrowIfCancellationRequested();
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
                        n => Interlocked.Add(ref _sent, n)
                    );
                    lock (_gate)
                    {
                        attempt.Token.ThrowIfCancellationRequested();
                        if (_generation != generation)
                            throw new OperationCanceledException();
                        _session = info = snapshot;
                        _queue = queue;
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
            var send = queue.RunAsync();
            var receive = ReceiveAsync(socket, info, connected, generation.Token);
            await Task.WhenAny(send, receive).ConfigureAwait(false);
            queue.Close();
            try
            {
                await Task.WhenAll(send, receive).ConfigureAwait(false);
            }
            catch (Exception) when (send.IsFaulted)
            {
                // 套接字关闭也可能令读取失败，优先保留原始写入故障。
                await send.ConfigureAwait(false);
            }
        }
        catch (Exception ex)
        {
            error = ex is OperationCanceledException or TimeoutException or CommunicationException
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
            Task notifications;
            lock (_gate)
            {
                if (_generation == generation)
                {
                    _generation = null;
                    _session = null;
                    _queue = null;
                    if (_state != ConnectionState.Disposed)
                    {
                        bool fault =
                            !generation.IsCancellationRequested
                            && error != null
                            && error is not OperationCanceledException;
                        Transition(
                            fault ? ConnectionState.Faulted : ConnectionState.Disconnected,
                            info?.Id
                        );
                        if (fault && info != null && error is CommunicationException failure)
                            Schedule(() => Report(failure, info.Id));
                    }
                }
                notifications = _notifications;
            }
            generation.Dispose();
            if (info == null)
            {
                if (error == null || error is OperationCanceledException)
                    ready.TrySetCanceled();
                else
                    ready.TrySetException(error);
            }
            await notifications.ConfigureAwait(false);
        }
    }

    /// <summary>
    /// 唯一读取入口，等待同步订阅者返回形成接收背压
    /// </summary>
    /// <param name="socket">本代套接字</param>
    /// <param name="info">本代身份</param>
    /// <param name="connected">连接就绪通知</param>
    /// <param name="token">本代停止令牌</param>
    /// <returns>对端关闭或本代停止时完成的任务</returns>
    private async Task ReceiveAsync(
        Socket socket,
        SessionInfo info,
        Task connected,
        CancellationToken token
    )
    {
        await connected.ConfigureAwait(false);
        var buffer = new byte[16384];
        while (!token.IsCancellationRequested)
        {
            int count = await socket
                .ReceiveAsync(new ArraySegment<byte>(buffer), SocketFlags.None)
                .ConfigureAwait(false);
            if (count == 0)
                return;
            Interlocked.Add(ref _received, count);
            if (token.IsCancellationRequested)
                return;
            DispatchRaw(buffer, count, info);
        }
    }

    /// <summary>
    /// 将读取块交给统一分发入口，后续解码与请求匹配沿用此数据源
    /// </summary>
    /// <param name="buffer">循环复用的缓冲区</param>
    /// <param name="count">本次有效长度</param>
    /// <param name="info">原连接身份</param>
    private void DispatchRaw(byte[] buffer, int count, SessionInfo info)
    {
        Notify(
            DataReceived,
            new DataReceivedEventArgs(buffer, count, info.RemoteEndPoint, info.Id),
            info.Id
        );
    }
    #endregion


    #region 请求提交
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
        if (data == null)
            throw new ArgumentNullException(nameof(data));
        if (offset < 0 || offset > data.Length)
            throw new ArgumentOutOfRangeException(nameof(offset));
        if (count <= 0 || count > data.Length - offset)
            throw new ArgumentOutOfRangeException(nameof(count));
        SendQueue? queue;
        lock (_gate)
        {
            ThrowIfDisposed();
            queue = _queue;
        }
        if (queue == null)
            return SendOperation.Rejected(SendStatus.Unavailable);
        var op = queue.Submit(data, offset, count, cancellationToken);
        if (
            op.Admission.Status == TaskStatus.RanToCompletion
            && op.Admission.Result == SendStatus.QueueFull
        )
            Interlocked.Increment(ref _rejected);
        return op;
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
        where T : EventArgs
    {
        if (handlers == null)
            return;
        foreach (EventHandler<T> handler in handlers.GetInvocationList())
        {
            try
            {
                handler(this, args);
            }
            catch (Exception ex)
            {
                Report(
                    new CommunicationException(CommunicationError.Callback, "事件订阅者异常。", ex),
                    id
                );
            }
        }
    }

    /// <summary>
    /// 隔离诊断订阅异常，避免递归报告
    /// </summary>
    /// <param name="error">通信故障</param>
    /// <param name="id">关联会话</param>
    private void Report(CommunicationException error, Guid? id)
    {
        var handlers = Diagnostic;
        if (handlers == null)
            return;
        var args = new DiagnosticEventArgs(error, id);
        foreach (EventHandler<DiagnosticEventArgs> handler in handlers.GetInvocationList())
        {
            try
            {
                handler(this, args);
            }
            catch (Exception)
            { /* 诊断回调不得再次触发诊断。 */
            }
        }
    }
    #endregion
}
