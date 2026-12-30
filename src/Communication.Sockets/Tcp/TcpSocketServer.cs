using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;

namespace Communication.Sockets;

/// <summary>
/// 管理多条独立 TCP 会话的异步监听器
/// </summary>
public sealed class TcpSocketServer : ITcpServer
{
    #region Field
    /// <inheritdoc />
    public event EventHandler<StateChangedEventArgs>? StateChanged;

    /// <inheritdoc />
    public event EventHandler<DiagnosticEventArgs>? Diagnostic;

    /// <inheritdoc />
    public event EventHandler<SessionEventArgs>? SessionOpened;

    /// <inheritdoc />
    public event EventHandler<SessionEventArgs>? SessionClosed;

    /// <summary>
    /// 任一会话读到完整帧时触发，携带原会话标识
    /// </summary>
    public event EventHandler<DataReceivedEventArgs>? DataReceived;

    /// <summary>
    /// 不可变的本地绑定及容量配置
    /// </summary>
    private readonly TcpServerOptions _options;

    /// <summary>
    /// 本地绑定与后台任务的唯一所有者
    /// </summary>
    private readonly BoundEndpoint _binding;

    /// <summary>
    /// 跨启动周期保留的流量计数
    /// </summary>
    private readonly Traffic _traffic;

    /// <summary>
    /// 启用预算时轮换广播首个尝试准入的目标
    /// </summary>
    private int _broadcastStart;

    /// <summary>
    /// 以连接身份登记可定向操作的会话
    /// </summary>
    private readonly Dictionary<Guid, TcpSession> _sessions = new();

    /// <summary>
    /// 保留下线通知仍在执行的任务，停止时一并等待
    /// </summary>
    private readonly HashSet<Task> _running = new();

    /// <summary>
    /// 在绑定锁内发布和撤销，停止监听时立即唤醒本轮扫描
    /// </summary>
    private CancellationTokenSource? _stopScan;
    #endregion


    #region Prop
    /// <summary>
    /// 当前或最近一次监听的扫描任务，未启用时始终为已完成任务
    /// </summary>
    internal Task IdleScan { get; private set; } = Task.CompletedTask;

    /// <summary>
    /// 是否有服务端订阅者需要会话数据
    /// </summary>
    internal bool HasDataSubscribers => DataReceived != null;

    /// <inheritdoc />
    public ConnectionState State => _binding.State;

    /// <inheritdoc />
    public IPEndPoint? LocalEndPoint => _binding.Local;

    /// <inheritdoc />
    public SocketStatistics Statistics => _traffic.Capture(null, SessionCount);

    /// <inheritdoc />
    public IReadOnlyList<ITcpSession> Sessions
    {
        get
        {
            lock (_binding.Gate)
                return Array.AsReadOnly<ITcpSession>(_sessions.Values.ToArray());
        }
    }

    /// <summary>
    /// 读取时刻的在线数量
    /// </summary>
    public int SessionCount
    {
        get
        {
            lock (_binding.Gate)
                return _sessions.Count;
        }
    }
    #endregion


    #region Ctor
    /// <summary>
    /// 创建尚未绑定的端点
    /// </summary>
    /// <param name="options">本地绑定与传输配置</param>
    public TcpSocketServer(TcpServerOptions options)
    {
        _options = options ?? throw new ArgumentNullException(nameof(options));
        if (options.Messages == null)
            throw new ArgumentException("缺少消息策略。", nameof(options));
        _traffic = new Traffic(limit: options.MaxTotalSendBytes, multiple: options.MaxSessions > 1);
        _binding = new BoundEndpoint(
            args => Callbacks.Raise(_traffic, this, StateChanged, args, Failure),
            Failure,
            () => _stopScan?.Cancel()
        );
    }
    #endregion


    #region Override ITcpServer
    /// <inheritdoc />
    public Task StartAsync(CancellationToken cancellationToken = default) =>
        _binding.Start(
            _options.LocalEndPoint,
            SocketType.Stream,
            socket => socket.Listen(_options.Backlog),
            RunAsync,
            cancellationToken
        );

    /// <inheritdoc />
    public Task StopAsync(CancellationToken cancellationToken = default) =>
        _binding.Stop(false, cancellationToken);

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
    private void Failure(CommunicationException error) =>
        Callbacks.Raise(_traffic, this, Diagnostic, new DiagnosticEventArgs(error));
    #endregion


    #region 会话操作
    /// <summary>
    /// 向指定会话发送，已移除的标识返回 Unavailable
    /// </summary>
    /// <param name="sessionId">原会话标识</param>
    /// <param name="data">非空字节序列</param>
    /// <param name="cancellationToken">发送取消令牌</param>
    /// <returns>本机提交结果</returns>
    public Task<SendResult> SendAsync(
        Guid sessionId,
        byte[] data,
        CancellationToken cancellationToken = default
    )
    {
        Guard.Stream(data, 0, data?.Length ?? 0);
        return Find(sessionId)?.SendAsync(data!, cancellationToken)
            ?? Task.FromResult(new SendResult(SendStatus.Unavailable, 0));
    }

    /// <summary>
    /// 逐个提交到当前会话的独立队列，启用预算时轮换起点，部分目标可能因容量不足返回 QueueFull
    /// </summary>
    /// <param name="data">非空字节序列</param>
    /// <param name="cancellationToken">所有本次发送的取消令牌</param>
    /// <returns>按原会话标识索引的独立结果，包含中途断开的会话</returns>
    public Task<IReadOnlyDictionary<Guid, SendResult>> BroadcastAsync(
        byte[] data,
        CancellationToken cancellationToken = default
    )
    {
        Guard.Stream(data, 0, data?.Length ?? 0);
        ITcpSession[] targets;
        int start = 0;
        lock (_binding.Gate)
        {
            _binding.Current();
            targets = _sessions.Values.ToArray();
            if (_options.MaxTotalSendBytes != 0 && targets.Length > 1)
            {
                start = _broadcastStart % targets.Length;
                _broadcastStart = start + 1;
            }
        }
        var pending = new Dictionary<Guid, Task<SendResult>>(targets.Length);
        for (int i = 0; i < targets.Length; i++)
        {
            var target = targets[start];
            pending.Add(target.Info.Id, target.SendAsync(data!, cancellationToken));
            if (++start == targets.Length)
                start = 0;
        }
        return CollectAsync(pending);
    }

    /// <summary>
    /// 等待各会话提交终态
    /// </summary>
    /// <param name="pending">已发起的独立请求</param>
    /// <returns>按会话标识索引的结果</returns>
    private static async Task<IReadOnlyDictionary<Guid, SendResult>> CollectAsync(
        Dictionary<Guid, Task<SendResult>> pending
    )
    {
        await Task.WhenAll(pending.Values).ConfigureAwait(false);
        return pending.ToDictionary(p => p.Key, p => p.Value.GetAwaiter().GetResult());
    }

    /// <summary>
    /// 停止指定会话，已移除时直接完成
    /// </summary>
    /// <param name="sessionId">原会话标识</param>
    /// <param name="cancellationToken">仅取消等待</param>
    /// <returns>下线完成任务</returns>
    public Task DisconnectAsync(Guid sessionId, CancellationToken cancellationToken = default) =>
        Find(sessionId)?.StopAsync(cancellationToken) ?? Task.CompletedTask;

    /// <summary>
    /// 关闭快照内的所有会话，保留监听
    /// </summary>
    /// <param name="cancellationToken">仅取消等待</param>
    /// <returns>快照内会话的退出任务</returns>
    public Task DisconnectAllAsync(CancellationToken cancellationToken = default) =>
        SocketPlatform.WaitAsync(
            Task.WhenAll(Sessions.Select(s => s.StopAsync())),
            cancellationToken
        );

    /// <summary>
    /// 按原标识查找，避免重连后误操作
    /// </summary>
    /// <param name="id">会话标识</param>
    /// <returns>已移除时为空</returns>
    private TcpSession? Find(Guid id)
    {
        lock (_binding.Gate)
        {
            _binding.Current();
            _sessions.TryGetValue(id, out var session);
            return session;
        }
    }
    #endregion


    #region 监听与回收
    /// <summary>
    /// 每轮监听最多一个扫描任务，锁内只复制引用和复核登记，关闭与通知均在服务端锁外
    /// </summary>
    /// <param name="timeout">会话空闲期限</param>
    /// <param name="token">本轮监听退出令牌</param>
    /// <returns>停止扫描后的完成任务</returns>
    private async Task ScanAsync(TimeSpan timeout, CancellationToken token)
    {
        int interval = (int)Math.Max(10, Math.Min(1000, timeout.TotalMilliseconds / 4));
        try
        {
            while (true)
            {
                await Task.Delay(interval, token).ConfigureAwait(false);
                var now = Stopwatch.GetTimestamp();
                TcpSession[] snapshot;
                lock (_binding.Gate)
                    snapshot = _sessions.Values.ToArray();
                foreach (var session in snapshot)
                {
                    lock (_binding.Gate)
                    {
                        if (token.IsCancellationRequested || State != ConnectionState.Active)
                            return;
                        if (
                            !_sessions.TryGetValue(session.Info.Id, out var current)
                            || !ReferenceEquals(current, session)
                        )
                            continue;
                    }
                    session.ExpireIfIdle(now, timeout);
                }
            }
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested) { }
    }

    /// <summary>
    /// 串行接入并将收发交给独立任务，停止时等待所有下线通知
    /// </summary>
    /// <param name="listener">本轮监听套接字</param>
    /// <returns>接入及会话全部退出的任务</returns>
    private async Task RunAsync(Socket listener)
    {
        using var stopScan = _options.SessionIdleTimeout.HasValue
            ? new CancellationTokenSource()
            : null;
        lock (_binding.Gate)
        {
            if (State == ConnectionState.Active && _options.SessionIdleTimeout is { } timeout)
            {
                _stopScan = stopScan;
                IdleScan = ScanAsync(timeout, stopScan!.Token);
            }
        }
        try
        {
            while (State == ConnectionState.Active)
            {
                Socket accepted;
                try
                {
                    accepted = await listener.AcceptAsync().ConfigureAwait(false);
                }
                catch (SocketException ex)
                    when (ex.SocketErrorCode
                            is SocketError.ConnectionReset
                                or SocketError.ConnectionAborted
                    )
                {
                    if (State == ConnectionState.Active)
                        Failure(
                            new CommunicationException(
                                CommunicationError.Accept,
                                "接入前连接已断开。",
                                ex
                            )
                        );
                    continue;
                }
                try
                {
                    lock (_binding.Gate)
                    {
                        if (State != ConnectionState.Active)
                        {
                            accepted.Dispose();
                            break;
                        }
                        // 下线通知持续阻塞时也限制后台任务数，避免短连接无限堆积。
                        if (
                            _sessions.Count < _options.MaxSessions
                            && _running.Count < 2L * _options.MaxSessions
                        )
                        {
                            accepted.NoDelay = true;
                            var session = new TcpSession(accepted, _options, _traffic);
                            _sessions.Add(session.Info.Id, session);
                            var task = Task.Run(() => session.RunAsync(this));
                            _running.Add(task);
                            _ = task.ContinueWith(
                                RemoveTask,
                                CancellationToken.None,
                                TaskContinuationOptions.ExecuteSynchronously,
                                TaskScheduler.Default
                            );
                            continue;
                        }
                    }
                    accepted.Dispose();
                    Failure(
                        new CommunicationException(
                            CommunicationError.Accept,
                            "活动或清理中的会话达到上限，已关闭新连接。"
                        )
                    );
                }
                catch (Exception ex)
                {
                    accepted.Dispose();
                    Failure(
                        new CommunicationException(
                            CommunicationError.Accept,
                            "初始化新会话失败。",
                            ex
                        )
                    );
                }
            }
        }
        catch (Exception ex)
        {
            throw new CommunicationException(CommunicationError.Accept, "监听接入失败。", ex);
        }
        finally
        {
            stopScan?.Cancel();
            listener.Dispose();
            Task[] tasks;
            TcpSession[] sessions;
            lock (_binding.Gate)
            {
                _stopScan = null;
                tasks = _running.ToArray();
                sessions = _sessions.Values.ToArray();
            }
            foreach (var session in sessions)
                session.Dispose();
            await Task.WhenAll(IdleScan, Task.WhenAll(tasks)).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// 仅移除已经退出的任务
    /// </summary>
    /// <param name="task">本次连接的后台任务</param>
    private void RemoveTask(Task task)
    {
        lock (_binding.Gate)
            _running.Remove(task);
        if (task.Exception is { } error)
            Failure(
                new CommunicationException(CommunicationError.Receive, "会话后台任务异常。", error)
            );
    }

    /// <summary>
    /// 下线事件前撤销会话入口
    /// </summary>
    /// <param name="session">即将下线的连接</param>
    internal void Remove(TcpSession session)
    {
        lock (_binding.Gate)
            _sessions.Remove(session.Info.Id);
    }
    #endregion


    #region 会话通知
    /// <summary>
    /// 首次读取前通知上线
    /// </summary>
    /// <param name="session">新会话</param>
    internal void Opened(TcpSession session) =>
        Callbacks.Raise(
            _traffic,
            this,
            SessionOpened,
            new SessionEventArgs(session),
            e => Report(new DiagnosticEventArgs(e, session.Info.Id))
        );

    /// <summary>
    /// 移除活动记录后通知下线
    /// </summary>
    /// <param name="session">已结束的会话</param>
    internal void Closed(TcpSession session) =>
        Callbacks.Raise(
            _traffic,
            this,
            SessionClosed,
            new SessionEventArgs(session),
            e => Report(new DiagnosticEventArgs(e, session.Info.Id))
        );

    /// <summary>
    /// 转发单会话的完整帧
    /// </summary>
    /// <param name="args">独立数据快照</param>
    /// <param name="failure">当前会话复用的服务端诊断回调</param>
    /// <param name="events">原会话的异步通知队列</param>
    internal void Received(
        DataReceivedEventArgs args,
        Action<CommunicationException> failure,
        DataEventDispatcher? events
    ) => Callbacks.Raise(_traffic, this, DataReceived, args, failure, events);

    /// <summary>
    /// 携带连接身份通知故障
    /// </summary>
    /// <param name="args">关联原会话的诊断</param>
    internal void Report(DiagnosticEventArgs args) =>
        Callbacks.Raise(_traffic, this, Diagnostic, args);
    #endregion
}
