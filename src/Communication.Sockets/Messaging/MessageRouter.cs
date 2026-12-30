using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;

namespace Communication.Sockets;

/// <summary>
/// 单连接的请求登记、应答仲裁和业务消息分发
/// </summary>
internal sealed class MessageRouter
{
    #region Field
    /// <summary>
    /// 流水号到在途请求的映射，串行模式固定使用零
    /// </summary>
    private readonly Dictionary<long, Pending> _pending = new();

    /// <summary>
    /// 无流水号协议的唯一发送许可
    /// </summary>
    private readonly SemaphoreSlim _serial = new(1, 1);

    /// <summary>
    /// 中断所有等待及心跳调度
    /// </summary>
    private readonly CancellationTokenSource _stop = new();

    /// <summary>
    /// 本次连接专属写队列
    /// </summary>
    private readonly SendQueue _send;

    /// <summary>
    /// 业务分发与资源限制
    /// </summary>
    private readonly MessageOptions _options;

    /// <summary>
    /// 可选的心跳保留协议
    /// </summary>
    private readonly HeartbeatOptions? _heartbeat;

    /// <summary>
    /// 本次会话的统计入口
    /// </summary>
    private readonly Traffic _traffic;

    /// <summary>
    /// 含候位请求的总数
    /// </summary>
    private int _count;

    /// <summary>
    /// 待发送请求副本合计字节数
    /// </summary>
    private long _bytes;

    /// <summary>
    /// 登记代次，拒绝匹配器运行期间新增的请求
    /// </summary>
    private long _sequence;

    /// <summary>
    /// 隔离模式只保留本连接已登记的最大编号，跳过的编号也不再接受
    /// </summary>
    private long? _highestId;

    /// <summary>
    /// 本轮探测的响应入口
    /// </summary>
    private Probe? _probe;

    /// <summary>
    /// 同一库实例内跨路由递增，避免新连接复用旧探测号
    /// </summary>
    private static long _nextProbeId;

    /// <summary>
    /// 每个路由只允许启动一次在线探测
    /// </summary>
    private bool _monitorStarted;

    /// <summary>
    /// 关闭后拒绝登记
    /// </summary>
    private bool _closed;

    /// <summary>
    /// 关闭流程、在途请求与心跳各持有一份，最后退出者释放同步资源
    /// </summary>
    private int _leases = 1;
    #endregion

    #region Prop
    /// <summary>
    /// 请求中断触发关闭时的固定原因，普通关闭为空
    /// </summary>
    internal string? RequestCloseReason { get; private set; }

    /// <summary>
    /// 读取循环在投递前检查是否需要通知，避免纯收件箱模式占用分发资源
    /// </summary>
    internal Func<bool>? HasDataSubscribers { private get; set; }

    /// <summary>
    /// 本连接独占的数据事件队列，空值沿用同步调用
    /// </summary>
    internal DataEventDispatcher? Events { get; }

    /// <summary>
    /// 当前会话的主动消息缓存
    /// </summary>
    internal ReceiveQueue Inbox { get; }

    /// <summary>
    /// 包含候位请求的业务容量占用，不含独立心跳
    /// </summary>
    internal int PendingCount
    {
        get
        {
            lock (_pending)
                return _count;
        }
    }
    #endregion

    #region Ctor
    /// <summary>
    /// 绑定当前连接的唯一写队列
    /// </summary>
    /// <param name="send">本次写队列</param>
    /// <param name="options">业务策略</param>
    /// <param name="traffic">流量统计</param>
    /// <param name="heartbeat">仅客户端按需启用的探测协议</param>
    internal MessageRouter(
        SendQueue send,
        MessageOptions options,
        Traffic traffic,
        HeartbeatOptions? heartbeat = null
    )
    {
        _send = send;
        _options = options;
        _traffic = traffic;
        _heartbeat = heartbeat;
        if (options.DataEvents is { } settings)
            Events = new DataEventDispatcher(settings, traffic);
        Inbox = new ReceiveQueue(options, traffic);
    }
    #endregion

    #region 业务请求
    /// <summary>
    /// 限定候位资源并在无流水号时串行发送
    /// </summary>
    /// <param name="data">请求内容</param>
    /// <param name="match">业务响应条件</param>
    /// <param name="timeout">含候位的期限</param>
    /// <param name="token">调用方取消令牌</param>
    /// <param name="correlationId">协议流水号</param>
    /// <returns>匹配成功的完整帧</returns>
    internal async Task<DataReceivedEventArgs> RequestAsync(
        byte[] data,
        Func<DataReceivedEventArgs, bool> match,
        TimeSpan timeout,
        CancellationToken token,
        long? correlationId
    )
    {
        Guard.Stream(data, 0, data?.Length ?? 0);
        if (match == null)
            throw new ArgumentNullException(nameof(match));
        if (_options.IsolatedRequestId != null && _options.Correlation == null)
            throw new InvalidOperationException("请求隔离必须配置应答流水号解析器。");
        if (correlationId.HasValue != (_options.Correlation != null))
            throw new ArgumentException("流水号与会话关联策略不一致。", nameof(correlationId));
        using var timer = new CancellationTokenSource(Guard.Duration(timeout, nameof(timeout)));
        lock (_pending)
        {
            if (_closed)
                throw Offline();
            if (
                _count >= _options.MaxPendingRequests
                || _bytes + data!.Length > _options.MaxRequestBytes
            )
                throw new InvalidOperationException("请求容量已满。");
            _leases++;
            _count++;
            _bytes += data!.Length;
            _traffic.BeginRequest();
        }
        long started = Stopwatch.GetTimestamp();
        var outcome = Traffic.RequestOutcome.Failed;
        bool acquired = false;
        try
        {
            using var deadline = CancellationTokenSource.CreateLinkedTokenSource(
                token,
                _stop.Token,
                timer.Token
            );
            var copy = data;
            if (_options.IsolatedRequestId is { } readId)
            {
                deadline.Token.ThrowIfCancellationRequested();
                copy = (byte[])data.Clone();
                long? actual;
                try
                {
                    actual = readId(copy);
                }
                catch (Exception)
                {
                    _traffic.CallbackError();
                    throw new CommunicationException(
                        CommunicationError.Callback,
                        "请求流水号解析异常。"
                    );
                }
                if (actual != correlationId)
                    throw new ArgumentException(
                        "请求报文与登记流水号不一致。",
                        nameof(correlationId)
                    );
            }
            if (!correlationId.HasValue)
            {
                var permission = _serial.WaitAsync(deadline.Token);
                if (!permission.IsCompleted)
                    copy = (byte[])data.Clone();
                await permission.ConfigureAwait(false);
                acquired = true;
            }
            var response = await ExchangeAsync(copy, match, correlationId ?? 0, deadline.Token)
                .ConfigureAwait(false);
            outcome = Traffic.RequestOutcome.Success;
            return response;
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            outcome = Traffic.RequestOutcome.Canceled;
            throw;
        }
        catch (OperationCanceledException)
        {
            if (!timer.IsCancellationRequested)
                throw Offline();
            outcome = Traffic.RequestOutcome.Timeout;
            throw new TimeoutException("请求超时。");
        }
        finally
        {
            lock (_pending)
            {
                _traffic.EndRequest(
                    outcome,
                    outcome == Traffic.RequestOutcome.Success
                        ? TimeSpan.FromTicks(
                            (long)(
                                (Stopwatch.GetTimestamp() - started)
                                * (double)TimeSpan.TicksPerSecond
                                / Stopwatch.Frequency
                            )
                        )
                        : TimeSpan.Zero
                );
                _count--;
                _bytes -= data.Length;
            }
            if (acquired)
                _serial.Release();
            ReleaseLease();
        }
    }

    /// <summary>
    /// 先登记再提交，响应与取消共用单一完成源
    /// </summary>
    /// <param name="data">发送内容</param>
    /// <param name="match">业务匹配器</param>
    /// <param name="key">关联键</param>
    /// <param name="token">本轮取消令牌</param>
    /// <returns>成功匹配的帧</returns>
    private async Task<DataReceivedEventArgs> ExchangeAsync(
        byte[] data,
        Func<DataReceivedEventArgs, bool> match,
        long key,
        CancellationToken token
    )
    {
        Pending entry;
        Task<SendResult> completion;
        lock (_pending)
        {
            if (_closed)
                throw Offline();
            token.ThrowIfCancellationRequested();
            entry = new Pending(++_sequence, match);
            if (_options.IsolatedRequestId != null)
            {
                if (key <= _highestId)
                    throw new InvalidOperationException("隔离请求的流水号必须严格递增。");
                _highestId = key;
            }
            else if (_pending.ContainsKey(key))
                throw new InvalidOperationException("流水号已在使用。");
            _pending.Add(key, entry);
            completion = _traffic
                .Track(
                    _send.Submit(data, 0, data.Length, token, writing: () => entry.Writing = true)
                )
                .Completion;
        }
        try
        {
            using var cancel = token.Register(() => entry.Result.TrySetCanceled());
            var sent = await completion.ConfigureAwait(false);
            if (sent.Status != SendStatus.Sent)
            {
                if (sent.Status == SendStatus.Unknown)
                    Close("RequestWriteUnknown");
                if (sent.Reason == SendStatus.Unavailable)
                    throw Offline();
                if (sent.Status == SendStatus.Unknown && sent.Reason != SendStatus.Canceled)
                    throw new CommunicationException(CommunicationError.Send, "请求写入结果未知。");
                token.ThrowIfCancellationRequested();
                if (
                    sent.Error is CommunicationException budget
                    && sent.Status == SendStatus.QueueFull
                )
                    throw budget;
                throw new CommunicationException(CommunicationError.Send, "请求未完整提交。");
            }
            try
            {
                return await entry.Result.Task.ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                // 仅完整发送且已永久排除编号复用时，才可保留业务连接。
                if (_options.IsolatedRequestId == null)
                    Close("RequestInterrupted");
                throw;
            }
        }
        finally
        {
            lock (_pending)
                _pending.Remove(key);
        }
    }

    /// <summary>
    /// 创建不包含业务数据的断线错误
    /// </summary>
    /// <returns>连接不可用故障</returns>
    private static CommunicationException Offline() =>
        new(CommunicationError.Receive, "请求所属连接已关闭。");

    /// <summary>
    /// 撤销当前请求并阻止旧连接再次发送
    /// </summary>
    internal void Close() => Close(null);

    /// <summary>
    /// 仅首次关闭可写入原因，保留先发生的故障
    /// </summary>
    /// <param name="reason">请求触发的固定关闭原因，其他来源为空</param>
    private void Close(string? reason)
    {
        lock (_pending)
        {
            if (_closed)
                return;
            _traffic.Activity?.Close();
            RequestCloseReason = reason;
            _closed = true;
            Events?.Close();
            foreach (var entry in _pending.Values)
                entry.Result.TrySetCanceled();
        }
        Inbox.Close();
        _stop.Cancel();
        _send.Close();
        ReleaseLease();
    }

    /// <summary>
    /// 仅在停止回调、串行许可和心跳均已退出后回收资源
    /// </summary>
    private void ReleaseLease()
    {
        lock (_pending)
        {
            if (--_leases != 0)
                return;
        }
        _serial.Dispose();
        _stop.Dispose();
    }
    #endregion

    #region 消息分流
    /// <summary>
    /// 在唯一读取循环上优先识别心跳，再按登记快照匹配业务响应
    /// </summary>
    /// <param name="frame">本次完整帧</param>
    /// <param name="report">隔离后的异常通知</param>
    /// <param name="dispatch">主动消息入口</param>
    internal void Route(
        DataReceivedEventArgs frame,
        Action<CommunicationException> report,
        Action<DataReceivedEventArgs> dispatch
    )
    {
        long version;
        Probe? probe;
        bool hasRequests;
        long? highestId;
        lock (_pending)
        {
            if (_closed)
                return;
            version = _sequence;
            // 在协议回调前快照写入状态，排队期间收到的帧不能完成本轮。
            probe = _probe?.Writing == true ? _probe : null;
            hasRequests = _pending.Count != 0;
            highestId = _highestId;
        }
        _traffic.MessagesReceived();
        if (frame.Length == 0 && !_options.DeliverEmpty)
            return;
        _traffic.Activity?.Routed();
        if (_heartbeat != null)
        {
            long? id;
            try
            {
                id = _heartbeat.ReadId(frame);
            }
            catch (Exception)
            {
                _traffic.CallbackError();
                if (probe != null)
                    probe.InvalidResponse = true;
                report(
                    new CommunicationException(CommunicationError.Callback, "心跳应答解析异常。")
                );
                return;
            }
            if (id.HasValue)
            {
                if (probe == null || id.Value != probe.Id || !probe.Result.TrySetResult(true))
                    _traffic.UnexpectedResponse();
                return;
            }
        }
        try
        {
            long? key =
                !hasRequests && !highestId.HasValue ? null
                : _options.Correlation == null ? 0L
                : _options.Correlation(frame);
            if (key.HasValue)
            {
                Pending? entry;
                lock (_pending)
                    _pending.TryGetValue(key.Value, out entry);
                // 已结束的编号不会再次登记。即使最后一个请求已退出，也要识别迟到或重复帧。
                if (entry == null || entry.Result.Task.IsCompleted)
                {
                    if (key.Value <= highestId)
                    {
                        _traffic.UnexpectedResponse();
                        return;
                    }
                }
                else if (entry.Writing && entry.Version <= version && entry.Match(frame))
                {
                    bool matched = entry.Result.TrySetResult(frame);
                    if (!matched && highestId.HasValue)
                        _traffic.UnexpectedResponse();
                    if (matched ? !_options.PublishResponses : highestId.HasValue)
                        return;
                }
            }
        }
        catch (Exception)
        {
            _traffic.CallbackError();
            report(new CommunicationException(CommunicationError.Callback, "消息匹配器异常。"));
        }
        if (_stop.IsCancellationRequested)
            return;
        Inbox.Publish(frame);
        if (Events == null)
            dispatch(frame);
        else if (HasDataSubscribers?.Invoke() != false)
            Events.Post(frame, dispatch);
    }
    #endregion

    #region 在线探测
    /// <summary>
    /// 串行调度探测，达到连续失败阈值后中断当前连接
    /// </summary>
    /// <param name="opening">上线通知完成前不启动探测</param>
    /// <param name="report">报告不要求断开的本地故障</param>
    /// <returns>随连接停止的探测任务</returns>
    internal async Task MonitorAsync(Task opening, Action<CommunicationException> report)
    {
        if (_heartbeat == null)
            return;
        lock (_pending)
        {
            if (_closed || _monitorStarted)
                return;
            _monitorStarted = true;
            _leases++;
        }
        int failures = 0;
        try
        {
            await opening.ConfigureAwait(false);
            while (true)
            {
                await Task.Delay(_heartbeat.Interval, _stop.Token).ConfigureAwait(false);
                _stop.Token.ThrowIfCancellationRequested();
                long id = _heartbeat.Correlated ? Interlocked.Increment(ref _nextProbeId) : 0;
                byte[] packet;
                try
                {
                    packet = _heartbeat.CreatePacket(id);
                    Guard.Stream(packet, 0, packet?.Length ?? 0);
                }
                catch (Exception)
                {
                    _traffic.CallbackError();
                    if (!_stop.IsCancellationRequested)
                        report(
                            new CommunicationException(
                                CommunicationError.Callback,
                                "心跳报文生成异常。"
                            )
                        );
                    continue;
                }
                var success = await ProbeAsync(_heartbeat, packet!, id, report)
                    .ConfigureAwait(false);
                if (success.HasValue)
                    _traffic.Heartbeat(success.Value);
                if (success == true)
                    failures = 0;
                else if (success == false && ++failures >= _heartbeat.FailureLimit)
                    throw new CommunicationException(
                        CommunicationError.Heartbeat,
                        "心跳已发送，连续等待应答超时。"
                    );
            }
        }
        catch (OperationCanceledException) when (_stop.IsCancellationRequested) { }
        finally
        {
            ReleaseLease();
        }
    }

    /// <summary>
    /// 在写入前登记独立槽，完整提交后才采纳应答或判定远端超时
    /// </summary>
    /// <param name="options">本连接的探测策略</param>
    /// <param name="packet">本轮探测报文</param>
    /// <param name="id">保留的探测编号</param>
    /// <param name="report">本地排队异常的通知入口</param>
    /// <returns>匹配成功返回真，应答超时返回假，无法判断时返回空</returns>
    private async Task<bool?> ProbeAsync(
        HeartbeatOptions options,
        byte[] packet,
        long id,
        Action<CommunicationException> report
    )
    {
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(
            _stop.Token,
            CancellationToken.None
        );
        if (!options.Correlated)
            deadline.CancelAfter(options.Timeout);
        var probe = new Probe(id);
        using var cancel = deadline.Token.Register(() => probe.Result.TrySetResult(false));
        try
        {
            Task<SendResult> completion;
            lock (_pending)
            {
                if (_closed)
                    return null;
                _probe = probe;
                completion = _traffic
                    .Track(
                        _send.Submit(
                            packet,
                            0,
                            packet.Length,
                            deadline.Token,
                            writing: () => probe.Writing = true
                        )
                    )
                    .Completion;
            }
            var sent = await completion.ConfigureAwait(false);
            // 主动关闭可先取消在途写入，再由队列完成清理。停止引起的取消不属于发送故障。
            if (
                sent.Reason == SendStatus.Unavailable
                || (sent.Reason == SendStatus.Canceled && _stop.IsCancellationRequested)
            )
                return null;
            if (sent.Status != SendStatus.Sent)
            {
                if (
                    !probe.Writing
                    && sent.Status
                        is SendStatus.QueueFull
                            or SendStatus.TimedOut
                            or SendStatus.Canceled
                )
                {
                    if (!_stop.IsCancellationRequested)
                        report(
                            new CommunicationException(
                                CommunicationError.HeartbeatQueue,
                                "心跳排队超时或发送容量不足。"
                            )
                        );
                    return null;
                }
                throw new CommunicationException(
                    CommunicationError.Send,
                    "心跳写入失败或结果未知。"
                );
            }
            if (_stop.IsCancellationRequested)
                return null;
            if (options.Correlated)
                deadline.CancelAfter(options.Timeout);
            if (await probe.Result.Task.ConfigureAwait(false))
                return true;
            return probe.InvalidResponse || _stop.IsCancellationRequested ? null : false;
        }
        finally
        {
            lock (_pending)
                _probe = null;
        }
    }
    #endregion

    #region 嵌套类型
    /// <summary>
    /// 单轮心跳的独立应答槽，不占用业务编号或请求额度
    /// </summary>
    private sealed class Probe
    {
        #region Field
        /// <summary>
        /// 当前探测编号，固定模式使用零
        /// </summary>
        internal readonly long Id;

        /// <summary>
        /// 开始写入后才接受应答
        /// </summary>
        internal volatile bool Writing;

        /// <summary>
        /// 本轮解析异常时不能据此判定远端无响应
        /// </summary>
        internal volatile bool InvalidResponse;

        /// <summary>
        /// 首个匹配应答与期限竞争，延续不阻塞读取线程
        /// </summary>
        internal readonly TaskCompletionSource<bool> Result = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        #endregion

        #region Ctor
        /// <summary>
        /// 固定本轮的关联条件
        /// </summary>
        /// <param name="id">探测编号</param>
        internal Probe(long id) => Id = id;
        #endregion
    }

    /// <summary>
    /// 单个响应的竞争终点
    /// </summary>
    private sealed class Pending
    {
        #region Field
        /// <summary>
        /// 本次登记的顺序
        /// </summary>
        internal readonly long Version;

        /// <summary>
        /// 写端开始提交前禁止抢占上报帧
        /// </summary>
        internal volatile bool Writing;

        /// <summary>
        /// 业务判定条件
        /// </summary>
        internal readonly Func<DataReceivedEventArgs, bool> Match;

        /// <summary>
        /// 防止业务延续同步占用读取线程
        /// </summary>
        internal readonly TaskCompletionSource<DataReceivedEventArgs> Result = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        #endregion

        #region Ctor
        /// <summary>
        /// 记录请求的匹配范围
        /// </summary>
        /// <param name="version">登记顺序</param>
        /// <param name="match">业务条件</param>
        internal Pending(long version, Func<DataReceivedEventArgs, bool> match)
        {
            Version = version;
            Match = match;
        }
        #endregion
    }
    #endregion
}
