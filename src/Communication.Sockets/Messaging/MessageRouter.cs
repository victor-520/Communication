using System;
using System.Collections.Generic;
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
    private Pending? _probe;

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
        }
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
            return await ExchangeAsync(copy, match, correlationId ?? 0, false, deadline.Token)
                .ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (!token.IsCancellationRequested)
        {
            if (!timer.IsCancellationRequested)
                throw Offline();
            throw new TimeoutException("请求超时。");
        }
        finally
        {
            lock (_pending)
            {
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
    /// <param name="match">业务匹配器，探测时为空</param>
    /// <param name="key">关联键</param>
    /// <param name="probe">是否使用独立探测槽</param>
    /// <param name="token">本轮期限</param>
    /// <returns>成功匹配的帧</returns>
    private async Task<DataReceivedEventArgs> ExchangeAsync(
        byte[] data,
        Func<DataReceivedEventArgs, bool>? match,
        long key,
        bool probe,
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
            if (probe)
                _probe = entry;
            else
            {
                if (_options.IsolatedRequestId != null)
                {
                    if (key <= _highestId)
                        throw new InvalidOperationException("隔离请求的流水号必须严格递增。");
                    _highestId = key;
                }
                else if (_pending.ContainsKey(key))
                    throw new InvalidOperationException("流水号已在使用。");
                _pending.Add(key, entry);
            }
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
                    Close();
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
                if (!probe && _options.IsolatedRequestId == null)
                    Close();
                throw;
            }
        }
        finally
        {
            lock (_pending)
            {
                if (probe)
                    _probe = null;
                else
                    _pending.Remove(key);
            }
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
    internal void Close()
    {
        lock (_pending)
        {
            if (_closed)
                return;
            _traffic.Activity?.Close();
            _closed = true;
            Events?.Close();
            foreach (var entry in _pending.Values)
                entry.Result.TrySetCanceled();
            _probe?.Result.TrySetCanceled();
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
        Pending? probe;
        bool hasRequests;
        long? highestId;
        lock (_pending)
        {
            if (_closed)
                return;
            version = _sequence;
            probe = _probe;
            hasRequests = _pending.Count != 0;
            highestId = _highestId;
        }
        _traffic.MessagesReceived();
        if (frame.Length == 0 && !_options.DeliverEmpty)
            return;
        _traffic.Activity?.Routed();
        try
        {
            if (_heartbeat != null && _heartbeat.Match(frame))
            {
                if (probe?.Writing == true)
                    probe.Result.TrySetResult(frame);
                return;
            }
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
                        return;
                }
                else if (entry.Writing && entry.Version <= version && entry.Match!(frame))
                {
                    bool matched = entry.Result.TrySetResult(frame);
                    if (matched ? !_options.PublishResponses : highestId.HasValue)
                        return;
                }
            }
        }
        catch (Exception)
        {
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
    /// <returns>随连接停止的探测任务</returns>
    internal async Task MonitorAsync(Task opening)
    {
        if (_heartbeat == null)
            return;
        lock (_pending)
        {
            if (_closed)
                return;
            _leases++;
        }
        int failures = 0;
        try
        {
            await opening.ConfigureAwait(false);
            while (true)
            {
                await Task.Delay(_heartbeat.Interval, _stop.Token).ConfigureAwait(false);
                using var timeout = CancellationTokenSource.CreateLinkedTokenSource(
                    _stop.Token,
                    CancellationToken.None
                );
                timeout.CancelAfter(_heartbeat.Timeout);
                try
                {
                    await ExchangeAsync(_heartbeat.Packet, null, 0, true, timeout.Token)
                        .ConfigureAwait(false);
                    failures = 0;
                }
                catch (Exception ex)
                    when (ex is OperationCanceledException or CommunicationException)
                {
                    if (_stop.IsCancellationRequested)
                        return;
                    if (++failures >= _heartbeat.FailureLimit)
                        throw new CommunicationException(
                            CommunicationError.Heartbeat,
                            "连续心跳失败。"
                        );
                }
            }
        }
        catch (OperationCanceledException) when (_stop.IsCancellationRequested) { }
        finally
        {
            ReleaseLease();
        }
    }
    #endregion

    #region 嵌套类型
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
        internal readonly Func<DataReceivedEventArgs, bool>? Match;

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
        internal Pending(long version, Func<DataReceivedEventArgs, bool>? match)
        {
            Version = version;
            Match = match;
        }
        #endregion
    }
    #endregion
}
