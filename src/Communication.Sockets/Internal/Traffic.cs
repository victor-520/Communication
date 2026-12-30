using System;
using System.Threading;
using System.Threading.Tasks;

namespace Communication.Sockets;

/// <summary>
/// 按套接字统计实际流量，可同时汇入服务端累计值
/// </summary>
internal sealed class Traffic
{
    #region Field
    /// <summary>
    /// 只保护请求终态与连接记录，收发字节和帧计数不进入此锁
    /// </summary>
    private readonly object _metricsGate = new();

    /// <summary>
    /// 已占用请求容量的业务请求总数，含未结束请求
    /// </summary>
    private long _requests;

    /// <summary>
    /// 已成功返回匹配帧的请求数
    /// </summary>
    private long _successfulRequests;

    /// <summary>
    /// 超过请求总期限的次数
    /// </summary>
    private long _timedOutRequests;

    /// <summary>
    /// 调用方取消的业务请求数
    /// </summary>
    private long _canceledRequests;

    /// <summary>
    /// 已准入后因断线、校验或发送等原因失败的请求数
    /// </summary>
    private long _failedRequests;

    /// <summary>
    /// 占用请求容量的未结束请求数，含串行候位
    /// </summary>
    private long _pendingRequests;

    /// <summary>
    /// 最近一次成功请求耗时，含排队，无样本为零
    /// </summary>
    private TimeSpan _lastResponseTime;

    /// <summary>
    /// 成功请求的在线均值，单位为 TimeSpan 刻度，不累加可能溢出的总时长
    /// </summary>
    private double _meanTicks;

    /// <summary>
    /// 成功请求的最大耗时，含排队，无样本为零
    /// </summary>
    private TimeSpan _maxResponseTime;

    /// <summary>
    /// 候位和排队消息总数的历史峰值
    /// </summary>
    private long _peakSendQueueLength;

    /// <summary>
    /// 候位和排队字节总数的历史峰值，不含在途写入
    /// </summary>
    private long _peakSendQueueBytes;

    /// <summary>
    /// 接收缓存中待消费帧数的历史峰值
    /// </summary>
    private long _peakReceiveQueueLength;

    /// <summary>
    /// 异步数据事件等待帧数的历史峰值
    /// </summary>
    private long _peakPendingDataEvents;

    /// <summary>
    /// 发送结果的中断原因为超时的次数，含结果未知
    /// </summary>
    private long _timedOutSends;

    /// <summary>
    /// 发送结果的中断原因为取消的次数，含结果未知
    /// </summary>
    private long _canceledSends;

    /// <summary>
    /// 关闭队列时清除的尚未开始写入的消息数
    /// </summary>
    private long _discardedSends;

    /// <summary>
    /// 首次建立 TCP 会话的 UTC 时间，尚未连接时为空
    /// </summary>
    private DateTimeOffset? _firstConnectedAt;

    /// <summary>
    /// 最近建立 TCP 会话的 UTC 时间，尚未连接时为空
    /// </summary>
    private DateTimeOffset? _lastConnectedAt;

    /// <summary>
    /// 最近结束 TCP 会话的 UTC 时间，尚未断开时为空
    /// </summary>
    private DateTimeOffset? _lastDisconnectedAt;

    /// <summary>
    /// 最近一次会话结束原因，尚未断开时为空，不含业务内容
    /// </summary>
    private string? _lastDisconnectReason;

    /// <summary>
    /// 已结束的 TCP 会话数，含主动停止
    /// </summary>
    private long _disconnects;

    /// <summary>
    /// 自动连接尝试中成功建立会话的次数
    /// </summary>
    private long _reconnectSuccesses;

    /// <summary>
    /// 自动连接尝试失败次数，不含主动取消
    /// </summary>
    private long _reconnectFailures;

    /// <summary>
    /// 最近一次完整提交消息或数据报的 UTC 时间，无记录时为空
    /// </summary>
    private long _lastSentAt;

    /// <summary>
    /// 最近一次套接字读取成功的 UTC 时间，含未解码数据，无记录时为空
    /// </summary>
    private long _lastReceivedAt;

    /// <summary>
    /// 因解码失败结束的会话数，含远端关闭时的残帧
    /// </summary>
    private long _decodeFailures;

    /// <summary>
    /// 因半包空闲或组帧总期限超时结束的会话数
    /// </summary>
    private long _frameTimeouts;

    /// <summary>
    /// 已发送且收到有效应答的心跳轮数
    /// </summary>
    private long _heartbeatSuccesses;

    /// <summary>
    /// 已发送且等待有效心跳应答超时的轮数，不含解析异常
    /// </summary>
    private long _heartbeatFailures;

    /// <summary>
    /// 确认迟到或重复的隔离响应及无法匹配的心跳响应帧数
    /// </summary>
    private long _unexpectedResponses;

    /// <summary>
    /// 事件订阅者或请求及心跳协议回调抛出异常的次数，含诊断订阅者
    /// </summary>
    private long _callbackErrors;

    /// <summary>
    /// 按系统计时粒度估算同步耗时达到 100 毫秒的事件订阅者调用次数，含诊断事件
    /// </summary>
    private long _slowCallbacks;

    /// <summary>
    /// 事件容量拒绝数
    /// </summary>
    private long _eventRejected;

    /// <summary>
    /// 关闭时清除的通知数
    /// </summary>
    private long _eventDiscarded;

    /// <summary>
    /// 待分发帧数
    /// </summary>
    private long _eventPending;

    /// <summary>
    /// 尚未退出的分发线程数
    /// </summary>
    private long _eventWorkers;

    /// <summary>
    /// 候位和排队中尚未开始写入的消息数
    /// </summary>
    private long _sendQueueLength;

    /// <summary>
    /// 同一服务端的发送计量共用此锁，锁内不复制数据、不进入队列或调用外部代码
    /// </summary>
    private readonly object _sendGate;

    /// <summary>
    /// 当前统计层的发送上限，根对象代表全局，子对象代表会话
    /// </summary>
    private readonly long _limit;

    /// <summary>
    /// 服务端分配给每个会话的最大份额
    /// </summary>
    private readonly long _sessionLimit;

    /// <summary>
    /// 正式队列和候位区合计字节数
    /// </summary>
    private long _queued;

    /// <summary>
    /// 尚未释放的全部发送预留字节数
    /// </summary>
    private long _reserved;

    /// <summary>
    /// 预留字节数历史峰值
    /// </summary>
    private long _peak;

    /// <summary>
    /// 共享预算及会话份额拒绝次数
    /// </summary>
    private long _budgetRejections;

    /// <summary>
    /// 完整接收帧或数据报数量
    /// </summary>
    private long _messagesReceived;

    /// <summary>
    /// 写入失败或结果未知的次数
    /// </summary>
    private long _sendFailures;

    /// <summary>
    /// 接收或解码故障次数
    /// </summary>
    private long _receiveErrors;

    /// <summary>
    /// 实际发起的自动重连次数
    /// </summary>
    private long _reconnectAttempts;

    /// <summary>
    /// 接收队列因容量不足丢弃的帧数
    /// </summary>
    private long _droppedMessages;

    /// <summary>
    /// 当前接收队列消息数
    /// </summary>
    private long _receiveQueueLength;

    /// <summary>
    /// 所属服务端的累计计数器
    /// </summary>
    private readonly Traffic? _total;

    /// <summary>
    /// 已确认写入的字节数
    /// </summary>
    private long _sent;

    /// <summary>
    /// 已读取的字节数
    /// </summary>
    private long _received;

    /// <summary>
    /// 满载拒绝次数
    /// </summary>
    private long _rejected;
    #endregion


    #region Prop
    /// <summary>
    /// 仅服务端单会话持有，汇总计数不更新活动
    /// </summary>
    internal SessionActivity? Activity { get; init; }

    /// <summary>
    /// 各项累计值的快照
    /// </summary>
    internal SocketStatistics Snapshot => Capture(null, 0);
    #endregion

    #region Ctor

    /// <summary>
    /// 建立独立计数器，会话从服务端继承发送计量锁和额度
    /// </summary>
    /// <param name="total">需要同步累计的服务端统计</param>
    /// <param name="limit">全局发送预算，零表示禁用</param>
    /// <param name="multiple">是否为其他会话保留额度</param>
    internal Traffic(Traffic? total = null, long limit = 0, bool multiple = false)
    {
        _total = total;
        _sendGate = total?._sendGate ?? new object();
        _limit = total?._sessionLimit ?? (limit == 0 ? long.MaxValue : limit);
        _sessionLimit = multiple && limit != 0 ? limit / 2 + limit % 2 : _limit;
    }
    #endregion

    #region 统计快照
    /// <summary>
    /// 合并累计值与本次在线状态
    /// </summary>
    /// <param name="session">当前连接</param>
    /// <param name="clients">在线数量</param>
    /// <returns>独立统计快照</returns>
    internal SocketStatistics Capture(SessionInfo? session, int clients)
    {
        lock (_metricsGate)
            lock (_sendGate)
            {
                long pending = Volatile.Read(ref _eventPending);
                long inbox = Volatile.Read(ref _receiveQueueLength);
                Maximum(ref _peakReceiveQueueLength, inbox);
                Maximum(ref _peakPendingDataEvents, pending);
                return new(
                    Interlocked.Read(ref _sent),
                    Interlocked.Read(ref _received),
                    Interlocked.Read(ref _rejected)
                )
                {
                    Requests = _requests,
                    SuccessfulRequests = _successfulRequests,
                    TimedOutRequests = _timedOutRequests,
                    CanceledRequests = _canceledRequests,
                    FailedRequests = _failedRequests,
                    PendingRequests = _pendingRequests,
                    LastResponseTime = _lastResponseTime,
                    AverageResponseTime = TimeSpan.FromTicks((long)_meanTicks),
                    MaxResponseTime = _maxResponseTime,
                    PeakSendQueueLength = _peakSendQueueLength,
                    PeakSendQueueBytes = _peakSendQueueBytes,
                    PeakReceiveQueueLength = Volatile.Read(ref _peakReceiveQueueLength),
                    PeakPendingDataEvents = Volatile.Read(ref _peakPendingDataEvents),
                    TimedOutSends = Volatile.Read(ref _timedOutSends),
                    CanceledSends = Volatile.Read(ref _canceledSends),
                    DiscardedSends = Volatile.Read(ref _discardedSends),
                    FirstConnectedAt = _firstConnectedAt,
                    LastConnectedAt = _lastConnectedAt,
                    LastDisconnectedAt = _lastDisconnectedAt,
                    LastDisconnectReason = _lastDisconnectReason,
                    Disconnects = _disconnects,
                    ReconnectSuccesses = _reconnectSuccesses,
                    ReconnectFailures = _reconnectFailures,
                    LastSentAt = Utc(Volatile.Read(ref _lastSentAt)),
                    LastReceivedAt = Utc(Volatile.Read(ref _lastReceivedAt)),
                    DecodeFailures = _decodeFailures,
                    FrameTimeouts = _frameTimeouts,
                    HeartbeatSuccesses = Volatile.Read(ref _heartbeatSuccesses),
                    HeartbeatFailures = Volatile.Read(ref _heartbeatFailures),
                    UnexpectedResponses = Volatile.Read(ref _unexpectedResponses),
                    CallbackErrors = Volatile.Read(ref _callbackErrors),
                    SlowCallbacks = Volatile.Read(ref _slowCallbacks),
                    RejectedDataEvents = Interlocked.Read(ref _eventRejected),
                    DiscardedDataEvents = Interlocked.Read(ref _eventDiscarded),
                    PendingDataEvents = pending,
                    DataEventWorkers = Interlocked.Read(ref _eventWorkers),
                    SendQueueLength = _sendQueueLength,
                    SendQueueBytes = _queued,
                    SendBufferBytes = _reserved,
                    PeakSendBufferBytes = _peak,
                    SendBudgetRejections = _budgetRejections,
                    MessagesReceived = Interlocked.Read(ref _messagesReceived),
                    SendFailures = Interlocked.Read(ref _sendFailures),
                    ReceiveErrors = Interlocked.Read(ref _receiveErrors),
                    ReconnectAttempts = Interlocked.Read(ref _reconnectAttempts),
                    DroppedMessages = Interlocked.Read(ref _droppedMessages),
                    ReceiveQueueLength = inbox,
                    ClientCount = clients,
                    ConnectedDuration =
                        session == null
                            ? System.TimeSpan.Zero
                            : System.TimeSpan.FromTicks(
                                System.Math.Max(
                                    0,
                                    (System.DateTimeOffset.UtcNow - session.ConnectedAt).Ticks
                                )
                            ),
                };
            }
    }
    #endregion

    #region 计数边界
    /// <summary>
    /// 累计量达到上限后保持饱和，防止快照因字节数回绕为负而失败
    /// </summary>
    /// <param name="counter">累计量</param>
    /// <param name="amount">非负增量</param>
    private static void Add(ref long counter, int amount = 1)
    {
        long before;
        do
        {
            before = Volatile.Read(ref counter);
            if (before == long.MaxValue)
                return;
        } while (
            Interlocked.CompareExchange(
                ref counter,
                before + Math.Min((long)amount, long.MaxValue - before),
                before
            ) != before
        );
    }

    /// <summary>
    /// 并发更新峰值时保留已观测到的较大值
    /// </summary>
    /// <param name="counter">历史峰值</param>
    /// <param name="value">新样本</param>
    private static void Maximum(ref long counter, long value)
    {
        long before;
        while (
            (before = Volatile.Read(ref counter)) < value
            && Interlocked.CompareExchange(ref counter, value, before) != before
        ) { }
    }

    /// <summary>
    /// 未发生过收发时保留空时间
    /// </summary>
    /// <param name="ticks">UTC 刻度，零表示尚未发生</param>
    /// <returns>对应的 UTC 时间或空值</returns>
    private static DateTimeOffset? Utc(long ticks) =>
        ticks == 0 ? null : new DateTimeOffset(ticks, TimeSpan.Zero);
    #endregion

    #region 请求统计
    /// <summary>
    /// 取得业务请求容量后登记，心跳不占此计数
    /// </summary>
    internal void BeginRequest()
    {
        lock (_metricsGate)
        {
            Add(ref _requests);
            _pendingRequests++;
        }
        _total?.BeginRequest();
    }

    /// <summary>
    /// 在同一快照边界归还容量并登记唯一终态，汇总按样本数加权
    /// </summary>
    /// <param name="status">请求终态</param>
    /// <param name="elapsed">成功请求耗时，其余为零</param>
    internal void EndRequest(RequestOutcome status, TimeSpan elapsed)
    {
        lock (_metricsGate)
        {
            _pendingRequests--;
            switch (status)
            {
                case RequestOutcome.Success:
                    Add(ref _successfulRequests);
                    _lastResponseTime = elapsed;
                    if (elapsed > _maxResponseTime)
                        _maxResponseTime = elapsed;
                    _meanTicks += (elapsed.Ticks - _meanTicks) / _successfulRequests;
                    break;
                case RequestOutcome.Canceled:
                    Add(ref _canceledRequests);
                    break;
                case RequestOutcome.Failed:
                    Add(ref _failedRequests);
                    break;
                case RequestOutcome.Timeout:
                    Add(ref _timedOutRequests);
                    break;
            }
        }
        _total?.EndRequest(status, elapsed);
    }
    #endregion

    #region 连接与故障
    /// <summary>
    /// 会话发布前登记，服务端保留跨会话时间范围
    /// </summary>
    /// <param name="at">本次连接建立时间</param>
    /// <param name="retry">是否由自动重连建立</param>
    internal void Connected(DateTimeOffset at, bool retry = false)
    {
        lock (_metricsGate)
        {
            _firstConnectedAt ??= at;
            _lastConnectedAt = at;
            if (retry)
                Add(ref _reconnectSuccesses);
        }
        _total?.Connected(at);
    }

    /// <summary>
    /// 自动连接失败，仅在建立会话前计入
    /// </summary>
    internal void RetryFailed()
    {
        lock (_metricsGate)
            Add(ref _reconnectFailures);
    }

    /// <summary>
    /// 每个已建立会话只在退出时归因一次，诊断转发不再计数
    /// </summary>
    /// <param name="reason">固定的断开原因</param>
    /// <param name="error">最终故障类别，正常结束为空</param>
    internal void Disconnected(string reason, CommunicationError? error)
    {
        lock (_metricsGate)
        {
            _lastDisconnectedAt = DateTimeOffset.UtcNow;
            _lastDisconnectReason = reason;
            Add(ref _disconnects);
            if (error == CommunicationError.Decode)
                Add(ref _decodeFailures);
            if (
                error
                is CommunicationError.FrameIdleTimeout
                    or CommunicationError.FrameAssemblyTimeout
            )
                Add(ref _frameTimeouts);
        }
        _total?.Disconnected(reason, error);
    }

    /// <summary>
    /// 只统计实际完成应答判定的探测轮次
    /// </summary>
    /// <param name="success">是否收到有效应答</param>
    internal void Heartbeat(bool success)
    {
        if (success)
            Add(ref _heartbeatSuccesses);
        else
            Add(ref _heartbeatFailures);
    }

    /// <summary>
    /// 登记未被当前轮次接纳的已识别应答
    /// </summary>
    internal void UnexpectedResponse()
    {
        Add(ref _unexpectedResponses);
        _total?.UnexpectedResponse();
    }

    /// <summary>
    /// 只在调用源登记一次异常，避免诊断通知产生重复统计
    /// </summary>
    internal void CallbackError()
    {
        Add(ref _callbackErrors);
        _total?.CallbackError();
    }

    /// <summary>
    /// 统计单个订阅者同步执行达到一百毫秒的调用
    /// </summary>
    internal void SlowCallback()
    {
        Add(ref _slowCallbacks);
        _total?.SlowCallback();
    }
    #endregion

    #region 发送预算
    /// <summary>
    /// 仅队列关闭时尚未写入的候位和就绪消息计为丢弃
    /// </summary>
    internal void DiscardSend()
    {
        Add(ref _discardedSends);
        _total?.DiscardSend();
    }

    /// <summary>
    /// 按中断原因分类，未知结果仍保留原有失败计数
    /// </summary>
    /// <param name="reason">发送终态所附的原因</param>
    private void CountInterruption(SendStatus reason)
    {
        if (reason == SendStatus.Canceled)
            Add(ref _canceledSends);
        else if (reason == SendStatus.TimedOut)
            Add(ref _timedOutSends);
        else
            return;
        _total?.CountInterruption(reason);
    }

    /// <summary>
    /// 在分配副本前同时检查会话和服务端剩余额度
    /// </summary>
    /// <param name="length">本次复制的字节数</param>
    /// <returns>成功返回空，否则返回拒绝原因</returns>
    internal string? Reserve(int length)
    {
        if (length < 0)
            throw new System.ArgumentOutOfRangeException(nameof(length));
        lock (_sendGate)
        {
            bool local = length > _limit - _reserved;
            if (local || (_total != null && length > _total._limit - _total._reserved))
            {
                Add(ref _budgetRejections);
                if (_total != null)
                    Add(ref _total._budgetRejections);
                return local ? "会话发送预算不足。" : "服务端全局发送预算不足。";
            }
            AdjustReserved(length);
            return null;
        }
    }

    /// <summary>
    /// 副本构造失败或所有权终止时归还一次
    /// </summary>
    /// <param name="length">原始预留长度，部分写入不提前扣减</param>
    internal void Release(int length)
    {
        lock (_sendGate)
        {
            if (length < 0 || length > _reserved - _queued)
                throw new System.InvalidOperationException("发送额度归还不匹配。");
            AdjustReserved(-length);
        }
    }

    /// <summary>
    /// 在共享锁内更新两个层级的占用和峰值
    /// </summary>
    /// <param name="delta">预留或释放的字节增量</param>
    private void AdjustReserved(int delta)
    {
        _reserved += delta;
        _peak = System.Math.Max(_peak, _reserved);
        _total?.AdjustReserved(delta);
    }

    /// <summary>
    /// 同步候位及正式队列存量，候位转正式时无需更新
    /// </summary>
    /// <param name="delta">消息数增量</param>
    /// <param name="bytes">有效字节增量</param>
    internal void SendQueued(int delta, int bytes)
    {
        lock (_sendGate)
        {
            _sendQueueLength += delta;
            _peakSendQueueLength = Math.Max(_peakSendQueueLength, _sendQueueLength);
            _queued += bytes;
            _peakSendQueueBytes = Math.Max(_peakSendQueueBytes, _queued);
            _total?.SendQueued(delta, bytes);
        }
    }
    #endregion

    #region 流量累计
    /// <summary>
    /// 同步累计会话和服务端的数据通知统计
    /// </summary>
    /// <param name="pending">排队数量变化</param>
    /// <param name="workers">分发线程数量变化</param>
    /// <param name="rejected">新增拒绝数</param>
    /// <param name="discarded">新增关闭清除数</param>
    internal void DataEvents(int pending = 0, int workers = 0, int rejected = 0, int discarded = 0)
    {
        if (pending != 0)
            Maximum(ref _peakPendingDataEvents, Interlocked.Add(ref _eventPending, pending));
        if (workers != 0)
            Interlocked.Add(ref _eventWorkers, workers);
        if (rejected != 0)
            Add(ref _eventRejected, rejected);
        if (discarded != 0)
            Add(ref _eventDiscarded, discarded);
        _total?.DataEvents(pending, workers, rejected, discarded);
    }

    /// <summary>
    /// 更新完整接收帧或数据报数量
    /// </summary>
    /// <param name="delta">本次增量</param>
    internal void MessagesReceived(int delta = 1)
    {
        Add(ref _messagesReceived, delta);
        _total?.MessagesReceived(delta);
    }

    /// <summary>
    /// 更新写入失败或结果未知的次数
    /// </summary>
    /// <param name="delta">本次增量</param>
    internal void SendFailures(int delta = 1)
    {
        Add(ref _sendFailures, delta);
        _total?.SendFailures(delta);
    }

    /// <summary>
    /// 更新接收或解码故障次数
    /// </summary>
    /// <param name="delta">本次增量</param>
    internal void ReceiveErrors(int delta = 1)
    {
        Add(ref _receiveErrors, delta);
        _total?.ReceiveErrors(delta);
    }

    /// <summary>
    /// 更新实际发起的自动重连次数
    /// </summary>
    /// <param name="delta">本次增量</param>
    internal void ReconnectAttempts(int delta = 1)
    {
        Add(ref _reconnectAttempts, delta);
        _total?.ReconnectAttempts(delta);
    }

    /// <summary>
    /// 更新接收队列因容量不足丢弃的帧数
    /// </summary>
    /// <param name="delta">本次增量</param>
    internal void DroppedMessages(int delta = 1)
    {
        Add(ref _droppedMessages, delta);
        _total?.DroppedMessages(delta);
    }

    /// <summary>
    /// 更新当前接收队列消息数
    /// </summary>
    /// <param name="delta">本次增量</param>
    internal void ReceiveQueueLength(int delta = 1)
    {
        Maximum(ref _peakReceiveQueueLength, Interlocked.Add(ref _receiveQueueLength, delta));
        _total?.ReceiveQueueLength(delta);
    }

    /// <summary>
    /// 仅整条写入成功时更新时间，短写仍逐次计入字节量
    /// </summary>
    internal void SendCompleted()
    {
        Activity?.Sent();
        long ticks = DateTime.UtcNow.Ticks;
        Maximum(ref _lastSentAt, ticks);
        if (_total != null)
            Maximum(ref _total._lastSentAt, ticks);
    }

    /// <summary>
    /// 累计本机提交量
    /// </summary>
    /// <param name="count">已提交字节数</param>
    internal void Sent(int count)
    {
        Add(ref _sent, count);
        _total?.Sent(count);
    }

    /// <summary>
    /// 累计本机读取量
    /// </summary>
    /// <param name="count">已读取字节数</param>
    internal void Received(int count)
    {
        Activity?.Received();
        long ticks = DateTime.UtcNow.Ticks;
        Maximum(ref _lastReceivedAt, ticks);
        Add(ref _received, count);
        if (_total != null)
        {
            Maximum(ref _total._lastReceivedAt, ticks);
            Add(ref _total._received, count);
        }
    }

    /// <summary>
    /// 记录准入阶段的容量拒绝
    /// </summary>
    /// <param name="operation">本次提交</param>
    /// <returns>容量拒绝返回原操作，其余在终态计数完成后交付结果</returns>
    internal SendOperation Track(SendOperation operation)
    {
        if (
            operation.Admission.Status == TaskStatus.RanToCompletion
            && operation.Admission.Result == SendStatus.QueueFull
        )
        {
            Add(ref _rejected);
            _total?.Track(operation);
        }
        else
            return new SendOperation(operation.Admission, CountAsync(operation.Completion));
        return operation;
    }

    /// <summary>
    /// 在交付发送终态前累计故障
    /// </summary>
    /// <param name="completion">原始发送结果</param>
    /// <returns>原始发送结果</returns>
    private async Task<SendResult> CountAsync(Task<SendResult> completion)
    {
        var result = await completion.ConfigureAwait(false);
        CountInterruption(result.Reason);
        if (result.Status is SendStatus.Failed or SendStatus.Unknown)
            SendFailures();
        return result;
    }
    #endregion
    #region 嵌套类型
    /// <summary>
    /// 业务请求的互斥终态
    /// </summary>
    internal enum RequestOutcome
    {
        /// <summary>
        /// 请求失败
        /// </summary>
        Failed,

        /// <summary>
        /// 收到匹配应答
        /// </summary>
        Success,

        /// <summary>
        /// 超过总期限
        /// </summary>
        Timeout,

        /// <summary>
        /// 调用方取消
        /// </summary>
        Canceled,
    }
    #endregion
}
