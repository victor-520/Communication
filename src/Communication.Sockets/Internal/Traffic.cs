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
    /// 建立独立计数器
    /// </summary>
    /// <param name="total">需要同步累计的服务端统计</param>
    internal Traffic(Traffic? total = null) => _total = total;
    #endregion

    #region 统计快照
    /// <summary>
    /// 合并累计值与本次在线状态
    /// </summary>
    /// <param name="session">当前连接</param>
    /// <param name="clients">在线数量</param>
    /// <returns>独立统计快照</returns>
    internal SocketStatistics Capture(SessionInfo? session, int clients) =>
        new(
            Interlocked.Read(ref _sent),
            Interlocked.Read(ref _received),
            Interlocked.Read(ref _rejected)
        )
        {
            RejectedDataEvents = Interlocked.Read(ref _eventRejected),
            DiscardedDataEvents = Interlocked.Read(ref _eventDiscarded),
            PendingDataEvents = Interlocked.Read(ref _eventPending),
            DataEventWorkers = Interlocked.Read(ref _eventWorkers),
            SendQueueLength = Interlocked.Read(ref _sendQueueLength),
            MessagesReceived = Interlocked.Read(ref _messagesReceived),
            SendFailures = Interlocked.Read(ref _sendFailures),
            ReceiveErrors = Interlocked.Read(ref _receiveErrors),
            ReconnectAttempts = Interlocked.Read(ref _reconnectAttempts),
            DroppedMessages = Interlocked.Read(ref _droppedMessages),
            ReceiveQueueLength = Interlocked.Read(ref _receiveQueueLength),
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
            Interlocked.Add(ref _eventPending, pending);
        if (workers != 0)
            Interlocked.Add(ref _eventWorkers, workers);
        if (rejected != 0)
            Interlocked.Add(ref _eventRejected, rejected);
        if (discarded != 0)
            Interlocked.Add(ref _eventDiscarded, discarded);
        _total?.DataEvents(pending, workers, rejected, discarded);
    }

    /// <summary>
    /// 同步发送等待区及正式队列的存量
    /// </summary>
    /// <param name="delta">消息数增量</param>
    internal void SendQueueLength(int delta)
    {
        Interlocked.Add(ref _sendQueueLength, delta);
        _total?.SendQueueLength(delta);
    }

    /// <summary>
    /// 更新完整接收帧或数据报数量
    /// </summary>
    /// <param name="delta">本次增量</param>
    internal void MessagesReceived(int delta = 1)
    {
        Interlocked.Add(ref _messagesReceived, delta);
        _total?.MessagesReceived(delta);
    }

    /// <summary>
    /// 更新写入失败或结果未知的次数
    /// </summary>
    /// <param name="delta">本次增量</param>
    internal void SendFailures(int delta = 1)
    {
        Interlocked.Add(ref _sendFailures, delta);
        _total?.SendFailures(delta);
    }

    /// <summary>
    /// 更新接收或解码故障次数
    /// </summary>
    /// <param name="delta">本次增量</param>
    internal void ReceiveErrors(int delta = 1)
    {
        Interlocked.Add(ref _receiveErrors, delta);
        _total?.ReceiveErrors(delta);
    }

    /// <summary>
    /// 更新实际发起的自动重连次数
    /// </summary>
    /// <param name="delta">本次增量</param>
    internal void ReconnectAttempts(int delta = 1)
    {
        Interlocked.Add(ref _reconnectAttempts, delta);
        _total?.ReconnectAttempts(delta);
    }

    /// <summary>
    /// 更新接收队列因容量不足丢弃的帧数
    /// </summary>
    /// <param name="delta">本次增量</param>
    internal void DroppedMessages(int delta = 1)
    {
        Interlocked.Add(ref _droppedMessages, delta);
        _total?.DroppedMessages(delta);
    }

    /// <summary>
    /// 更新当前接收队列消息数
    /// </summary>
    /// <param name="delta">本次增量</param>
    internal void ReceiveQueueLength(int delta = 1)
    {
        Interlocked.Add(ref _receiveQueueLength, delta);
        _total?.ReceiveQueueLength(delta);
    }

    /// <summary>
    /// 累计本机提交量
    /// </summary>
    /// <param name="count">已提交字节数</param>
    internal void Sent(int count)
    {
        Interlocked.Add(ref _sent, count);
        _total?.Sent(count);
    }

    /// <summary>
    /// 累计本机读取量
    /// </summary>
    /// <param name="count">已读取字节数</param>
    internal void Received(int count)
    {
        Activity?.Received();
        Interlocked.Add(ref _received, count);
        _total?.Received(count);
    }

    /// <summary>
    /// 记录准入阶段的容量拒绝
    /// </summary>
    /// <param name="operation">本次提交</param>
    /// <returns>原始操作</returns>
    internal SendOperation Track(SendOperation operation)
    {
        if (
            operation.Admission.Status == TaskStatus.RanToCompletion
            && operation.Admission.Result == SendStatus.QueueFull
        )
        {
            Interlocked.Increment(ref _rejected);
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
        if (result.Status is SendStatus.Failed or SendStatus.Unknown)
            SendFailures();
        return result;
    }
    #endregion
}
