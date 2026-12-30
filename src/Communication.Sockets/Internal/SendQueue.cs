using System;
using System.Collections.Generic;
using System.IO;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;

namespace Communication.Sockets;

/// <summary>
/// 单会话的有界发送通道，队列与候位区分别计量，由唯一写循环消费
/// </summary>
internal sealed class SendQueue
{
    #region Field
    /// <summary>
    /// 排队及候位数量变动的统计目标
    /// </summary>
    private readonly Traffic? _traffic;

    /// <summary>
    /// 保护候位、入队、出队和中断的原子切换
    /// </summary>
    private readonly object _gate = new();

    /// <summary>
    /// 已入队的请求，按入队顺序消费
    /// </summary>
    private readonly LinkedList<Request> _ready = new();

    /// <summary>
    /// 等待容量的请求，禁止后到的小请求插队
    /// </summary>
    private readonly LinkedList<Request> _waiting = new();

    /// <summary>
    /// 已排队字节数，不含正在写入的请求
    /// </summary>
    private int _bytes;

    /// <summary>
    /// 候位请求已复制的字节数
    /// </summary>
    private int _waitingBytes;

    /// <summary>
    /// 当前独占套接字写端的请求
    /// </summary>
    private Request? _active;

    /// <summary>
    /// 停止接纳新请求的标记
    /// </summary>
    private bool _closed;

    /// <summary>
    /// 空队列唤醒信号，取消移除请求时也无需累积计数
    /// </summary>
    private TaskCompletionSource<bool> _wake = new(
        TaskCreationOptions.RunContinuationsAsynchronously
    );

    /// <summary>
    /// 最后一个请求释放取消注册后完成
    /// </summary>
    private readonly TaskCompletionSource<bool> _drained = new(
        TaskCreationOptions.RunContinuationsAsynchronously
    );

    /// <summary>
    /// 尚未完成清理的请求数
    /// </summary>
    private long _pending;

    /// <summary>
    /// 本通道独占的套接字
    /// </summary>
    private readonly Socket _socket;

    /// <summary>
    /// 队列容量及发送期限
    /// </summary>
    private readonly QueueOptions _options;

    /// <summary>
    /// 按实际写入量更新流量统计
    /// </summary>
    private readonly Action<int> _count;

    /// <summary>
    /// 仅 UDP 使用，报告单报错误后仍可继续发送
    /// </summary>
    private readonly Action<CommunicationException>? _report;
    #endregion


    #region Ctor
    /// <summary>
    /// 创建仅供一个连接或端点使用的通道
    /// </summary>
    /// <param name="socket">独占套接字</param>
    /// <param name="options">队列配置</param>
    /// <param name="count">写入统计入口</param>
    /// <param name="report">UDP 单报故障通知入口</param>
    /// <param name="traffic">队列计数器，独立队列测试可省略</param>
    internal SendQueue(
        Socket socket,
        QueueOptions options,
        Action<int> count,
        Action<CommunicationException>? report = null,
        Traffic? traffic = null
    )
    {
        _socket = socket;
        _options = options;
        _count = count;
        _report = report;
        _traffic = traffic;
    }
    #endregion


    #region 发送准入
    /// <summary>
    /// 在返回前复制有效片段并登记总期限
    /// </summary>
    /// <param name="data">原始数据</param>
    /// <param name="offset">起始下标</param>
    /// <param name="length">字节数</param>
    /// <param name="token">调用方取消令牌</param>
    /// <param name="target">UDP 专用的独立目标快照，TCP 留空</param>
    /// <param name="writing">写端开始提交时启用内部应答标记</param>
    /// <returns>入队通知和最终结果</returns>
    internal SendOperation Submit(
        byte[] data,
        int offset,
        int length,
        CancellationToken token,
        IPEndPoint? target = null,
        Action? writing = null
    )
    {
        lock (_gate)
        {
            if (_closed)
                return SendOperation.Rejected(SendStatus.Unavailable);
            if (token.IsCancellationRequested)
                return SendOperation.Rejected(SendStatus.Canceled);
            bool wait = _waiting.Count != 0 || !Fits(length);
            if (
                length > _options.MaxQueuedBytes
                || wait
                    && (
                        _options.FullMode == QueueFullMode.Reject
                        || _waiting.Count >= _options.Capacity
                        || length > _options.MaxQueuedBytes - _waitingBytes
                    )
            )
                return SendOperation.Rejected(SendStatus.QueueFull);
            if (_traffic?.Reserve(length) is { } detail)
                return SendOperation.Rejected(SendStatus.QueueFull, detail);
            Request request;
            try
            {
                request = new Request(data, offset, length, target, _traffic) { Writing = writing };
            }
            catch
            {
                _traffic?.Release(length);
                throw;
            }
            _traffic?.SendQueued(1, length);
            _pending++;
            if (wait)
            {
                _waiting.AddLast(request.Node);
                _waitingBytes += length;
            }
            else
                Admit(request);
            return new SendOperation(request.Admission.Task, ObserveAsync(request, token));
        }
    }

    /// <summary>
    /// 检查队列是否同时满足两个容量条件
    /// </summary>
    /// <param name="length">请求字节数</param>
    /// <returns>是否可立即入队</returns>
    private bool Fits(int length) =>
        _ready.Count < _options.Capacity && length <= _options.MaxQueuedBytes - _bytes;

    /// <summary>
    /// 提交入队结果并唤醒写循环
    /// </summary>
    /// <param name="request">已取得容量的请求</param>
    private void Admit(Request request)
    {
        _ready.AddLast(request.Node);
        _bytes += request.Data.Length;
        request.Admission.SetResult(SendStatus.Queued);
        _wake.TrySetResult(true);
    }

    /// <summary>
    /// 按候位顺序补充已释放的容量
    /// </summary>
    private void Promote()
    {
        while (_waiting.First is { } node && Fits(node.Value.Data.Length))
        {
            _waiting.RemoveFirst();
            _waitingBytes -= node.Value.Data.Length;
            Admit(node.Value);
        }
    }
    #endregion


    #region 中断与回收
    /// <summary>
    /// 将取消注册的寿命限制在请求内
    /// </summary>
    /// <param name="request">待观察请求</param>
    /// <param name="token">外部取消令牌</param>
    /// <returns>最终写入结果</returns>
    private async Task<SendResult> ObserveAsync(Request request, CancellationToken token)
    {
        try
        {
            using var deadline = CancellationTokenSource.CreateLinkedTokenSource(
                token,
                CancellationToken.None
            );
            deadline.CancelAfter(_options.SendTimeout);
            using var registration = deadline.Token.Register(() =>
                Cancel(
                    request,
                    token.IsCancellationRequested ? SendStatus.Canceled : SendStatus.TimedOut
                )
            );
            return await request.Result.Task.ConfigureAwait(false);
        }
        finally
        {
            lock (_gate)
            {
                if (--_pending == 0 && _closed)
                    _drained.TrySetResult(true);
            }
        }
    }

    /// <summary>
    /// 移除未写请求，仅 TCP 在途写入中断时关闭连接
    /// </summary>
    /// <param name="request">目标请求</param>
    /// <param name="reason">取消或超时</param>
    private void Cancel(Request request, SendStatus reason)
    {
        lock (_gate)
        {
            if (request == _active)
            {
                request.Interruption ??= reason;
                if (request.Target != null)
                {
                    // 已提交的数据报无法撤回，写循环继续持有缓冲区直到系统调用结束。
                    request.Result.TrySetResult(
                        new SendResult(SendStatus.Unknown, 0, request.Interruption.Value, null)
                    );
                    return;
                }
            }
            else
            {
                var list = request.Node.List;
                if (list == null)
                    return;
                list.Remove(request.Node);
                if (list == _ready)
                    _bytes -= request.Data.Length;
                else
                    _waitingBytes -= request.Data.Length;
                request.Finish(reason);
                Promote();
                return;
            }
        }
        Close();
    }

    /// <summary>
    /// 拒绝新请求，结束排队并中断当前连接上的收发
    /// </summary>
    internal void Close()
    {
        lock (_gate)
        {
            if (_closed)
                return;
            _closed = true;
            if (_active != null)
                _active.Interruption ??= SendStatus.Unavailable;
            foreach (var item in _ready)
                item.Finish(SendStatus.Unavailable);
            foreach (var item in _waiting)
                item.Finish(SendStatus.Unavailable);
            _ready.Clear();
            _waiting.Clear();
            _bytes = _waitingBytes = 0;
            _wake.TrySetResult(true);
            if (_pending == 0)
                _drained.TrySetResult(true);
        }
        // Windows 上直接关闭挂有接收操作的 TCP 套接字可能令对端收到复位。
        try
        {
            if (_socket.SocketType == SocketType.Stream)
                _socket.Shutdown(SocketShutdown.Send);
        }
        catch (SocketException) { }
        catch (ObjectDisposedException) { }
        finally
        {
            _socket.Dispose();
        }
    }
    #endregion


    #region 串行写入
    /// <summary>
    /// 逐条提交完整数据，退出前等待请求取消注册清理
    /// </summary>
    /// <returns>写循环退出任务</returns>
    internal async Task RunAsync()
    {
        // 即使首批请求已就绪且写入同步完成，也先让会话启动唯一读取循环。
        await Task.Yield();
        try
        {
            while (true)
            {
                Request? request;
                Task wake;
                lock (_gate)
                {
                    if (_closed)
                        return;
                    request = _ready.First?.Value;
                    if (request != null)
                    {
                        _ready.RemoveFirst();
                        _traffic?.SendQueued(-1, -request.Data.Length);
                        _bytes -= request.Data.Length;
                        _active = request;
                        Promote();
                    }
                    else if (_wake.Task.IsCompleted)
                        _wake = new(TaskCreationOptions.RunContinuationsAsynchronously);
                    wake = _wake.Task;
                }
                if (request == null)
                {
                    await wake.ConfigureAwait(false);
                    continue;
                }
                if (request.Target != null)
                    await DatagramAsync(request, request.Target).ConfigureAwait(false);
                else
                    await WriteAsync(request).ConfigureAwait(false);
            }
        }
        finally
        {
            Close();
            await _drained.Task.ConfigureAwait(false);
        }
    }

    /// <summary>
    /// 一次提交完整数据报，禁止续写或重放
    /// </summary>
    /// <param name="request">当前请求</param>
    /// <param name="target">目标快照</param>
    /// <returns>本机提交结束的任务</returns>
    private async Task DatagramAsync(Request request, IPEndPoint target)
    {
        int sent = 0;
        Exception? failure = null;
        try
        {
            Task<int> pending;
            lock (_gate)
            {
                if (request.Interruption != null)
                {
                    _active = null;
                    request.Release();
                    request.Result.TrySetResult(new SendResult(request.Interruption.Value, 0));
                    return;
                }
                pending = _socket.SendToAsync(
                    new ArraySegment<byte>(request.Data),
                    SocketFlags.None,
                    target
                );
            }
            sent = await pending.ConfigureAwait(false);
            _count(sent);
            if (sent != request.Data.Length)
                failure = new IOException("数据报未完整提交。");
        }
        catch (Exception ex)
        {
            failure = ex;
        }
        lock (_gate)
        {
            _active = null;
            var reason =
                request.Interruption ?? (failure == null ? SendStatus.Sent : SendStatus.Failed);
            var status =
                request.Interruption != null || failure != null && sent != 0
                    ? SendStatus.Unknown
                    : reason;
            request.Release();
            if (status == SendStatus.Sent)
                _traffic?.SendCompleted();
            request.Result.TrySetResult(new SendResult(status, sent, reason, failure));
        }
        if (failure != null && request.Interruption == null)
            _report?.Invoke(
                new CommunicationException(CommunicationError.Send, "UDP 提交失败。", failure)
            );
    }

    /// <summary>
    /// 记录每次短写，失败时区分确定失败与未确认的提交
    /// </summary>
    /// <param name="request">独占写端的请求</param>
    /// <returns>该请求的处理任务</returns>
    private async Task WriteAsync(Request request)
    {
        int sent = 0;
        bool inFlight = false;
        Exception? failure = null;
        try
        {
            await WriteAllAsync(
                    request.Data,
                    segment =>
                    {
                        // 限制单次在途长度，使大报文在两次提交之间也能响应停止。
                        lock (_gate)
                        {
                            if (request.Interruption != null)
                                throw new OperationCanceledException();
                        }
                        var chunk = new ArraySegment<byte>(
                            segment.Array!,
                            segment.Offset,
                            Math.Min(segment.Count, 65536)
                        );
                        if (segment.Offset == 0)
                            request.Writing?.Invoke();
                        var pending = SocketPlatform.SendAsync(_socket, chunk);
                        inFlight = true;
                        return pending;
                    },
                    n =>
                    {
                        inFlight = false;
                        sent += n;
                        _count(n);
                    }
                )
                .ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            failure = ex;
        }
        lock (_gate)
        {
            _active = null;
            var reason =
                request.Interruption ?? (failure == null ? SendStatus.Sent : SendStatus.Failed);
            var status =
                sent == request.Data.Length && request.Interruption == null
                    ? SendStatus.Sent
                    : (sent != 0 || inFlight ? SendStatus.Unknown : reason);
            if (status == SendStatus.Sent)
                _traffic?.SendCompleted();
            request.Release();
            request.Result.SetResult(
                new SendResult(status, sent, status == SendStatus.Sent ? status : reason, failure)
            );
        }
        if (request.Interruption != null)
        {
            Close();
            if (request.Interruption == SendStatus.TimedOut)
                throw new CommunicationException(
                    CommunicationError.Send,
                    "在途写入超时，连接已关闭。",
                    failure
                );
        }
        else if (failure != null)
            throw new CommunicationException(CommunicationError.Send, "TCP 写入失败。", failure);
    }

    /// <summary>
    /// 连续提交未写后缀，零进度时立即终止
    /// </summary>
    /// <param name="data">独占的请求缓冲区</param>
    /// <param name="write">单次异步写入</param>
    /// <param name="progress">已确认写入的增量</param>
    /// <returns>所有字节完成提交的任务</returns>
    internal static async Task WriteAllAsync(
        byte[] data,
        Func<ArraySegment<byte>, Task<int>> write,
        Action<int> progress
    )
    {
        int offset = 0;
        while (offset < data.Length)
        {
            int n = await write(new ArraySegment<byte>(data, offset, data.Length - offset))
                .ConfigureAwait(false);
            progress(n);
            if (n <= 0)
                throw new IOException("套接字未接受数据。");
            offset += n;
        }
    }
    #endregion


    #region 嵌套类型
    /// <summary>
    /// 同一份数据从候位到写入始终绑定原会话
    /// </summary>
    private sealed class Request
    {
        #region Field
        /// <summary>
        /// 调用方数据的独立副本
        /// </summary>
        internal byte[] Data;

        /// <summary>
        /// 持有额度的计数器，释放后清空以防重复归还
        /// </summary>
        private Traffic? _owner;

        /// <summary>
        /// 仅将待匹配项标为可接收响应，不调用业务委托
        /// </summary>
        internal Action? Writing;

        /// <summary>
        /// 非空时该请求只提交一次数据报
        /// </summary>
        internal readonly IPEndPoint? Target;

        /// <summary>
        /// 支持取消时常数时间移除
        /// </summary>
        internal readonly LinkedListNode<Request> Node;

        /// <summary>
        /// 进入正式队列时完成
        /// </summary>
        internal readonly TaskCompletionSource<SendStatus> Admission = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        /// <summary>
        /// 写端或取消路径提交的唯一结果
        /// </summary>
        internal readonly TaskCompletionSource<SendResult> Result = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        /// <summary>
        /// 写入中首次中断的原因
        /// </summary>
        internal SendStatus? Interruption;
        #endregion


        #region Ctor
        /// <summary>
        /// 取得缓冲区所有权
        /// </summary>
        /// <param name="data">外部数组</param>
        /// <param name="offset">起点</param>
        /// <param name="length">长度</param>
        /// <param name="target">独占的数据报目标</param>
        /// <param name="owner">复制前已预留发送额度的统计对象</param>
        internal Request(byte[] data, int offset, int length, IPEndPoint? target, Traffic? owner)
        {
            _owner = owner;
            Target = target;
            Data = new byte[length];
            Buffer.BlockCopy(data, offset, Data, 0, length);
            Node = new(this);
        }
        #endregion


        #region 发送回收
        /// <summary>
        /// 在队列锁内解除副本引用，在途写入必须等系统调用完成
        /// </summary>
        internal void Release()
        {
            int length = Data.Length;
            Data = Array.Empty<byte>();
            _owner?.Release(length);
            _owner = null;
        }

        /// <summary>
        /// 结束尚未开始写入的请求
        /// </summary>
        /// <param name="reason">中断原因</param>
        internal void Finish(SendStatus reason)
        {
            if (reason == SendStatus.Unavailable)
                _owner?.DiscardSend();
            _owner?.SendQueued(-1, -Data.Length);
            Release();
            Admission.TrySetResult(reason);
            Result.SetResult(new SendResult(reason, 0));
        }
        #endregion
    }
    #endregion
}
