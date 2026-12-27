using System;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;

namespace Communication.Sockets;

/// <summary>
/// 管理监听或绑定的生存期，停止时撤销套接字并等待本轮任务退出
/// </summary>
internal sealed class BoundEndpoint
{
    #region Field
    /// <summary>
    /// 串行化绑定、停止和接入登记
    /// </summary>
    internal readonly object Gate = new();

    /// <summary>
    /// 提交状态后调用的通知入口
    /// </summary>
    private readonly Action<StateChangedEventArgs> _changed;

    /// <summary>
    /// 后台故障报告入口
    /// </summary>
    private readonly Action<CommunicationException> _report;

    /// <summary>
    /// 当前绑定的套接字，撤销后拒绝接入
    /// </summary>
    private Socket? _socket;

    /// <summary>
    /// 撤销绑定时同步停止数据报队列接纳
    /// </summary>
    private readonly Action? _closing;

    /// <summary>
    /// 收发和清理任务
    /// </summary>
    private Task _worker = Task.CompletedTask;

    /// <summary>
    /// 按状态提交顺序执行通知
    /// </summary>
    private Task _notifications = Task.CompletedTask;
    #endregion


    #region Prop
    private ConnectionState _state;

    /// <summary>
    /// 最新提交的绑定状态
    /// </summary>
    internal ConnectionState State
    {
        get
        {
            lock (Gate)
                return _state;
        }
    }
    private IPEndPoint? _local;

    /// <summary>
    /// 实际绑定地址的独立副本
    /// </summary>
    internal IPEndPoint? Local
    {
        get
        {
            lock (Gate)
                return _local == null ? null : Guard.Copy(_local, nameof(Local));
        }
    }
    #endregion


    #region Ctor
    /// <summary>
    /// 接入宿主的通知通道
    /// </summary>
    /// <param name="changed">状态变化</param>
    /// <param name="report">运行故障</param>
    /// <param name="closing">关闭套接字前撤销协议入口</param>
    internal BoundEndpoint(
        Action<StateChangedEventArgs> changed,
        Action<CommunicationException> report,
        Action? closing = null
    )
    {
        _closing = closing;
        _changed = changed;
        _report = report;
    }
    #endregion


    #region 绑定控制
    /// <summary>
    /// 在同一临界区完成本地绑定和发布，后台运行协议循环
    /// </summary>
    /// <param name="address">本地地址</param>
    /// <param name="type">套接字类型</param>
    /// <param name="configure">监听或准备数据报队列</param>
    /// <param name="run">本轮协议任务</param>
    /// <param name="token">启动取消令牌</param>
    /// <returns>本地绑定就绪任务</returns>
    internal Task Start(
        IPEndPoint address,
        SocketType type,
        Action<Socket> configure,
        Func<Socket, Task> run,
        CancellationToken token
    )
    {
        lock (Gate)
        {
            CheckDisposed();
            if (_state == ConnectionState.Active)
                return Task.CompletedTask;
            if (_state == ConnectionState.Stopping)
                throw new InvalidOperationException("端点正在停止。");
            if (token.IsCancellationRequested)
                return Task.FromCanceled(token);
            Change(ConnectionState.Starting);
            Socket? socket = null;
            try
            {
                socket = new Socket(
                    address.AddressFamily,
                    type,
                    type == SocketType.Stream ? ProtocolType.Tcp : ProtocolType.Udp
                );
                socket.Bind(address);
                configure(socket);
                var local = (IPEndPoint)socket.LocalEndPoint!;
                token.ThrowIfCancellationRequested();
                _socket = socket;
                _local = local;
                Change(ConnectionState.Active);
                var ready = _notifications;
                _worker = Task.Run(() => RunAsync(socket, ready, run));
                return Task.CompletedTask;
            }
            catch (Exception ex)
            {
                socket?.Dispose();
                _socket = null;
                _local = null;
                if (token.IsCancellationRequested)
                {
                    Change(ConnectionState.Stopped);
                    return Task.FromCanceled(token);
                }
                Change(ConnectionState.Faulted);
                var failure = new CommunicationException(
                    CommunicationError.Bind,
                    "本地绑定或监听失败。",
                    ex
                );
                _notifications = _notifications.ContinueWith(
                    _ => _report(failure),
                    TaskScheduler.Default
                );
                return Task.FromException(failure);
            }
        }
    }

    /// <summary>
    /// 撤回入口并唤醒异步 I/O，令牌仅取消等待
    /// </summary>
    /// <param name="dispose">是否永久释放</param>
    /// <param name="token">等待取消令牌</param>
    /// <returns>后台工作及通知的完成任务</returns>
    internal Task Stop(bool dispose, CancellationToken token)
    {
        lock (Gate)
        {
            if (_state != ConnectionState.Disposed)
            {
                Change(
                    dispose ? ConnectionState.Disposed
                    : _socket != null || _state == ConnectionState.Stopping
                        ? ConnectionState.Stopping
                    : ConnectionState.Stopped
                );
                var socket = _socket;
                if (socket != null)
                    _closing?.Invoke();
                _socket = null;
                _local = null;
                socket?.Dispose();
            }
            return SocketPlatform.WaitAsync(Task.WhenAll(_worker, _notifications), token);
        }
    }

    /// <summary>
    /// 返回仍可参与本轮操作的套接字，须在状态锁内调用
    /// </summary>
    /// <returns>未激活时为空</returns>
    internal Socket? Current()
    {
        CheckDisposed();
        return _socket;
    }

    /// <summary>
    /// 拒绝释放后的新操作
    /// </summary>
    private void CheckDisposed()
    {
        if (_state == ConnectionState.Disposed)
            throw new ObjectDisposedException(nameof(BoundEndpoint));
    }
    #endregion


    #region 后台运行
    /// <summary>
    /// 在协议清理完毕后提交终态
    /// </summary>
    /// <param name="socket">本轮套接字</param>
    /// <param name="ready">就绪通知</param>
    /// <param name="run">协议循环</param>
    /// <returns>本代退出任务</returns>
    private async Task RunAsync(Socket socket, Task ready, Func<Socket, Task> run)
    {
        Exception? failure = null;
        try
        {
            await ready.ConfigureAwait(false);
            await run(socket).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            failure = ex;
        }
        finally
        {
            socket.Dispose();
            Task done;
            lock (Gate)
            {
                bool fault = _socket != null && failure != null;
                _socket = null;
                _local = null;
                if (_state != ConnectionState.Disposed)
                    Change(fault ? ConnectionState.Faulted : ConnectionState.Stopped);
                if (fault)
                {
                    var error =
                        failure as CommunicationException
                        ?? new CommunicationException(
                            CommunicationError.Receive,
                            "端点运行失败。",
                            failure
                        );
                    _notifications = _notifications.ContinueWith(
                        _ => _report(error),
                        TaskScheduler.Default
                    );
                }
                done = _notifications;
            }
            await done.ConfigureAwait(false);
        }
    }

    /// <summary>
    /// 按提交顺序调度状态事件
    /// </summary>
    /// <param name="next">新状态</param>
    private void Change(ConnectionState next)
    {
        if (_state == next)
            return;
        var args = new StateChangedEventArgs(_state, next);
        _state = next;
        _notifications = _notifications.ContinueWith(_ => _changed(args), TaskScheduler.Default);
    }
    #endregion
}
