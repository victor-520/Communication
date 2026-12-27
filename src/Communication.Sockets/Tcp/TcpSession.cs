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
    /// 完成下线通知后结束
    /// </summary>
    private readonly TaskCompletionSource<bool> _done = new(
        TaskCreationOptions.RunContinuationsAsynchronously
    );
    #endregion


    #region Prop
    /// <inheritdoc />
    public SessionInfo Info { get; }

    /// <inheritdoc />
    public SocketStatistics Statistics => _traffic.Snapshot;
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
    /// <param name="options">每会话队列限制</param>
    /// <param name="total">服务端累计统计</param>
    internal TcpSession(Socket socket, QueueOptions options, Traffic total)
    {
        Info = new SessionInfo(
            Guid.NewGuid(),
            (IPEndPoint)socket.LocalEndPoint!,
            (IPEndPoint)socket.RemoteEndPoint!,
            DateTimeOffset.UtcNow
        );
        _socket = socket;
        _traffic = new Traffic(total);
        _queue = new SendQueue(socket, options, _traffic.Sent);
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
            if (_state == ConnectionState.Active && !_stop.IsCancellationRequested)
            {
                _stop.Cancel();
                _queue.Close();
            }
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


    #region 会话运行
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
                        Callbacks.Raise(this, DataReceived, args, Report);
                        owner.Received(args);
                    },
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
            _queue.Close();
            lock (_gate)
            {
                if (_stop.IsCancellationRequested)
                    error = null;
                _state = error == null ? ConnectionState.Stopped : ConnectionState.Faulted;
                _stop.Dispose();
            }
            owner.Remove(this);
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
            Callbacks.Raise(this, Diagnostic, args);
            owner.Report(args);
        }
    }
    #endregion
}
