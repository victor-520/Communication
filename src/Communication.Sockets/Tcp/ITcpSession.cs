using System;
using System.Threading;
using System.Threading.Tasks;

namespace Communication.Sockets;

/// <summary>
/// 由服务端持有的单次 TCP 连接，通过此对象定向发送
/// </summary>
public interface ITcpSession
{
    #region Field
    /// <summary>
    /// 状态切换后在后台触发，参数保留切换时的快照
    /// </summary>
    event EventHandler<StateChangedEventArgs>? StateChanged;

    /// <summary>
    /// 后台通信失败或普通订阅者同步抛错时触发，诊断回调异常被隔离
    /// </summary>
    event EventHandler<DiagnosticEventArgs>? Diagnostic;

    /// <summary>
    /// 收到一个字节块或解出一帧时触发，同一会话内按接收顺序通知
    /// </summary>
    event EventHandler<DataReceivedEventArgs>? DataReceived;
    #endregion


    #region Prop
    /// <summary>
    /// 最近一次已提交的状态快照
    /// </summary>
    ConnectionState State { get; }

    /// <summary>
    /// 自创建以来的累计统计快照，不随重新启动清零
    /// </summary>
    SocketStatistics Statistics { get; }

    /// <summary>
    /// 本次接入的唯一身份和地址快照
    /// </summary>
    SessionInfo Info { get; }
    #endregion


    #region 生命周期
    /// <summary>
    /// 永久关闭本次会话，重复调用共享停止过程
    /// </summary>
    /// <param name="cancellationToken">只取消调用方等待，停止过程继续执行</param>
    /// <returns>在资源回收和在途通知结束后完成的任务</returns>
    /// <exception cref="OperationCanceledException">调用方取消等待</exception>
    Task StopAsync(CancellationToken cancellationToken = default);
    #endregion


    #region 数据发送
    /// <summary>
    /// 按入队顺序写入当前会话，禁止跨会话重放，写入开始后取消可能已有数据发出
    /// </summary>
    /// <param name="data">调用期间同步复制的非空字节序列，返回任务后可复用</param>
    /// <param name="cancellationToken">取消排队或写入的令牌</param>
    /// <returns>本地提交结果，不保证对端收到或处理</returns>
    /// <exception cref="OperationCanceledException">调用方取消发送</exception>
    /// <exception cref="TimeoutException">排队与写入合计超过发送期限</exception>
    /// <exception cref="CommunicationException">套接字写入失败</exception>
    Task<SendResult> SendAsync(byte[] data, CancellationToken cancellationToken = default);
    #endregion
}
