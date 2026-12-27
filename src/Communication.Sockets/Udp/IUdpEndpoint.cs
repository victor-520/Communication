using System;
using System.Net;
using System.Threading;
using System.Threading.Tasks;

namespace Communication.Sockets;

/// <summary>
/// 保留数据报边界的无连接 UDP 端点，同步释放永久终止实例，等待退出请先异步停止
/// </summary>
public interface IUdpEndpoint : IDisposable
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
    /// 每收到一个完整数据报时触发，包括空数据报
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
    /// 实际绑定地址的副本，尚未绑定时为空
    /// </summary>
    IPEndPoint? LocalEndPoint { get; }
    #endregion


    #region 生命周期
    /// <summary>
    /// 绑定本地地址，已激活时直接完成
    /// </summary>
    /// <param name="cancellationToken">取消本次启动并回收未就绪资源的令牌</param>
    /// <returns>在端点就绪后完成的任务</returns>
    /// <exception cref="OperationCanceledException">调用方取消启动</exception>
    /// <exception cref="CommunicationException">本地端点启动失败</exception>
    Task StartAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// 停止端点并终止后台工作，停止后可重新启动，重复调用共享停止过程
    /// </summary>
    /// <param name="cancellationToken">只取消调用方等待，停止过程继续执行</param>
    /// <returns>在资源回收和在途通知结束后完成的任务</returns>
    /// <exception cref="OperationCanceledException">调用方取消等待</exception>
    Task StopAsync(CancellationToken cancellationToken = default);
    #endregion


    #region 数据发送
    /// <summary>
    /// 提交一个独立数据报，写入开始后取消可能已有数据发出
    /// </summary>
    /// <param name="data">调用期间同步复制且允许长度为零的字节序列，返回任务后可复用</param>
    /// <param name="remoteEndPoint">调用时快照的目标地址，端口须非零</param>
    /// <param name="cancellationToken">取消排队或写入的令牌</param>
    /// <returns>本地提交结果，不保证对端收到或处理</returns>
    /// <exception cref="OperationCanceledException">调用方取消发送</exception>
    /// <exception cref="TimeoutException">排队与写入合计超过发送期限</exception>
    /// <exception cref="CommunicationException">套接字写入失败</exception>
    Task<SendResult> SendAsync(
        byte[] data,
        IPEndPoint remoteEndPoint,
        CancellationToken cancellationToken = default
    );
    #endregion
}
