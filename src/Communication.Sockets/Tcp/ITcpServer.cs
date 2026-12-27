using System;
using System.Collections.Generic;
using System.Net;
using System.Threading;
using System.Threading.Tasks;

namespace Communication.Sockets;

/// <summary>
/// 负责监听和管理独立 TCP 会话的服务端，同步释放永久终止实例，等待退出请先异步停止
/// </summary>
public interface ITcpServer : IDisposable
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
    /// 会话登记后、首次读取前触发，可在此订阅会话数据
    /// </summary>
    event EventHandler<SessionEventArgs>? SessionOpened;

    /// <summary>
    /// 会话移出活动集合后触发，每个已登记会话仅通知一次
    /// </summary>
    event EventHandler<SessionEventArgs>? SessionClosed;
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
    /// 当前活动会话集合的只读快照，元素可能随后断开
    /// </summary>
    IReadOnlyList<ITcpSession> Sessions { get; }

    /// <summary>
    /// 实际绑定地址的副本，尚未绑定时为空
    /// </summary>
    IPEndPoint? LocalEndPoint { get; }
    #endregion


    #region 生命周期
    /// <summary>
    /// 启动监听，已激活时直接完成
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
}
