using System;
using System.Net;

namespace Communication.Sockets;

/// <summary>
/// TCP 会话身份快照
/// </summary>
public sealed class SessionInfo
{
    #region Field
    /// <summary>
    /// 隔离外部修改的远端地址
    /// </summary>
    private readonly IPEndPoint _remote;

    /// <summary>
    /// 隔离外部修改的本地地址
    /// </summary>
    private readonly IPEndPoint _local;
    #endregion


    #region Prop
    /// <summary>
    /// 每次建连独立生成的非空标识
    /// </summary>
    public Guid Id { get; }

    /// <summary>
    /// 已连接的本地地址副本，端口非零
    /// </summary>
    public IPEndPoint LocalEndPoint => Guard.Copy(_local, nameof(LocalEndPoint));

    /// <summary>
    /// 远端地址副本，端口非零
    /// </summary>
    public IPEndPoint RemoteEndPoint => Guard.Copy(_remote, nameof(RemoteEndPoint));

    /// <summary>
    /// 连接建立时刻，库创建的会话使用 UTC
    /// </summary>
    public DateTimeOffset ConnectedAt { get; }

    /// <summary>
    /// 服务端接入会话的实时活动记录，客户端和手工创建的身份快照为空
    /// </summary>
    public SessionActivity? Activity { get; internal init; }
    #endregion


    #region Ctor
    /// <summary>
    /// 创建TCP 会话身份快照
    /// </summary>
    /// <param name="id">每次建连独立生成的非空标识</param>
    /// <param name="localEndPoint">已连接的本地地址副本，端口非零</param>
    /// <param name="remoteEndPoint">远端地址副本，端口非零</param>
    /// <param name="connectedAt">连接建立时刻</param>
    public SessionInfo(
        Guid id,
        IPEndPoint localEndPoint,
        IPEndPoint remoteEndPoint,
        DateTimeOffset connectedAt
    )
    {
        if (id == Guid.Empty)
            throw new ArgumentException("会话标识无效。", nameof(id));
        _local = Guard.Copy(localEndPoint, nameof(localEndPoint), true);
        _remote = Guard.Copy(remoteEndPoint, nameof(remoteEndPoint), true);
        Id = id;
        ConnectedAt = connectedAt;
    }
    #endregion
}
