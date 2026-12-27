using System;
using System.Net;

namespace Communication.Sockets;

/// <summary>
/// 独立于接收缓存的数据通知
/// </summary>
public sealed class DataReceivedEventArgs : EventArgs
{
    #region Field
    /// <summary>
    /// 隔离外部修改的远端地址
    /// </summary>
    private readonly IPEndPoint _remote;

    /// <summary>
    /// 与接收缓存分离的有效字节
    /// </summary>
    private readonly byte[] _data;
    #endregion


    #region Prop
    /// <summary>
    /// 每次读取返回独立副本，可长期持有
    /// </summary>
    public byte[] Data => (byte[])_data.Clone();

    /// <summary>
    /// 远端地址副本
    /// </summary>
    public IPEndPoint RemoteEndPoint => Guard.Copy(_remote, nameof(RemoteEndPoint));

    /// <summary>
    /// TCP 会话标识，UDP 数据报为空
    /// </summary>
    public Guid? SessionId { get; }
    #endregion


    #region Ctor
    /// <summary>
    /// 创建独立于接收缓存的数据通知
    /// </summary>
    /// <param name="data">构造时复制的有效数据</param>
    /// <param name="remoteEndPoint">远端地址副本</param>
    /// <param name="sessionId">TCP 会话标识，UDP 数据报为空</param>
    public DataReceivedEventArgs(byte[] data, IPEndPoint remoteEndPoint, Guid? sessionId = null)
        : this(data, data?.Length ?? 0, remoteEndPoint, sessionId) { }

    /// <summary>
    /// 只复制本次读取的有效前缀，隔离后续复用
    /// </summary>
    /// <param name="data">接收缓冲区</param>
    /// <param name="count">有效字节数</param>
    /// <param name="remoteEndPoint">远端地址</param>
    /// <param name="sessionId">会话标识</param>
    internal DataReceivedEventArgs(
        byte[] data,
        int count,
        IPEndPoint remoteEndPoint,
        Guid? sessionId
    )
    {
        if (data is null)
            throw new ArgumentNullException(nameof(data));
        if (sessionId == Guid.Empty)
            throw new ArgumentException("会话标识无效。", nameof(sessionId));
        _data = new byte[count];
        Buffer.BlockCopy(data, 0, _data, 0, count);
        _remote = Guard.Copy(remoteEndPoint, nameof(remoteEndPoint));
        SessionId = sessionId;
    }
    #endregion
}
