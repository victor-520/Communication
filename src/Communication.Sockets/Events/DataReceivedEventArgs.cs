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
    /// 有效字节数，读取时无需复制数据
    /// </summary>
    public int Length => _data.Length;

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
    /// 只复制本次交付的有效片段，隔离后续复用
    /// </summary>
    /// <param name="data">接收缓冲区</param>
    /// <param name="offset">有效数据偏移</param>
    /// <param name="privateSnapshot">仅允许 TCP 读取循环共享其未对外暴露的地址快照</param>
    /// <param name="count">有效字节数</param>
    /// <param name="remoteEndPoint">远端地址</param>
    /// <param name="sessionId">会话标识</param>
    internal DataReceivedEventArgs(
        byte[] data,
        int count,
        IPEndPoint remoteEndPoint,
        Guid? sessionId,
        int offset = 0,
        bool privateSnapshot = false
    )
    {
        if (data is null)
            throw new ArgumentNullException(nameof(data));
        if (sessionId == Guid.Empty)
            throw new ArgumentException("会话标识无效。", nameof(sessionId));
        _data = new byte[count];
        Buffer.BlockCopy(data, offset, _data, 0, count);
        _remote = privateSnapshot
            ? remoteEndPoint
            : Guard.Copy(remoteEndPoint, nameof(remoteEndPoint));
        SessionId = sessionId;
    }
    #endregion
    #region 完整帧文本
    /// <summary>
    /// 按完整帧解码，默认 UTF-8
    /// </summary>
    /// <param name="encoding">调用方指定的字符编码</param>
    /// <returns>完整帧文本</returns>
    public string GetText(System.Text.Encoding? encoding = null) =>
        (encoding ?? System.Text.Encoding.UTF8).GetString(_data);
    #endregion
}
