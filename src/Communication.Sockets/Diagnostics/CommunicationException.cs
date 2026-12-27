using System;

namespace Communication.Sockets;

/// <summary>
/// 带故障分类和原始原因的通信异常
/// </summary>
public sealed class CommunicationException : Exception
{
    #region Prop
    /// <summary>
    /// 通信失败的环节
    /// </summary>
    public CommunicationError Error { get; }
    #endregion


    #region Ctor
    /// <summary>
    /// 记录通信故障并保留异常链
    /// </summary>
    /// <param name="error">失败环节</param>
    /// <param name="message">可供诊断的故障描述</param>
    /// <param name="innerException">底层异常，无底层异常时为空</param>
    public CommunicationException(
        CommunicationError error,
        string message,
        Exception? innerException = null
    )
        : base(message, innerException)
    {
        if (!Enum.IsDefined(typeof(CommunicationError), error))
            throw new ArgumentOutOfRangeException(nameof(error));
        if (string.IsNullOrWhiteSpace(message))
            throw new ArgumentException("故障描述不能为空。", nameof(message));
        Error = error;
    }
    #endregion
}
