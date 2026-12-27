using System.Threading;
using System.Threading.Tasks;

namespace Communication.Sockets;

/// <summary>
/// 按套接字统计实际流量，可同时汇入服务端累计值
/// </summary>
internal sealed class Traffic
{
    #region Field
    /// <summary>
    /// 所属服务端的累计计数器
    /// </summary>
    private readonly Traffic? _total;

    /// <summary>
    /// 已确认写入的字节数
    /// </summary>
    private long _sent;

    /// <summary>
    /// 已读取的字节数
    /// </summary>
    private long _received;

    /// <summary>
    /// 满载拒绝次数
    /// </summary>
    private long _rejected;
    #endregion


    #region Prop
    /// <summary>
    /// 各项累计值的快照
    /// </summary>
    internal SocketStatistics Snapshot =>
        new(
            Interlocked.Read(ref _sent),
            Interlocked.Read(ref _received),
            Interlocked.Read(ref _rejected)
        );
    #endregion


    #region Ctor
    /// <summary>
    /// 建立独立计数器
    /// </summary>
    /// <param name="total">需要同步累计的服务端统计</param>
    internal Traffic(Traffic? total = null) => _total = total;
    #endregion


    #region 流量累计
    /// <summary>
    /// 累计本机提交量
    /// </summary>
    /// <param name="count">已提交字节数</param>
    internal void Sent(int count)
    {
        Interlocked.Add(ref _sent, count);
        _total?.Sent(count);
    }

    /// <summary>
    /// 累计本机读取量
    /// </summary>
    /// <param name="count">已读取字节数</param>
    internal void Received(int count)
    {
        Interlocked.Add(ref _received, count);
        _total?.Received(count);
    }

    /// <summary>
    /// 记录准入阶段的容量拒绝
    /// </summary>
    /// <param name="operation">本次提交</param>
    /// <returns>原始操作</returns>
    internal SendOperation Track(SendOperation operation)
    {
        if (
            operation.Admission.Status == TaskStatus.RanToCompletion
            && operation.Admission.Result == SendStatus.QueueFull
        )
        {
            Interlocked.Increment(ref _rejected);
            _total?.Track(operation);
        }
        return operation;
    }
    #endregion
}
