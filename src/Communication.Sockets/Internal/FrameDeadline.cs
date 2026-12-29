using System;
using System.Diagnostics;
using System.Threading;

namespace Communication.Sockets;

/// <summary>
/// 为单次 TCP 连接复用一个单次触发的计时器，只有等待残帧时才安排唤醒
/// </summary>
internal sealed class FrameDeadline : IDisposable
{
    #region Field
    /// <summary>
    /// 当前连接的单调时钟
    /// </summary>
    private readonly Stopwatch _clock = Stopwatch.StartNew();

    /// <summary>
    /// 当前连接的协议期限
    /// </summary>
    private readonly MessageOptions _options;

    /// <summary>
    /// 仅关闭创建此计时器的会话
    /// </summary>
    private readonly MessageRouter _router;

    /// <summary>
    /// 同时作为读取完成与超时回调的互斥锁
    /// </summary>
    private readonly Timer _timer;

    /// <summary>
    /// 最近一次读取完成时刻
    /// </summary>
    private TimeSpan _received;

    /// <summary>
    /// 当前帧首批字节的接收时刻
    /// </summary>
    private TimeSpan _first;

    /// <summary>
    /// 当前有效的最早期限，空值表示没有等待中的残帧
    /// </summary>
    private TimeSpan? _due;

    /// <summary>
    /// 最早期限对应的故障分类
    /// </summary>
    private CommunicationError _reason;

    /// <summary>
    /// 等待下一次读取时保留的字节数
    /// </summary>
    private int _bytes;
    #endregion

    #region Ctor
    /// <summary>
    /// 将计时器绑定到当前连接的关闭入口
    /// </summary>
    /// <param name="options">至少启用一项期限的消息策略</param>
    /// <param name="router">会话路由器</param>
    internal FrameDeadline(MessageOptions options, MessageRouter router)
    {
        _options = options;
        _router = router;
        _timer = new Timer(Wake, null, Timeout.Infinite, Timeout.Infinite);
    }
    #endregion

    #region Override IDisposable
    /// <inheritdoc />
    public void Dispose()
    {
        lock (_timer)
        {
            _due = null;
            _timer.Dispose();
        }
    }
    #endregion

    #region 残帧期限
    /// <summary>
    /// 以接收时刻计算两项期限，跨过完整帧边界时重新起算总期限
    /// </summary>
    /// <param name="newFrame">残帧是否从本批数据开始</param>
    /// <param name="bytes">未消费字节数</param>
    internal void Arm(bool newFrame, int bytes)
    {
        lock (_timer)
        {
            if (newFrame)
                _first = _received;
            _bytes = bytes;
            var idle = _received + _options.FrameIdleTimeout;
            var total = _first + _options.FrameAssemblyTimeout;
            bool useIdle = !total.HasValue || idle < total;
            _due = useIdle ? idle : total;
            _reason = useIdle
                ? CommunicationError.FrameIdleTimeout
                : CommunicationError.FrameAssemblyTimeout;
            if (!Schedule())
                throw Failure();
        }
    }

    /// <summary>
    /// 与计时回调串行裁决临界到达的尾段，过期数据不得进入解码器
    /// </summary>
    internal void EndRead()
    {
        lock (_timer)
        {
            _received = _clock.Elapsed;
            if (!_due.HasValue)
                return;
            bool expired = _received >= _due.Value;
            _due = null;
            _timer.Change(Timeout.Infinite, Timeout.Infinite);
            if (expired)
                throw Failure();
        }
    }

    /// <summary>
    /// 旧回调可能已经排队，按最新期限复核后再中断挂起的接收
    /// </summary>
    /// <param name="state">未使用的计时器状态</param>
    private void Wake(object? state)
    {
        lock (_timer)
        {
            if (!_due.HasValue || Schedule())
                return;
        }
        _router.Close();
    }

    /// <summary>
    /// 向上取整剩余毫秒，避免提前唤醒时误断
    /// </summary>
    /// <returns>尚未到期且已安排唤醒时为真</returns>
    private bool Schedule()
    {
        var remaining = _due!.Value - _clock.Elapsed;
        if (remaining <= TimeSpan.Zero)
            return false;
        _timer.Change((int)Math.Ceiling(remaining.TotalMilliseconds), Timeout.Infinite);
        return true;
    }

    /// <summary>
    /// 按期限分类报告残帧大小，不记录载荷
    /// </summary>
    /// <returns>用于会话诊断的超时故障</returns>
    private CommunicationException Failure() =>
        new(
            _reason,
            _reason == CommunicationError.FrameIdleTimeout
                ? $"TCP 残帧等待新数据超时，剩余 {_bytes} 字节，间隔上限 {_options.FrameIdleTimeout}。"
                : $"TCP 整帧接收超过总期限，剩余 {_bytes} 字节，总期限 {_options.FrameAssemblyTimeout}。"
        );
    #endregion
}
