using System;
using System.Diagnostics;

namespace Communication.Sockets;

/// <summary>
/// 单条服务端连接的实时 UTC 记录，首次发生相应活动前各项为空
/// </summary>
public sealed class SessionActivity
{
    #region Field
    /// <summary>
    /// 使活动更新与空闲关闭的最终判定互斥
    /// </summary>
    private readonly object _gate = new();

    /// <summary>
    /// 从接入开始计时，避免系统时间调整影响期限
    /// </summary>
    private long _last = Stopwatch.GetTimestamp();

    /// <summary>
    /// 本连接采用的空闲策略
    /// </summary>
    private readonly SessionIdleMode _mode;

    /// <summary>
    /// 已经开始关闭，不能再由扫描接管
    /// </summary>
    private bool _closing;
    #endregion


    #region Prop
    private DateTimeOffset? _received;

    /// <summary>
    /// 最后一次读取到非空字节块的 UTC 时刻
    /// </summary>
    public DateTimeOffset? LastReceivedAt
    {
        get
        {
            lock (_gate)
                return _received;
        }
    }

    private DateTimeOffset? _sent;

    /// <summary>
    /// 最后一次整条发送成功提交到本机的 UTC 时刻
    /// </summary>
    public DateTimeOffset? LastSentAt
    {
        get
        {
            lock (_gate)
                return _sent;
        }
    }

    private DateTimeOffset? _business;

    /// <summary>
    /// 最后一个进入消息分流的有效入站帧的 UTC 时刻，未配置解码器时按字节块计。
    /// 不含被配置过滤的空帧，不依赖订阅者执行进度，也不代表应用层业务校验通过
    /// </summary>
    public DateTimeOffset? LastBusinessActivityAt
    {
        get
        {
            lock (_gate)
                return _business;
        }
    }
    #endregion


    #region Ctor
    /// <summary>
    /// 在会话登记时启动单调计时
    /// </summary>
    /// <param name="mode">活动重置策略</param>
    internal SessionActivity(SessionIdleMode mode) => _mode = mode;
    #endregion


    #region 活动记录
    /// <summary>
    /// 在解码之前刷新接收期限
    /// </summary>
    internal void Received()
    {
        lock (_gate)
        {
            _last = Stopwatch.GetTimestamp();
            _received = DateTimeOffset.UtcNow;
        }
    }

    /// <summary>
    /// 记录本地完整提交，仅双向策略延长期限
    /// </summary>
    internal void Sent()
    {
        lock (_gate)
        {
            if (_mode == SessionIdleMode.Bidirectional)
                _last = Stopwatch.GetTimestamp();
            _sent = DateTimeOffset.UtcNow;
        }
    }

    /// <summary>
    /// 记录已通过解码和空帧过滤的消息
    /// </summary>
    internal void Routed()
    {
        lock (_gate)
            _business = DateTimeOffset.UtcNow;
    }
    #endregion


    #region 空闲判定
    /// <summary>
    /// 标记正常关闭或其他故障导致的退出
    /// </summary>
    internal void Close()
    {
        lock (_gate)
            _closing = true;
    }

    /// <summary>
    /// 以本轮扫描开始时间为上界，复核期间有新活动则保留会话
    /// </summary>
    /// <param name="now">本轮扫描的单调时间戳</param>
    /// <param name="timeout">配置的空闲期限</param>
    /// <returns>仅首次达到期限并取得关闭权时返回真</returns>
    internal bool TryExpire(long now, TimeSpan timeout)
    {
        lock (_gate)
        {
            if (_closing || (now - _last) / (double)Stopwatch.Frequency < timeout.TotalSeconds)
                return false;
            _closing = true;
            return true;
        }
    }
    #endregion
}
