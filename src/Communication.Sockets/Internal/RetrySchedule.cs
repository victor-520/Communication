using System;

namespace Communication.Sockets;

/// <summary>
/// 仅由一个客户端运行代次推进的重试预算
/// </summary>
internal sealed class RetrySchedule
{
    #region Field
    /// <summary>
    /// 用户选择的退避策略
    /// </summary>
    private readonly ReconnectOptions _options;

    /// <summary>
    /// 本代独立的间隔扰动源
    /// </summary>
    private readonly Random _random = new(Guid.NewGuid().GetHashCode());

    /// <summary>
    /// 自上次稳定连接以来已安排的尝试数
    /// </summary>
    private int _used;
    #endregion

    #region Ctor
    /// <summary>
    /// 从未消耗的预算开始
    /// </summary>
    /// <param name="options">重试策略</param>
    internal RetrySchedule(ReconnectOptions options) => _options = options;
    #endregion

    #region 退避计算
    /// <summary>
    /// 根据上轮在线时长确定下一次重试
    /// </summary>
    /// <param name="duration">连接失败时为空</param>
    /// <returns>预算用尽时为空，否则返回退避时间</returns>
    internal TimeSpan? Next(TimeSpan? duration)
    {
        if (duration >= _options.StablePeriod)
            _used = 0;
        if (!_options.Unlimited && _used >= _options.MaxAttempts)
            return null;
        double cap = _options.MaxDelay.TotalMilliseconds;
        double ms = _options.Delay.TotalMilliseconds;
        if (_options.Exponential)
            ms *= Math.Pow(2, Math.Min(_used, 31));
        if (_used < int.MaxValue)
            _used++;
        ms = Math.Min(ms, cap) * (1 + _options.Jitter * (2 * _random.NextDouble() - 1));
        return TimeSpan.FromMilliseconds(Math.Max(1, Math.Min(cap, ms)));
    }
    #endregion
}
