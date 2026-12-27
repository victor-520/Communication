using System;

namespace Communication.Sockets;

/// <summary>
/// 掉线重连的不可变配置
/// </summary>
public sealed class ReconnectOptions
{
    #region Prop
    /// <summary>
    /// 每次掉线的重试次数上限，零表示关闭，禁止负值，默认 0
    /// </summary>
    public int MaxAttempts { get; }

    /// <summary>
    /// 每次重试前的固定等待时间，范围为 1 至 2147483647 毫秒，默认 1 秒
    /// </summary>
    public TimeSpan Delay { get; }
    #endregion


    #region Ctor
    /// <summary>
    /// 创建掉线重连配置
    /// </summary>
    /// <param name="maxAttempts">每次掉线的重试次数上限，零表示关闭，禁止负值，默认 0</param>
    /// <param name="delay">每次重试前的固定等待时间，范围为 1 至 2147483647 毫秒，默认 1 秒</param>
    public ReconnectOptions(int maxAttempts = 0, TimeSpan? delay = null)
    {
        if (maxAttempts < 0)
            throw new ArgumentOutOfRangeException(nameof(maxAttempts));
        MaxAttempts = maxAttempts;
        Delay = Guard.Duration(delay ?? TimeSpan.FromSeconds(1), nameof(delay));
    }
    #endregion
}
