using System;

namespace Communication.Sockets;

/// <summary>
/// 掉线重连的不可变配置
/// </summary>
public sealed class ReconnectOptions
{
    #region Prop
    /// <summary>
    /// 是否启用自动重连，正重试次数或无限模式均启用
    /// </summary>
    public bool Enabled => Unlimited || MaxAttempts > 0;

    /// <summary>
    /// 无限重试直到主动停止或释放
    /// </summary>
    public bool Unlimited { get; init; }

    /// <summary>
    /// 首次启动失败也按相同策略继续尝试
    /// </summary>
    public bool RetryInitial { get; init; }

    /// <summary>
    /// 每次失败后将基础间隔翻倍
    /// </summary>
    public bool Exponential { get; init; }
    private TimeSpan _maxDelay = TimeSpan.FromMilliseconds(int.MaxValue);

    /// <summary>
    /// 应用抖动后的间隔上限
    /// </summary>
    public TimeSpan MaxDelay
    {
        get => _maxDelay;
        init => _maxDelay = Guard.Duration(value, nameof(MaxDelay));
    }
    private double _jitter;

    /// <summary>
    /// 随机上下浮动比例，范围为零至一
    /// </summary>
    public double Jitter
    {
        get => _jitter;
        init =>
            _jitter =
                value >= 0 && value <= 1
                    ? value
                    : throw new ArgumentOutOfRangeException(nameof(Jitter));
    }
    private TimeSpan _stable;

    /// <summary>
    /// 连接至少维持此时长才重置退避，默认立即重置
    /// </summary>
    public TimeSpan StablePeriod
    {
        get => _stable;
        init =>
            _stable =
                value >= TimeSpan.Zero
                    ? value
                    : throw new ArgumentOutOfRangeException(nameof(StablePeriod));
    }

    /// <summary>
    /// 每次掉线的重试次数上限，零且未选无限模式表示关闭，禁止负值，默认 0
    /// </summary>
    public int MaxAttempts { get; }

    /// <summary>
    /// 重试基础等待时间，范围为 1 至 2147483647 毫秒，默认 1 秒
    /// </summary>
    public TimeSpan Delay { get; }
    #endregion


    #region Ctor
    /// <summary>
    /// 创建掉线重连配置
    /// </summary>
    /// <param name="maxAttempts">每次掉线的重试次数上限，零且未选无限模式表示关闭，禁止负值，默认 0</param>
    /// <param name="delay">重试基础等待时间，范围为 1 至 2147483647 毫秒，默认 1 秒</param>
    public ReconnectOptions(int maxAttempts = 0, TimeSpan? delay = null)
    {
        if (maxAttempts < 0)
            throw new ArgumentOutOfRangeException(nameof(maxAttempts));
        MaxAttempts = maxAttempts;
        Delay = Guard.Duration(delay ?? TimeSpan.FromSeconds(1), nameof(delay));
    }
    #endregion
}
