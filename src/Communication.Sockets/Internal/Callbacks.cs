using System;
#if NET8_0
using System.Runtime.CompilerServices;
#endif

namespace Communication.Sockets;

/// <summary>
/// 隔离同步订阅异常，诊断订阅者抛错时终止递归上报
/// </summary>
internal static class Callbacks
{
#if NET8_0
    #region Field
    /// <summary>
    /// 按委托实例复用数据事件的只读调用列表，解除订阅后不强持有旧委托
    /// </summary>
    private static readonly ConditionalWeakTable<Delegate, Delegate[]> DataHandlers = new();
    #endregion
#endif

    #region 事件分发
    /// <summary>
    /// 依次调用事件快照中的订阅者
    /// </summary>
    /// <param name="traffic">事件所属端点或会话的计数器</param>
    /// <param name="sender">事件来源</param>
    /// <param name="handlers">订阅者快照</param>
    /// <param name="args">本次通知</param>
    /// <param name="report">普通事件的异常报告入口，诊断事件省略</param>
    /// <param name="events">异步数据通知所属队列，关闭后跳过尚未进入的订阅者</param>
    /// <typeparam name="T">事件参数类型</typeparam>
    internal static void Raise<T>(
        Traffic traffic,
        object sender,
        EventHandler<T>? handlers,
        T args,
        Action<CommunicationException>? report = null,
        DataEventDispatcher? events = null
    )
        where T : EventArgs
    {
        if (handlers == null)
            return;
#if NET8_0
        var snapshot =
            typeof(T) == typeof(DataReceivedEventArgs)
                ? DataHandlers.GetValue(handlers, static key => key.GetInvocationList())
                : handlers.GetInvocationList();
#else
        var snapshot = handlers.GetInvocationList();
#endif
        foreach (EventHandler<T> handler in snapshot)
        {
            if (events?.Closed == true)
                return;
            bool failed = false;
            int start = Environment.TickCount;
            try
            {
                handler(sender, args);
            }
            catch (Exception)
            {
                failed = true;
            }
            // 无符号差值允许系统毫秒计数跨越符号边界，诊断处理时间归属于各自订阅者。
            if (unchecked((uint)(Environment.TickCount - start)) >= 100)
                traffic.SlowCallback();
            if (failed)
            {
                traffic.CallbackError();
                report?.Invoke(
                    new CommunicationException(CommunicationError.Callback, "事件订阅者异常。")
                );
            }
        }
    }
    #endregion
}
