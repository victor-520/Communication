using System;

namespace Communication.Sockets;

/// <summary>
/// 隔离同步订阅异常，诊断订阅者抛错时终止递归上报
/// </summary>
internal static class Callbacks
{
    #region 事件分发
    /// <summary>
    /// 依次调用事件快照中的订阅者
    /// </summary>
    /// <param name="sender">事件来源</param>
    /// <param name="handlers">订阅者快照</param>
    /// <param name="args">本次通知</param>
    /// <param name="report">普通事件的异常报告入口，诊断事件省略</param>
    /// <typeparam name="T">事件参数类型</typeparam>
    internal static void Raise<T>(
        object sender,
        EventHandler<T>? handlers,
        T args,
        Action<CommunicationException>? report = null
    )
        where T : EventArgs
    {
        if (handlers == null)
            return;
        foreach (EventHandler<T> handler in handlers.GetInvocationList())
        {
            try
            {
                handler(sender, args);
            }
            catch (Exception ex)
            {
                report?.Invoke(
                    new CommunicationException(CommunicationError.Callback, "事件订阅者异常。", ex)
                );
            }
        }
    }
    #endregion
}
