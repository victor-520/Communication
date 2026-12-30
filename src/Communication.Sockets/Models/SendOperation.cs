using System.Threading.Tasks;

namespace Communication.Sockets;

/// <summary>
/// 一次发送的排队结果和最终写入结果
/// </summary>
public sealed class SendOperation
{
    #region Prop
    /// <summary>
    /// 入队时完成为 Queued，未入队时返回拒绝或中断原因
    /// </summary>
    public Task<SendStatus> Admission { get; }

    /// <summary>
    /// 完整写入或终止时完成，设备处理情况仍需协议确认
    /// </summary>
    public Task<SendResult> Completion { get; }
    #endregion


    #region Ctor
    /// <summary>
    /// 绑定同一请求的两阶段结果
    /// </summary>
    /// <param name="admission">入队通知</param>
    /// <param name="completion">写入结果</param>
    internal SendOperation(Task<SendStatus> admission, Task<SendResult> completion)
    {
        Admission = admission;
        Completion = completion;
    }
    #endregion


    #region 发送拒绝
    /// <summary>
    /// 创建未进入队列的结果
    /// </summary>
    /// <param name="status">拒绝原因</param>
    /// <param name="detail">预算拒绝的具体原因</param>
    /// <returns>已完成的两阶段结果</returns>
    internal static SendOperation Rejected(SendStatus status, string? detail = null) =>
        new(
            Task.FromResult(status),
            Task.FromResult(
                new SendResult(
                    status,
                    0,
                    status,
                    detail == null
                        ? null
                        : new CommunicationException(CommunicationError.Send, detail)
                )
            )
        );
    #endregion
}
