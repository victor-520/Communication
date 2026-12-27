using System;

namespace Communication.Sockets;

/// <summary>
/// 仅供单个 TCP 会话串行调用的分帧策略，未消费字节由调用方保留
/// </summary>
public interface IFrameDecoder
{
    #region 帧解析
    /// <summary>
    /// 尝试从缓存头部提取一帧，非法输入应抛出格式异常
    /// </summary>
    /// <param name="buffer">仅本次借用的连续数据，禁止修改或保留</param>
    /// <param name="consumed">成功时移除的前缀字节数，须大于零且不超过缓存长度，数据不足时为零</param>
    /// <param name="frame">成功时为已消费前缀内的有效载荷切片，数据不足时为默认值</param>
    /// <returns>成功提取一帧时为真，需更多数据时为假</returns>
    /// <exception cref="FormatException">已确定帧格式错误，继续等待无法恢复</exception>
    bool TryDecode(ArraySegment<byte> buffer, out int consumed, out ArraySegment<byte> frame);
    #endregion
}
