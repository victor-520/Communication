using System;
using System.Net;

namespace Communication.Sockets;

/// <summary>
/// 集中校验跨框架参数并隔离可变地址
/// </summary>
internal static class Guard
{
    #region 字节片段
    /// <summary>
    /// 检查 TCP 发送片段，禁止提交空字节流
    /// </summary>
    /// <param name="data">原始数组</param>
    /// <param name="offset">起始下标</param>
    /// <param name="count">有效长度</param>
    internal static void Stream(byte[] data, int offset, int count)
    {
        if (data == null)
            throw new ArgumentNullException(nameof(data));
        if (offset < 0 || offset > data.Length)
            throw new ArgumentOutOfRangeException(nameof(offset));
        if (count <= 0 || count > data.Length - offset)
            throw new ArgumentOutOfRangeException(nameof(count));
    }
    #endregion


    #region 地址快照
    /// <summary>
    /// 复制终结点和地址，隔离外部端口修改和 IPv6 作用域变更
    /// </summary>
    /// <param name="value">待复制的地址</param>
    /// <param name="name">调用方参数名</param>
    /// <param name="remote">是否要求非零目标端口</param>
    /// <returns>独立的终结点副本</returns>
    internal static IPEndPoint Copy(IPEndPoint value, string name, bool remote = false)
    {
        if (value is null)
            throw new ArgumentNullException(name);
        if (remote && value.Port == 0)
            throw new ArgumentOutOfRangeException(name, "目标端口不能为零。");
        var address = value.Address ?? throw new ArgumentException("缺少 IP 地址。", name);
        var bytes = address.GetAddressBytes();
        return new IPEndPoint(
            bytes.Length == 4 ? new IPAddress(bytes) : new IPAddress(bytes, address.ScopeId),
            value.Port
        );
    }
    #endregion


    #region 期限校验
    /// <summary>
    /// 校验双目标框架均可表达的计时期限
    /// </summary>
    /// <param name="value">候选期限</param>
    /// <param name="name">调用方参数名</param>
    /// <returns>一毫秒至整数毫秒上限之间的期限</returns>
    internal static TimeSpan Duration(TimeSpan value, string name)
    {
        if (value < TimeSpan.FromMilliseconds(1) || value > TimeSpan.FromMilliseconds(int.MaxValue))
            throw new ArgumentOutOfRangeException(name);
        return value;
    }
    #endregion
}
