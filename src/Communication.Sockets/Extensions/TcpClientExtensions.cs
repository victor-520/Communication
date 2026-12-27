using System;
using System.Globalization;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace Communication.Sockets;

/// <summary>
/// 将文本转换为字节后沿用客户端发送通道，不追加换行符
/// </summary>
public static class TcpClientExtensions
{
    #region 文本发送
    /// <summary>
    /// 使用指定字符编码发送文本
    /// </summary>
    /// <param name="client">目标客户端</param>
    /// <param name="text">非空文本</param>
    /// <param name="encoding">字符编码，默认 UTF-8</param>
    /// <param name="cancellationToken">排队与写入取消令牌</param>
    /// <returns>本地写入结果</returns>
    public static Task<SendResult> SendAsync(
        this ITcpClient client,
        string text,
        Encoding? encoding = null,
        CancellationToken cancellationToken = default
    )
    {
        if (client == null)
            throw new ArgumentNullException(nameof(client));
        if (text == null)
            throw new ArgumentNullException(nameof(text));
        return client.SendAsync((encoding ?? Encoding.UTF8).GetBytes(text), cancellationToken);
    }

    /// <summary>
    /// 发送十六进制字节串，允许空白分隔
    /// </summary>
    /// <param name="client">目标客户端</param>
    /// <param name="hex">偶数个十六进制数字</param>
    /// <param name="cancellationToken">排队与写入取消令牌</param>
    /// <returns>本地写入结果</returns>
    /// <exception cref="FormatException">数字不成对或含非法字符</exception>
    public static Task<SendResult> SendHexAsync(
        this ITcpClient client,
        string hex,
        CancellationToken cancellationToken = default
    )
    {
        if (client == null)
            throw new ArgumentNullException(nameof(client));
        if (hex == null)
            throw new ArgumentNullException(nameof(hex));
        var digits = new StringBuilder(hex.Length);
        foreach (char c in hex)
        {
            if (char.IsWhiteSpace(c))
                continue;
            if (!Uri.IsHexDigit(c))
                throw new FormatException("无效的十六进制字符。");
            digits.Append(c);
        }
        if (digits.Length % 2 != 0)
            throw new FormatException("十六进制数字须成对。");
        var data = new byte[digits.Length / 2];
        for (int i = 0; i < data.Length; i++)
            data[i] = byte.Parse(
                digits.ToString(i * 2, 2),
                NumberStyles.HexNumber,
                CultureInfo.InvariantCulture
            );
        return client.SendAsync(data, cancellationToken);
    }
    #endregion
}
