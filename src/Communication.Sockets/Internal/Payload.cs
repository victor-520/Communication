using System;
using System.Globalization;
using System.Text;

namespace Communication.Sockets;

/// <summary>
/// 将应用文本转换为原始字节，不添加分隔符
/// </summary>
internal static class Payload
{
    #region 文本编码
    /// <summary>
    /// 按指定编码转换文本
    /// </summary>
    /// <param name="text">原文</param>
    /// <param name="encoding">省略时使用 UTF-8</param>
    /// <returns>待提交字节</returns>
    internal static byte[] Encode(string text, Encoding? encoding) =>
        (encoding ?? Encoding.UTF8).GetBytes(text ?? throw new ArgumentNullException(nameof(text)));

    /// <summary>
    /// 忽略空白并逐对解析十六进制数字
    /// </summary>
    /// <param name="hex">十六进制文本</param>
    /// <returns>解析后的字节</returns>
    internal static byte[] Hex(string hex)
    {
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
        return data;
    }
    #endregion
}
