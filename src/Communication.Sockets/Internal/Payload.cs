using System;
using System.Text;

namespace Communication.Sockets;

/// <summary>
/// 将应用文本转换为原始字节，不添加分隔符
/// </summary>
public static class Payload
{
    #region 文本编码
    /// <summary>
    /// 按指定编码转换文本
    /// </summary>
    /// <param name="text">原文</param>
    /// <param name="encoding">省略时使用 UTF-8</param>
    /// <returns>待提交字节</returns>
    public static byte[] Encode(string text, Encoding? encoding = null) =>
        (encoding ?? Encoding.UTF8).GetBytes(text ?? throw new ArgumentNullException(nameof(text)));

    /// <summary>
    /// 解析成对的十六进制数字，只允许字节之间或首尾出现空白
    /// </summary>
    /// <param name="hex">十六进制文本</param>
    /// <returns>解析后的字节</returns>
    public static byte[] Hex(string hex)
    {
        if (hex == null)
            throw new ArgumentNullException(nameof(hex));

        var result = new byte[hex.Length / 2];
        int n = 0;
        int high = -1;
        foreach (char c in hex)
        {
            if (char.IsWhiteSpace(c) && high < 0)
                continue;
            int digit = c switch
            {
                >= '0' and <= '9' => c - '0',
                >= 'A' and <= 'F' => c - 'A' + 10,
                >= 'a' and <= 'f' => c - 'a' + 10,
                _ => throw new FormatException("十六进制字节格式无效。"),
            };
            if (high < 0)
                high = digit;
            else
            {
                result[n++] = (byte)(high * 16 + digit);
                high = -1;
            }
        }
        if (high >= 0)
            throw new FormatException("十六进制数字须成对。");
        Array.Resize(ref result, n);
        return result;
    }

    /// <summary>
    /// 将字节转换为大写十六进制文本
    /// </summary>
    /// <param name="data">完整数据</param>
    /// <returns>以空格分隔的十六进制字节</returns>
    public static string ToHex(byte[] data) => BitConverter.ToString(data).Replace('-', ' ');

    /// <summary>
    /// 按连接连续解码原始字节块，禁止跨连接复用解码器
    /// </summary>
    /// <param name="decoder">本次连接独占的字符解码器</param>
    /// <param name="block">本次收到的数据</param>
    /// <param name="flush">是否结束文本流</param>
    /// <returns>本次可交付的字符</returns>
    public static string DecodeBlock(Decoder decoder, byte[] block, bool flush = false)
    {
        if (decoder == null)
            throw new ArgumentNullException(nameof(decoder));
        if (block == null)
            throw new ArgumentNullException(nameof(block));
        var chars = new char[decoder.GetCharCount(block, 0, block.Length, flush)];
        int n = decoder.GetChars(block, 0, block.Length, chars, 0, flush);
        return new string(chars, 0, n);
    }
    #endregion
}
