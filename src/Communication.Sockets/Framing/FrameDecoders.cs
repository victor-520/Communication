using System;

namespace Communication.Sockets;

/// <summary>
/// 按本次读取的字节块交付，块边界不表示协议边界
/// </summary>
public sealed class RawFrameDecoder : IFrameDecoder
{
    #region Override IFrameDecoder
    /// <inheritdoc />
    public bool TryDecode(ArraySegment<byte> buffer, out int consumed, out ArraySegment<byte> frame)
    {
        consumed = buffer.Count;
        frame = consumed == 0 ? default : buffer;
        return consumed != 0;
    }
    #endregion
}

/// <summary>
/// 每帧交付固定数量的字节
/// </summary>
public sealed class FixedLengthFrameDecoder : IFrameDecoder
{
    #region Field
    /// <summary>
    /// 完整报文的字节数
    /// </summary>
    private readonly int _size;
    #endregion

    #region Ctor
    /// <summary>
    /// 指定完整报文大小
    /// </summary>
    /// <param name="length">每帧字节数，须为正数</param>
    public FixedLengthFrameDecoder(int length) =>
        _size = length > 0 ? length : throw new ArgumentOutOfRangeException(nameof(length));
    #endregion

    #region Override IFrameDecoder
    /// <inheritdoc />
    public bool TryDecode(ArraySegment<byte> buffer, out int consumed, out ArraySegment<byte> frame)
    {
        consumed = buffer.Count >= _size ? _size : 0;
        frame =
            consumed == 0
                ? default
                : new ArraySegment<byte>(buffer.Array!, buffer.Offset, consumed);
        return consumed != 0;
    }
    #endregion
}

/// <summary>
/// 按字节序列切分，跨块保留已扫描位置及匹配前缀长度
/// </summary>
public sealed class DelimiterFrameDecoder : IFrameDecoder
{
    #region Field
    /// <summary>
    /// 结束符的独立副本
    /// </summary>
    private readonly byte[] _delimiter;

    /// <summary>
    /// 前缀匹配失败时可复用的长度
    /// </summary>
    private readonly int[] _prefix;

    /// <summary>
    /// 是否将结束符交给业务
    /// </summary>
    private readonly bool _keep;

    /// <summary>
    /// 本帧已扫描字节数
    /// </summary>
    private int _cursor;

    /// <summary>
    /// 当前匹配的前缀长度
    /// </summary>
    private int _matched;
    #endregion

    #region Ctor
    /// <summary>
    /// 建立结束符前缀表
    /// </summary>
    /// <param name="delimiter">非空结束符，例如 CRLF 对应 13 和 10</param>
    /// <param name="keepDelimiter">是否保留结束符</param>
    public DelimiterFrameDecoder(byte[] delimiter, bool keepDelimiter = false)
    {
        Guard.Stream(delimiter, 0, delimiter?.Length ?? 0);
        _delimiter = (byte[])delimiter!.Clone();
        _keep = keepDelimiter;
        _prefix = new int[_delimiter.Length];
        for (int i = 1; i < _prefix.Length; i++)
            _prefix[i] = Advance(_prefix[i - 1], _delimiter[i]);
    }
    #endregion

    #region Override IFrameDecoder
    /// <inheritdoc />
    public bool TryDecode(ArraySegment<byte> buffer, out int consumed, out ArraySegment<byte> frame)
    {
        while (_cursor < buffer.Count)
        {
            _matched = Advance(_matched, buffer.Array![buffer.Offset + _cursor++]);
            if (_matched != _delimiter.Length)
                continue;
            consumed = _cursor;
            frame = new ArraySegment<byte>(
                buffer.Array!,
                buffer.Offset,
                _keep ? consumed : consumed - _matched
            );
            _cursor = _matched = 0;
            return true;
        }
        consumed = 0;
        frame = default;
        return false;
    }
    #endregion

    #region 前缀匹配
    /// <summary>
    /// 沿前缀表回退并匹配下一字节
    /// </summary>
    /// <param name="length">已匹配长度</param>
    /// <param name="value">输入字节</param>
    /// <returns>新的匹配长度</returns>
    private int Advance(int length, byte value)
    {
        while (length > 0 && _delimiter[length] != value)
            length = _prefix[length - 1];
        return _delimiter[length] == value ? length + 1 : length;
    }
    #endregion
}

/// <summary>
/// 按无符号长度字段确定总长，默认以长度字段末尾为头部终点
/// </summary>
public sealed class LengthFieldFrameDecoder : IFrameDecoder
{
    #region Field
    /// <summary>
    /// 长度字段起始位置
    /// </summary>
    private readonly int _offset;

    /// <summary>
    /// 无符号字段宽度
    /// </summary>
    private readonly int _width;

    /// <summary>
    /// 完整报文头长度
    /// </summary>
    private readonly int _header;

    /// <summary>
    /// 低位字节是否在前
    /// </summary>
    private readonly bool _little;

    /// <summary>
    /// 换算为整帧长度时的增量
    /// </summary>
    private readonly long _delta;

    /// <summary>
    /// 从交付结果中移除的前缀长度
    /// </summary>
    private readonly int _strip;

    /// <summary>
    /// 整帧可接受的字节上限
    /// </summary>
    private readonly int _maximum;
    #endregion

    #region Ctor
    /// <summary>
    /// 配置长度字段及交付范围
    /// </summary>
    /// <param name="offset">长度字段的零基偏移</param>
    /// <param name="fieldLength">字段宽度，1 至 8 字节</param>
    /// <param name="littleEndian">是否使用小端序</param>
    /// <param name="adjustment">总长的额外修正值</param>
    /// <param name="includesHeader">字段值是否包含报文头</param>
    /// <param name="stripBytes">交付前剥离的头部字节数</param>
    /// <param name="headerLength">含长度字段的头部总长，默认截至字段末尾</param>
    /// <param name="maxFrameLength">含头部的整帧字节上限</param>
    public LengthFieldFrameDecoder(
        int offset,
        int fieldLength,
        bool littleEndian = false,
        int adjustment = 0,
        bool includesHeader = false,
        int stripBytes = 0,
        int? headerLength = null,
        int maxFrameLength = int.MaxValue
    )
    {
        if (fieldLength < 1 || fieldLength > 8)
            throw new ArgumentOutOfRangeException(nameof(fieldLength));
        if (offset < 0 || offset > int.MaxValue - fieldLength)
            throw new ArgumentOutOfRangeException(nameof(offset));
        _header = headerLength ?? offset + fieldLength;
        if (_header < offset + fieldLength)
            throw new ArgumentOutOfRangeException(nameof(headerLength));
        if (stripBytes < 0 || stripBytes > _header)
            throw new ArgumentOutOfRangeException(nameof(stripBytes));
        if (maxFrameLength < _header)
            throw new ArgumentOutOfRangeException(nameof(maxFrameLength));
        _maximum = maxFrameLength;
        _offset = offset;
        _width = fieldLength;
        _little = littleEndian;
        _delta = (long)adjustment + (includesHeader ? 0 : _header);
        _strip = stripBytes;
    }
    #endregion

    #region Override IFrameDecoder
    /// <inheritdoc />
    public bool TryDecode(ArraySegment<byte> buffer, out int consumed, out ArraySegment<byte> frame)
    {
        consumed = 0;
        frame = default;
        if (buffer.Count < _offset + _width)
            return false;
        ulong value = 0;
        for (int i = 0; i < _width; i++)
            value =
                (value << 8)
                | buffer.Array![buffer.Offset + _offset + (_little ? _width - i - 1 : i)];
        if (
            value > uint.MaxValue
            || (long)value + _delta < _header
            || (long)value + _delta > _maximum
        )
            throw new FormatException("报文长度越界。");
        int size = (int)((long)value + _delta);
        if (buffer.Count < size)
            return false;
        consumed = size;
        frame = new ArraySegment<byte>(buffer.Array!, buffer.Offset + _strip, size - _strip);
        return true;
    }
    #endregion
}
