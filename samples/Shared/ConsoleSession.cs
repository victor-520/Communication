using System;
using System.Collections.Generic;
using System.Net;
using System.Text;
using System.Threading.Tasks;
using Communication.Sockets;

namespace SocketSamples;

/// <summary>
/// 将通信回调与桌面显示隔离，连接命令由窗口线程发起
/// </summary>
internal sealed class ConsoleSession
{
    #region Field
    /// <summary>
    /// 只保留最近的显示行，通信事件不等待界面调度
    /// </summary>
    private readonly Queue<string> _lines = new();

    /// <summary>
    /// 当前窗口独占的客户端
    /// </summary>
    private TcpSocketClient? _client;

    /// <summary>
    /// 两次刷新之间被覆盖的显示条数
    /// </summary>
    private int _lost;

    /// <summary>
    /// 发送时是否按行补齐结束符
    /// </summary>
    private bool _line;
    #endregion

    #region Prop
    /// <summary>
    /// 当前通信状态
    /// </summary>
    internal string Status =>
        _client?.State switch
        {
            ConnectionState.Connected => "已连接",
            ConnectionState.Connecting => "连接中",
            ConnectionState.Reconnecting => "重连中",
            ConnectionState.Faulted => "故障，请断开",
            ConnectionState.Disposed => "关闭中",
            _ => "未连接",
        };
    #endregion

    #region 窗口命令
    /// <summary>
    /// 按窗口参数创建连接，保留断开命令中断重试的能力
    /// </summary>
    /// <param name="ip">目标 IP</param>
    /// <param name="port">目标端口</param>
    /// <param name="retry">断线后是否重试</param>
    /// <param name="line">是否按 LF 分帧</param>
    /// <returns>本次建连完成任务</returns>
    internal async Task ConnectAsync(string ip, string port, bool retry, bool line)
    {
        if (_client != null)
            throw new InvalidOperationException("请先断开当前连接");
        var client = new TcpSocketClient(
            new TcpClientOptions(
                new IPEndPoint(IPAddress.Parse(ip), int.Parse(port)),
                reconnect: new ReconnectOptions(retry ? 5 : 0) { RetryInitial = retry },
                decoderFactory: line ? () => new DelimiterFrameDecoder(new byte[] { 10 }) : null
            )
        );
        _client = client;
        _line = line;
        client.Diagnostic += (_, e) => Log(e.Error.Message);
        client.StateChanged += (_, e) => Log($"{e.Previous} → {e.Current}");
        client.DataReceived += (_, e) =>
            Log(
                e.Length > 2048
                    ? $"RX {e.Length} B（省略）"
                    : $"RX {e.GetText()}  [{Payload.ToHex(e.Data)}]"
            );
        try
        {
            await client.ConnectAsync();
        }
        catch
        {
            if (ReferenceEquals(_client, client))
                await StopAsync();
            throw;
        }
    }

    /// <summary>
    /// 结束当前连接和重连调度
    /// </summary>
    /// <returns>后台任务退出的等待任务</returns>
    internal async Task StopAsync()
    {
        var client = _client;
        if (client == null)
            return;
        client.Dispose();
        await client.StopAsync();
        if (ReferenceEquals(_client, client))
            _client = null;
    }

    /// <summary>
    /// 按当前分帧设置提交文本或十六进制字节
    /// </summary>
    /// <param name="value">发送框内容</param>
    /// <param name="hex">按十六进制解析输入</param>
    /// <returns>写入结果记录完成任务</returns>
    internal async Task SendAsync(string value, bool hex)
    {
        var client = _client ?? throw new InvalidOperationException("请先连接");
        var data = hex ? Payload.Hex(value) : Payload.Encode(value);
        if (_line && (data.Length == 0 || data[data.Length - 1] != 10))
        {
            Array.Resize(ref data, data.Length + 1);
            data[data.Length - 1] = 10;
        }
        var result = await client.SendAsync(data);
        Log($"TX {result.Status} · {result.BytesSent} B");
    }
    #endregion

    #region 显示缓冲
    /// <summary>
    /// 记录截断后的日志并限制积压
    /// </summary>
    /// <param name="line">待显示内容</param>
    internal void Log(string line)
    {
        lock (_lines)
        {
            if (_lines.Count == 256)
            {
                _lines.Dequeue();
                _lost++;
            }
            _lines.Enqueue(line.Length > 512 ? line.Substring(0, 512) + "…" : line);
        }
    }

    /// <summary>
    /// 每次刷新最多取出六十四条
    /// </summary>
    /// <returns>可直接追加到显示区的文本</returns>
    internal string Drain()
    {
        lock (_lines)
        {
            if (_lines.Count == 0)
                return string.Empty;
            var text = new StringBuilder();
            if (_lost > 0)
                text.AppendLine($"显示已跳过 {_lost} 条");
            _lost = 0;
            for (int i = 0; i < 64 && _lines.Count > 0; i++)
                text.AppendLine(_lines.Dequeue());
            return text.ToString();
        }
    }

    /// <summary>
    /// 丢弃尚未显示的记录
    /// </summary>
    internal void Clear()
    {
        lock (_lines)
        {
            _lines.Clear();
            _lost = 0;
        }
    }
    #endregion
}
