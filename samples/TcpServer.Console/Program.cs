using System;
using System.Net;
using System.Threading.Tasks;
using Communication.Sockets;

using var server = new TcpSocketServer(
    new TcpServerOptions(
        new IPEndPoint(IPAddress.Loopback, 9000),
        decoderFactory: () => new DelimiterFrameDecoder(new byte[] { 10 })
    )
);
server.SessionOpened += (_, e) => Console.WriteLine($"上线 {e.Session.Info.Id}");
server.SessionClosed += (_, e) => Console.WriteLine($"下线 {e.Session.Info.Id}");
server.Diagnostic += (_, e) => Console.Error.WriteLine(e.Error.Message);
server.DataReceived += (sender, e) => _ = ReplyAsync(e);
try
{
    await server.StartAsync();
    Console.WriteLine("127.0.0.1:9000 输入广播内容，空行停止");
    while (Console.ReadLine() is { Length: > 0 } text)
    {
        var results = await server.BroadcastAsync(Payload.Encode("NOTICE " + text + "\n"));
        foreach (var pair in results)
            Console.WriteLine($"{pair.Key} {pair.Value.Status}");
    }
}
finally
{
    await server.StopAsync();
}

// 同步进入会话队列，异步观察发送结果，避免阻塞读取循环。
async Task ReplyAsync(DataReceivedEventArgs frame)
{
    try
    {
        var sent = await server.SendAsync(
            frame.SessionId!.Value,
            Payload.Encode("ACK " + frame.GetText() + "\n")
        );
        if (sent.Status != SendStatus.Sent)
            Console.Error.WriteLine(sent.Status);
    }
    catch (Exception ex)
    {
        Console.Error.WriteLine(ex.Message);
    }
}
