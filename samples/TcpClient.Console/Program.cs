using System;
using System.Net;
using System.Threading.Tasks;
using Communication.Sockets;

using var client = new TcpSocketClient(
    new TcpClientOptions(
        new IPEndPoint(IPAddress.Loopback, 9000),
        reconnect: new ReconnectOptions(5, TimeSpan.FromSeconds(1)) { RetryInitial = true },
        decoderFactory: () => new DelimiterFrameDecoder(new byte[] { 10 })
    )
);
client.StateChanged += (_, e) =>
    Console.WriteLine(e.Current == ConnectionState.Connected ? "已连接" : e.Current.ToString());
client.Diagnostic += (_, e) => Console.Error.WriteLine(e.Error.Message);
client.DataReceived += (_, e) => Console.WriteLine($"上报 {e.GetText()}");
try
{
    await client.ConnectAsync();
    Console.WriteLine("输入请求，空行退出。可重启服务端观察重连。");
    while (Console.ReadLine() is { Length: > 0 } line)
    {
        try
        {
            var response = await client.RequestAsync(
                Payload.Encode(line + "\n"),
                e => e.GetText() == "ACK " + line,
                TimeSpan.FromSeconds(3)
            );
            Console.WriteLine(response.GetText());
        }
        catch (Exception e)
        {
            Console.Error.WriteLine(e.Message);
            Environment.ExitCode = 1;
        }
    }
}
catch (Exception e)
{
    Console.Error.WriteLine(e.Message);
    Environment.ExitCode = 1;
}
finally
{
    await client.DisconnectAsync();
}
