using System;
using System.Net;
using System.Threading.Tasks;
using Communication.Sockets;

using var receiver = new UdpEndpoint(new UdpOptions(new IPEndPoint(IPAddress.Loopback, 0)));
using var sender = new UdpEndpoint(new UdpOptions(new IPEndPoint(IPAddress.Loopback, 0)));
var received = new TaskCompletionSource<DataReceivedEventArgs>(
    TaskCreationOptions.RunContinuationsAsynchronously
);
receiver.DataReceived += (_, e) => received.TrySetResult(e);
try
{
    await receiver.StartAsync();
    await sender.StartAsync();
    var sent = await sender.SendHexAsync("00 41 FF", receiver.LocalEndPoint);
    if (sent.Status != SendStatus.Sent)
        throw new InvalidOperationException(sent.Status.ToString());
    var packet = await received.Task.WaitAsync(TimeSpan.FromSeconds(3));
    var hex = Payload.ToHex(packet.Data);
    if (hex != "00 41 FF" || !packet.RemoteEndPoint.Equals(sender.LocalEndPoint))
        throw new InvalidOperationException(hex);
    Console.WriteLine($"{packet.RemoteEndPoint} → {hex}");
}
finally
{
    await Task.WhenAll(sender.StopAsync(), receiver.StopAsync());
}
