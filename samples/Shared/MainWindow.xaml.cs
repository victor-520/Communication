using System;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Threading;

namespace SocketSamples;

/// <summary>
/// 使用窗口调度器定时消费通信日志
/// </summary>
public partial class MainWindow : Window
{
    #region Ctor
    /// <summary>
    /// 初始化窗口命令和限频刷新
    /// </summary>
    public MainWindow()
    {
        InitializeComponent();
        var session = new ConsoleSession();
        var timer = new DispatcherTimer { Interval = TimeSpan.FromMilliseconds(100) };
        timer.Tick += (_, _) =>
        {
            Status.Text = session.Status;
            var block = session.Drain();
            if (block.Length == 0)
                return;
            if (Output.Text.Length + block.Length > 65536)
                Output.Clear();
            Output.AppendText(block);
            Output.ScrollToEnd();
        };
        timer.Start();
        Connect.Click += async (_, _) =>
            await Run(() =>
                session.ConnectAsync(
                    Ip.Text,
                    Port.Text,
                    Retry.IsChecked == true,
                    Line.IsChecked == true
                )
            );
        Stop.Click += async (_, _) => await Run(session.StopAsync);
        TextSend.Click += async (_, _) => await Run(() => session.SendAsync(Input.Text, false));
        HexSend.Click += async (_, _) => await Run(() => session.SendAsync(Input.Text, true));
        Clear.Click += (_, _) =>
        {
            session.Clear();
            Output.Clear();
        };
        bool closing = false,
            done = false;
        Closing += async (_, e) =>
        {
            if (done)
                return;
            e.Cancel = true;
            if (closing)
                return;
            closing = true;
            timer.Stop();
            IsEnabled = false;
            await Task.Yield();
            await Run(session.StopAsync);
            done = true;
            Close();
        };
        async Task Run(Func<Task> action)
        {
            try
            {
                await action();
            }
            catch (Exception ex)
            {
                session.Log(ex.Message);
            }
        }
    }
    #endregion

    #region 桌面启动
    /// <summary>
    /// 在独立 STA 线程启动 WPF 消息循环
    /// </summary>
    [STAThread]
    public static void Main() => new Application().Run(new MainWindow());
    #endregion
}
