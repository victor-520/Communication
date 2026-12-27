using System;
using System.Drawing;
using System.Threading.Tasks;
using System.Windows.Forms;

namespace SocketSamples;

/// <summary>
/// 在桌面框架消息循环中演示独立客户端
/// </summary>
internal static class Program
{
    #region 桌面启动
    /// <summary>
    /// 创建可缩放布局，绑定通信命令并分批刷新日志
    /// </summary>
    [STAThread]
    private static void Main()
    {
        Application.EnableVisualStyles();
        Application.SetCompatibleTextRenderingDefault(false);
        using var form = new Form
        {
            Text = "TCP 通信台 · .NET Framework 4.7.2",
            AutoScaleMode = AutoScaleMode.Dpi,
            StartPosition = FormStartPosition.CenterScreen,
            ClientSize = new Size(920, 520),
            MinimumSize = new Size(590, 400),
            Padding = new Padding(14),
            BackColor = Color.FromArgb(242, 245, 248),
        };
        using var font = new Font("Microsoft YaHei UI", 10);
        form.Font = font;
        var grid = new TableLayoutPanel
        {
            Dock = DockStyle.Fill,
            RowCount = 3,
            ColumnCount = 1,
        };
        grid.ColumnStyles.Add(new ColumnStyle(SizeType.Percent, 100));
        grid.RowStyles.Add(new RowStyle(SizeType.AutoSize));
        grid.RowStyles.Add(new RowStyle(SizeType.Percent, 100));
        grid.RowStyles.Add(new RowStyle(SizeType.AutoSize));
        var bar = new FlowLayoutPanel
        {
            Dock = DockStyle.Fill,
            AutoSize = true,
            Padding = new Padding(0, 6, 0, 6),
        };
        var ip = new TextBox { Text = "127.0.0.1", Width = 145 };
        var port = new TextBox { Text = "9000", Width = 70 };
        var retry = new CheckBox
        {
            Text = "自动重连",
            Checked = true,
            AutoSize = true,
        };
        var line = new CheckBox
        {
            Text = "LF 分帧并补尾",
            Checked = true,
            AutoSize = true,
        };
        var status = new Label { AutoSize = true, ForeColor = Color.Teal };
        var output = new TextBox
        {
            Multiline = true,
            ReadOnly = true,
            ScrollBars = ScrollBars.Both,
            WordWrap = false,
            Dock = DockStyle.Fill,
            MaxLength = 65536,
            BackColor = Color.FromArgb(18, 41, 57),
            ForeColor = Color.White,
        };
        var bottom = new TableLayoutPanel
        {
            Dock = DockStyle.Fill,
            AutoSize = true,
            ColumnCount = 4,
            RowCount = 1,
        };
        bottom.ColumnStyles.Add(new ColumnStyle(SizeType.Percent, 100));
        for (int i = 0; i < 3; i++)
            bottom.ColumnStyles.Add(new ColumnStyle(SizeType.AutoSize));
        var input = new TextBox
        {
            Text = "Hello",
            Dock = DockStyle.Fill,
            MaxLength = 8192,
        };
        var session = new ConsoleSession();
        Button Command(string title, Func<Task> execute)
        {
            var button = new Button
            {
                Text = title,
                AutoSize = true,
                BackColor = Color.FromArgb(20, 88, 121),
                ForeColor = Color.White,
                FlatStyle = FlatStyle.Flat,
            };
            button.Click += async (_, _) =>
            {
                try
                {
                    await execute();
                }
                catch (Exception ex)
                {
                    session.Log(ex.Message);
                }
            };
            return button;
        }
        bar.Controls.AddRange(
            new Control[]
            {
                new Label { Text = "IP", AutoSize = true },
                ip,
                new Label { Text = "端口", AutoSize = true },
                port,
                retry,
                line,
                Command(
                    "连接",
                    () => session.ConnectAsync(ip.Text, port.Text, retry.Checked, line.Checked)
                ),
                Command("断开", session.StopAsync),
                status,
            }
        );
        bottom.Controls.AddRange(
            new Control[]
            {
                input,
                Command("发送文本", () => session.SendAsync(input.Text, false)),
                Command("发送 HEX", () => session.SendAsync(input.Text, true)),
                Command(
                    "清空",
                    () =>
                    {
                        session.Clear();
                        output.Clear();
                        return Task.CompletedTask;
                    }
                ),
            }
        );
        grid.Controls.Add(bar, 0, 0);
        grid.Controls.Add(output, 0, 1);
        grid.Controls.Add(bottom, 0, 2);
        form.Controls.Add(grid);
        using var timer = new Timer { Interval = 100 };
        timer.Tick += (_, _) =>
        {
            status.Text = session.Status;
            var block = session.Drain();
            if (block.Length == 0)
                return;
            if (output.TextLength + block.Length > 65536)
                output.Clear();
            output.AppendText(block);
        };
        timer.Start();
        bool closing = false,
            done = false;
        form.FormClosing += async (_, e) =>
        {
            if (done)
                return;
            e.Cancel = true;
            if (closing)
                return;
            closing = true;
            form.Enabled = false;
            timer.Stop();
            await Task.Yield();
            try
            {
                await session.StopAsync();
            }
            finally
            {
                done = true;
                form.Close();
            }
        };
        Application.Run(form);
    }
    #endregion
}
