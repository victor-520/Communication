using System;
using System.Collections.Generic;
using System.Threading;

namespace Communication.Sockets;

/// <summary>
/// 单连接串行分发数据事件，关闭时只撤销等待项，不等待用户代码
/// </summary>
internal sealed class DataEventDispatcher
{
    #region Field
    /// <summary>
    /// 跨连接和重连代次共用额度，阻塞中的旧回调也占用名额
    /// </summary>
    private static readonly SemaphoreSlim Slots = new(256, 256);

    /// <summary>
    /// 等待中的不可变帧，同时作为队列状态锁
    /// </summary>
    private readonly Queue<DataReceivedEventArgs> _items = new();

    /// <summary>
    /// 本连接的容量和溢出策略
    /// </summary>
    private readonly DataEventOptions _options;

    /// <summary>
    /// 本连接所属的统计入口
    /// </summary>
    private readonly Traffic _traffic;

    /// <summary>
    /// 等待中的载荷总字节数
    /// </summary>
    private int _bytes;

    /// <summary>
    /// 首次投递时绑定的连接专属通知入口
    /// </summary>
    private Action<DataReceivedEventArgs>? _dispatch;
    #endregion

    #region Prop
    private volatile bool _closed;

    /// <summary>
    /// 是否应停止进入后续订阅者
    /// </summary>
    internal bool Closed => _closed;
    #endregion

    #region Ctor
    /// <summary>
    /// 创建尚未启动线程的连接队列
    /// </summary>
    /// <param name="options">事件容量策略</param>
    /// <param name="traffic">会话统计</param>
    internal DataEventDispatcher(DataEventOptions options, Traffic traffic)
    {
        _options = options;
        _traffic = traffic;
    }
    #endregion

    #region 数据通知
    /// <summary>
    /// 复用分发线程，读取方不等待队列腾出空间
    /// </summary>
    /// <param name="frame">与收件箱共享的帧快照</param>
    /// <param name="dispatch">本连接固定的通知入口</param>
    internal void Post(DataReceivedEventArgs frame, Action<DataReceivedEventArgs> dispatch)
    {
        lock (_items)
        {
            if (_closed)
                return;
            if (_items.Count >= _options.Capacity || frame.Length > _options.MaxBytes - _bytes)
            {
                _traffic.DataEvents(rejected: 1);
                if (_options.RejectNewest)
                    return;
                throw new CommunicationException(
                    CommunicationError.DataEventCapacity,
                    "TCP 数据事件超过条数或字节上限。"
                );
            }
            if (_dispatch == null)
                Start(dispatch);
            _items.Enqueue(frame);
            _bytes += frame.Length;
            _traffic.DataEvents(pending: 1);
            if (_items.Count == 1)
                Monitor.Pulse(_items);
        }
    }

    /// <summary>
    /// 仅首次入队时申请专用线程，避免阻塞线程池中的网络延续
    /// </summary>
    /// <param name="dispatch">本连接通知入口</param>
    private void Start(Action<DataReceivedEventArgs> dispatch)
    {
        if (!Slots.Wait(0))
        {
            _traffic.DataEvents(rejected: 1);
            throw new CommunicationException(
                CommunicationError.DataEventCapacity,
                "TCP 数据事件分发线程已达上限。"
            );
        }
        _dispatch = dispatch;
        _traffic.DataEvents(workers: 1);
        try
        {
            new Thread(Drain) { IsBackground = true, Name = "TCP DataReceived" }.Start();
        }
        catch (Exception ex)
        {
            _dispatch = null;
            Slots.Release();
            _traffic.DataEvents(workers: -1, rejected: 1);
            throw new CommunicationException(
                CommunicationError.DataEventCapacity,
                "无法启动 TCP 数据事件分发。",
                ex
            );
        }
    }

    /// <summary>
    /// 逐帧出队后在锁外执行通知，退出时归还线程额度
    /// </summary>
    private void Drain()
    {
        try
        {
            while (true)
            {
                DataReceivedEventArgs frame;
                lock (_items)
                {
                    while (!_closed && _items.Count == 0)
                        Monitor.Wait(_items);
                    if (_closed)
                        return;
                    frame = _items.Dequeue();
                    _bytes -= frame.Length;
                    _traffic.DataEvents(pending: -1);
                }
                _dispatch!(frame);
            }
        }
        finally
        {
            _dispatch = null;
            Slots.Release();
            _traffic.DataEvents(workers: -1);
        }
    }

    /// <summary>
    /// 拒绝后续投递，清空旧连接待通知帧并唤醒空闲线程
    /// </summary>
    internal void Close()
    {
        lock (_items)
        {
            _closed = true;
            _traffic.DataEvents(pending: -_items.Count, discarded: _items.Count);
            _items.Clear();
            _bytes = 0;
            Monitor.Pulse(_items);
        }
    }
    #endregion
}
