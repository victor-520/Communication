using System;
using System.Collections.Generic;

namespace Communication.Sockets;

/// <summary>
/// 单次连接的有界接收队列，关闭时清空
/// </summary>
public sealed class ReceiveQueue
{
    #region Field
    /// <summary>
    /// 按到达顺序存储的不可变事件
    /// </summary>
    private readonly Queue<DataReceivedEventArgs> _items = new();

    /// <summary>
    /// 容量及溢出策略
    /// </summary>
    private readonly MessageOptions _options;

    /// <summary>
    /// 会话及所属服务端统计
    /// </summary>
    private readonly Traffic _traffic;

    /// <summary>
    /// 队列载荷的字节总数
    /// </summary>
    private int _bytes;

    /// <summary>
    /// 停止后拒绝迟到投递
    /// </summary>
    private bool _closed;
    #endregion

    #region Prop
    /// <summary>
    /// 当前可读取的消息数
    /// </summary>
    public int Count
    {
        get
        {
            lock (_items)
                return _items.Count;
        }
    }
    #endregion

    #region Ctor
    /// <summary>
    /// 按连接创建空队列
    /// </summary>
    /// <param name="options">消息策略</param>
    /// <param name="traffic">本次流量计数器</param>
    internal ReceiveQueue(MessageOptions options, Traffic traffic)
    {
        _options = options;
        _traffic = traffic;
    }
    #endregion

    #region 顺序消费
    /// <summary>
    /// 取出最早一帧
    /// </summary>
    /// <param name="message">空队列返回空引用</param>
    /// <returns>是否读到数据</returns>
    public bool TryRead(out DataReceivedEventArgs? message)
    {
        lock (_items)
        {
            if (_items.Count == 0)
            {
                message = null;
                return false;
            }
            message = _items.Dequeue();
            _bytes -= message.Length;
            _traffic.ReceiveQueueLength(-1);
            return true;
        }
    }

    /// <summary>
    /// 释放所有尚未读取的帧
    /// </summary>
    public void Clear()
    {
        lock (_items)
        {
            _traffic.ReceiveQueueLength(-_items.Count);
            _bytes = 0;
            _items.Clear();
        }
    }

    /// <summary>
    /// 停止写入并释放旧会话数据
    /// </summary>
    internal void Close()
    {
        lock (_items)
        {
            _closed = true;
            Clear();
        }
    }

    /// <summary>
    /// 按容量策略投递，不阻塞网络等待消费者
    /// </summary>
    /// <param name="message">当前完整消息</param>
    internal void Publish(DataReceivedEventArgs message)
    {
        if (_options.ReceiveCapacity == 0)
            return;
        lock (_items)
        {
            if (_closed)
                return;
            while (
                _items.Count >= _options.ReceiveCapacity
                || message.Length > _options.ReceiveBytes - _bytes
            )
            {
                _traffic.DroppedMessages();
                if (!_options.DropOldest || message.Length > _options.ReceiveBytes)
                    return;
                TryRead(out _);
            }
            _items.Enqueue(message);
            _bytes += message.Length;
            _traffic.ReceiveQueueLength();
        }
    }
    #endregion
}
