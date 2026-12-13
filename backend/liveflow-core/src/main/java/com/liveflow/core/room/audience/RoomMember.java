package com.liveflow.core.room.audience;

import com.liveflow.core.room.ticket.model.RoomTicketBinding;

/**
 * 本地房间中的一条观众连接。同一用户打开多个窗口时，每个连接独立登记。
 *
 * <p>连接管理器和房间成员表引用同一个对象。房间负责决定何时分发，
 * 连接负责检查认证状态、管理队列和写入网络。持有房间锁时调用的成员方法
 * 不能反向等待房间锁或执行网络操作。
 */
public interface RoomMember {

    /** @return 本次连接的唯一标识，用于离房时精确移除同一用户的某个连接 */
    String connectionId();

    /** @return 连接仍在鉴权期限内且尚未登记时返回 true，供旧房间退出后判断能否重试 */
    boolean canJoin();

    /**
     * 在房间锁内尝试绑定身份。绑定后仍须等待频道确认和认证响应写出。
     *
     * @param binding 兑换一次性 Ticket 得到的身份及目标房间
     * @return 登记成功返回 true，超时、关闭或状态已变化时返回 false
     */
    boolean tryJoin(RoomTicketBinding binding);

    /** @return 连接是否已经开始关闭，等待频道确认时据此决定是否退出 */
    boolean isClosed();

    /**
     * 将一条广播交给当前连接的待发队列，不等待网络发送完成。
     *
     * @param payload 已编码的单条弹幕
     * @return 入队成功返回 true，认证响应尚未写出或队列已关闭时返回 false
     */
    boolean offerMessage(String payload);

    /** 订阅失效时停止接收新消息并唤醒发送线程，由连接自身完成离房和关闭。 */
    void stopSending();
}
