package com.liveflow.core.room.ticket.persistence;

import com.liveflow.core.room.ticket.exception.RoomTicketStorageException;
import com.liveflow.core.room.ticket.model.RoomTicket;
import com.liveflow.core.room.ticket.model.RoomTicketBinding;
import java.time.Duration;
import java.util.Optional;

/**
 * 房间 Ticket 仓储。
 *
 * <p>Ticket 的签发和消费可能发生在不同应用实例，
 * 因此实现类需要使用所有实例都能访问的共享存储。
 *
 * <p>仓储只负责保存和消费 Ticket 绑定信息；
 * Ticket 的生成、Session 复查和房间校验由业务服务负责。
 */
public interface RoomTicketRepository {
    /**
     * 保存 Ticket 对应的绑定信息，并设置有效期。
     *
     * <p>如果同一个 Ticket 已存在，不能覆盖原有绑定。
     *
     * @param ticket 签发的 Ticket；客户端后续使用其原文进行认证
     * @param binding Ticket 对应的用户、登录会话和房间
     * @param lifetime Ticket 的有效期，必须大于 0
     * @return 保存成功时返回 {@code true}；
     *         Ticket 已存在、没有写入时返回 {@code false}
     * @throws RoomTicketStorageException 存储不可用或无法确认写入结果
     */
    boolean save(
            RoomTicket ticket,
            RoomTicketBinding binding,
            Duration lifetime
    );

    /**
     * 原子读取并删除 Ticket 对应的绑定信息。
     *
     * <p>读取和删除必须是一个原子操作：
     * 多个实例同时消费同一张 Ticket 时，最多只有一个实例能获取绑定。
     *
     * <p>绑定取出后，即使业务服务后续的 Session 或房间校验失败，
     * 这张 Ticket 也不能再次使用。
     *
     * @param ticket 客户端提交并完成格式校验的 Ticket
     * @return 找到绑定时返回绑定；
     *         Ticket 不存在、已过期或已消费时返回空
     * @throws RoomTicketStorageException 存储不可用、操作结果无法确认或记录损坏
     */
    Optional<RoomTicketBinding> consume(RoomTicket ticket);
}
