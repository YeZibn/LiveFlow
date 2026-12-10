package com.liveflow.core.room.ticket.persistence;

import com.liveflow.core.room.ticket.exception.RoomTicketStorageException;
import com.liveflow.core.room.ticket.model.RoomTicketBinding;
import java.time.Duration;

/**
 * 房间 Ticket 共享存储接口。
 * 签发和兑换可能发生在不同实例，因此绑定信息需要由多个实例共享。
 */
public interface RoomTicketRepository {
    /**
     * 保存 Ticket 摘要与绑定信息并设置有效期；摘要已存在时不得覆盖。
     * @param ticketHash Ticket 原文的 SHA-256 摘要
     * @param binding 对应的账号、会话与房间
     * @param ttl 从存储写入时开始计算的有效期
     * @return 写入成功为 true，摘要已存在、未写入为 false
     * @throws RoomTicketStorageException 存储不可用或无法确认写入结果
     */
    boolean save(String ticketHash, RoomTicketBinding binding, Duration ttl);

    /**
     * 原子读取并删除 Ticket 绑定信息，多实例并发兑换时最多一个调用获得记录。
     * 成功取出后，即使后续 Session 或房间校验失败，该 Ticket 也已消费。
     * @param ticketHash Ticket 原文的 SHA-256 摘要
     * @return 绑定信息；不存在、已过期或已消费时返回 null
     * @throws RoomTicketStorageException 存储故障、结果无法确认或记录损坏
     */
    RoomTicketBinding consume(String ticketHash);
}
