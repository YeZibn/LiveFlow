package com.liveflow.core.room.ticket.service;

import com.liveflow.core.auth.session.model.LoginSession;
import com.liveflow.core.auth.session.service.SessionService;
import com.liveflow.core.room.ticket.exception.RoomTicketFailure;
import com.liveflow.core.room.ticket.exception.RoomTicketStorageException;
import com.liveflow.core.room.ticket.model.RoomTicket;
import com.liveflow.core.room.ticket.model.RoomTicketBinding;
import com.liveflow.core.room.ticket.persistence.RoomTicketRepository;
import com.liveflow.core.room.service.RoomService;

import java.time.Duration;
import java.util.Objects;
import java.util.UUID;

import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;

/**
 * 房间 Ticket 业务服务。
 *
 * <p>负责为已登录用户签发房间 Ticket，
 * 以及在 WebSocket 连接时消费 Ticket 并复查连接资格。
 *
 * <p>Ticket 是一次性凭证。兑换时先原子消费 Ticket，
 * 再检查它绑定的登录会话和房间是否仍然有效。
 */
@Service
@Profile("mysql & redis")
public class RoomTicketService {

    /**
     * Ticket 的有效期。
     *
     * <p>有效期由 Redis 从保存成功时开始计算。
     */
    private static final Duration TICKET_LIFETIME = Duration.ofSeconds(30);

    /**
     * 签发 Ticket 时允许尝试生成的最大次数。
     *
     * <p>只有仓储明确返回 Ticket 已存在时才重新生成；
     * 存储异常或写入结果无法确认时不进行重试。
     */
    private static final int MAX_ISSUE_ATTEMPTS = 2;

    /** 保存和一次性消费 Ticket 绑定信息。 */
    private final RoomTicketRepository roomTicketRepository;

    /** 检查目标房间是否存在。 */
    private final RoomService roomService;

    /** 检查 Ticket 绑定的登录会话是否仍然有效。 */
    private final SessionService sessionService;

    /**
     * 创建房间 Ticket 服务。
     *
     * @param roomTicketRepository Ticket 仓储
     * @param roomService 房间服务
     * @param sessionService 登录会话服务
     */
    public RoomTicketService(
            RoomTicketRepository roomTicketRepository,
            RoomService roomService,
            SessionService sessionService
    ) {
        this.roomTicketRepository = Objects.requireNonNull(
                roomTicketRepository,
                "Ticket 仓储不能为空"
        );
        this.roomService = Objects.requireNonNull(
                roomService,
                "房间服务不能为空"
        );
        this.sessionService = Objects.requireNonNull(
                sessionService,
                "登录会话服务不能为空"
        );
    }

    /**
     * 为已通过 HTTP 鉴权的登录会话签发房间 Ticket。
     *
     * <p>用户和会话信息必须来自服务端已经核验的登录会话，
     * 不能使用客户端自行提交的用户 ID 或 Session ID。
     *
     * <p>签发时先检查房间是否存在，再生成随机 Ticket，
     * 并将 Ticket 对应的绑定信息保存到共享存储。
     * 只有仓储确认保存成功后，才将 Ticket 返回给调用方。
     *
     * @param session 已通过服务端认证的登录会话
     * @param roomId 用户希望进入的房间 ID
     * @return Ticket 原文对象及其有效期
     * @throws NullPointerException session 或 roomId 为空
     * @throws RoomTicketFailure 房间不存在，或多次生成的 Ticket 均已存在
     * @throws RoomTicketStorageException Ticket 存储不可用或写入结果无法确认
     */
    public IssuedRoomTicket issue(LoginSession session, UUID roomId) {
        Objects.requireNonNull(session, "登录会话不能为空");
        Objects.requireNonNull(roomId, "房间 ID 不能为空");

        // 确定目标房间存在后再签发 Ticket。
        requireRoom(roomId);

        /*
         * 绑定信息由服务端已有的登录会话和已校验的房间 ID 组成，
         * 不由客户端直接指定用户或 Session。
         */
        RoomTicketBinding binding = new RoomTicketBinding(
                session.userId(),
                session.sessionId(),
                roomId
        );

        for (int attempt = 0; attempt < MAX_ISSUE_ATTEMPTS; attempt++) {
            RoomTicket ticket = RoomTicket.issue();

            /*
             * save 返回 false 表示 Ticket 对应的 Key 已存在，
             * 此时重新生成一张 Ticket。
             */
            boolean saved = roomTicketRepository.save(
                    ticket,
                    binding,
                    TICKET_LIFETIME
            );

            if (saved) {
                return new IssuedRoomTicket(
                        ticket,
                        TICKET_LIFETIME
                );
            }
        }

        throw new RoomTicketFailure(
                RoomTicketFailure.Code.TICKET_UNAVAILABLE
        );
    }

    /**
     * 消费客户端提交的 Ticket，并检查其绑定的连接资格。
     *
     * <p>处理顺序如下：
     * <ol>
     *     <li>检查 Ticket 字符串格式；</li>
     *     <li>原子读取并删除 Ticket 对应的绑定；</li>
     *     <li>检查绑定的 Session 是否仍是用户的当前有效会话；</li>
     *     <li>检查绑定的房间是否仍然存在。</li>
     * </ol>
     *
     * <p>Ticket 一旦从仓储取出，即使后续 Session 或房间校验失败，
     * 该 Ticket 也已经消费，不能再次使用。
     *
     * @param rawTicket 客户端提交的 Ticket 原文
     * @return 通过检查的服务端 Ticket 绑定信息
     * @throws RoomTicketFailure Ticket 格式无效、不存在、过期、
     *                           已消费或绑定的房间不存在
     * @throws RoomTicketStorageException Ticket 存储不可用或记录损坏
     * @throws com.liveflow.core.auth.session.exception.SessionFailure
     *         登录会话失效或会话存储不可用
     */
    public RoomTicketBinding redeem(String rawTicket) {
        RoomTicket ticket = parseTicket(rawTicket);

        /*
         * consume 必须原子读取并删除。
         * 同一张 Ticket 被多个实例并发兑换时，最多一个实例取得绑定。
         */
        RoomTicketBinding binding = roomTicketRepository.consume(ticket);
        if (binding == null) {
            throw new RoomTicketFailure(RoomTicketFailure.Code.TICKET_INVALID);
        }

        /*
         * userId 和 sessionId 来自服务端保存的绑定信息，
         * 而不是客户端在 WebSocket 首帧中自行提交的数据。
         */
        sessionService.requireCurrent(
                binding.userId(),
                binding.sessionId()
        );

        // Ticket 签发后房间可能发生变化，因此兑换时再次检查。
        requireRoom(binding.roomId());

        return binding;
    }

    /**
     * 将客户端提交的字符串解析为 Ticket 对象。
     *
     * <p>格式错误统一转换为 Ticket 无效的业务异常。
     * 异常信息不包含客户端提交的 Ticket 原文。
     *
     * @param rawTicket 客户端提交的 Ticket 原文
     * @return 格式合法的 Ticket 对象
     * @throws RoomTicketFailure Ticket 格式无效
     */
    private RoomTicket parseTicket(String rawTicket) {
        try {
            return RoomTicket.parse(rawTicket);
        } catch (IllegalArgumentException failure) {
            throw new RoomTicketFailure(
                    RoomTicketFailure.Code.TICKET_INVALID
            );
        }
    }

    /**
     * 检查目标房间是否存在。
     *
     * <p>房间查询发生存储故障时，异常由房间服务继续向上抛出；
     * 不能将存储故障误认为房间不存在。
     *
     * @param roomId 目标房间 ID
     * @throws RoomTicketFailure 房间不存在
     */
    private void requireRoom(UUID roomId) {
        if (roomService.findByRoomId(roomId) == null) {
            throw new RoomTicketFailure(
                    RoomTicketFailure.Code.ROOM_NOT_FOUND
            );
        }
    }

    /**
     * Ticket 签发结果。
     *
     * <p>该对象只在服务端返回给调用方，
     * Controller 使用它构造包含 Ticket 原文和有效期的 HTTP 响应。
     *
     * @param ticket 新签发的 Ticket
     * @param lifetime Ticket 的有效期
     */
    public record IssuedRoomTicket(
            RoomTicket ticket,
            Duration lifetime
    ) {
        /**
         * 校验签发结果的必要字段。
         *
         * @param ticket 新签发的 Ticket
         * @param lifetime Ticket 的有效期
         */
        public IssuedRoomTicket {
            Objects.requireNonNull(ticket, "Ticket 不能为空");
            Objects.requireNonNull(lifetime, "Ticket 有效期不能为空");
        }

        /**
         * 返回不包含 Ticket 原文的字符串。
         *
         * @return 用于日志或调试的安全字符串
         */
        @Override
        public String toString() {
            return "IssuedRoomTicket[lifetime=" + lifetime + "]";
        }
    }
}
