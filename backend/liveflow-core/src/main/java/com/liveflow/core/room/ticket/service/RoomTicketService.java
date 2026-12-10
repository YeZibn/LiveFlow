package com.liveflow.core.room.ticket.service;

import com.liveflow.core.auth.session.model.LoginSession;
import com.liveflow.core.auth.session.service.SessionService;
import com.liveflow.core.room.model.Room;
import com.liveflow.core.room.service.RoomService;
import com.liveflow.core.room.ticket.exception.RoomTicketFailure;
import com.liveflow.core.room.ticket.model.RoomTicketBinding;
import com.liveflow.core.room.ticket.persistence.RoomTicketRepository;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.Base64;
import java.util.HexFormat;
import java.util.Objects;
import java.util.UUID;
import java.util.regex.Pattern;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;

/** 签发一次性房间 Ticket，兑换时复查它绑定的会话和房间。 */
@Service
@Profile("mysql & redis")
public class RoomTicketService {
    /** Redis 从写入时开始计算票据的 30 秒有效期。 */
    private static final Duration TICKET_TTL = Duration.ofSeconds(30);
    /** 摘要已经存在时最多重新生成一次。 */
    private static final int MAX_ISSUE_ATTEMPTS = 2;
    /** 32 字节无填充 Base64URL 的规范编码，末位仅允许未使用位为零的字符。 */
    private static final Pattern TICKET_FORMAT = Pattern.compile("[A-Za-z0-9_-]{42}[AEIMQUYcgkosw048]");
    private final SecureRandom random = new SecureRandom();
    private final RoomTicketRepository roomTicketRepository;
    private final RoomService roomService;
    private final SessionService sessionService;

    /** @param roomTicketRepository 票据仓储 @param roomService 房间查询服务 @param sessionService 登录会话服务 */
    public RoomTicketService(RoomTicketRepository roomTicketRepository, RoomService roomService, SessionService sessionService) {
        this.roomTicketRepository = Objects.requireNonNull(roomTicketRepository, "Ticket 仓储不能为空");
        this.roomService = Objects.requireNonNull(roomService, "房间服务不能为空");
        this.sessionService = Objects.requireNonNull(sessionService, "会话服务不能为空");
    }

    /**
     * 为已通过 HTTP 认证的会话签发一次性票据。
     * authenticatedSession 必须由可信服务端认证上下文提供，不能由客户端自行构造。
     * @param authenticatedSession 当前请求已经核验的登录会话
     * @param roomId 目标房间 UUID
     * @return Ticket 原文及从存储写入时开始计算的有效秒数
     * @throws RoomTicketFailure 房间不存在或无法生成可用 Ticket
     */
    public IssuedTicket issue(LoginSession authenticatedSession, UUID roomId) {
        Objects.requireNonNull(authenticatedSession, "已认证会话不能为空");
        Objects.requireNonNull(roomId, "房间 ID 不能为空");
        requireRoom(roomId);
        // 身份和会话 ID 均来自服务端验证过的会话。
        RoomTicketBinding binding = new RoomTicketBinding(authenticatedSession.userId(),
                authenticatedSession.sessionId(), roomId);
        for (int attempt = 0; attempt < MAX_ISSUE_ATTEMPTS; attempt++) {
            String ticket = generateTicket();
            // 共享存储只使用摘要；只有确认写入后才交付原文。
            if (roomTicketRepository.save(digest(ticket), binding, TICKET_TTL)) {
                return new IssuedTicket(ticket, TICKET_TTL.toSeconds());
            }
        }
        throw new RoomTicketFailure(RoomTicketFailure.Code.TICKET_UNAVAILABLE);
    }

    /**
     * 原子消费票据后复查会话与房间；客户端只能提交票据，不能指定绑定身份。
     * 即使复查失败，成功取出的票据也已经失效。
     * @param ticket 客户端提交的 Ticket 原文
     * @return 通过检查的服务端绑定信息
     * @throws RoomTicketFailure Ticket 无效或房间不存在
     */
    public RoomTicketBinding redeem(String ticket) {
        if (ticket == null || !TICKET_FORMAT.matcher(ticket).matches()) {
            throw new RoomTicketFailure(RoomTicketFailure.Code.TICKET_INVALID);
        }
        RoomTicketBinding binding = roomTicketRepository.consume(digest(ticket));
        if (binding == null) {
            throw new RoomTicketFailure(RoomTicketFailure.Code.TICKET_INVALID);
        }
        // 只复查从服务端存储读出的绑定，防止把任意账号和会话 ID 当作凭证。
        sessionService.requireCurrent(binding.userId(), binding.sessionId());
        requireRoom(binding.roomId());
        return binding;
    }

    /** 直接查询权威房间数据；读取失败不应当解释为房间不存在。 */
    private void requireRoom(UUID roomId) {
        Room room = roomService.findByRoomId(roomId);
        if (room == null) {
            throw new RoomTicketFailure(RoomTicketFailure.Code.ROOM_NOT_FOUND);
        }
    }

    /** 生成 32 字节安全随机值，并编码为 43 位无填充 Base64URL。 */
    private String generateTicket() {
        byte[] bytes = new byte[32];
        random.nextBytes(bytes);
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }

    /** 计算 Ticket 的 SHA-256 小写十六进制摘要，不记录原文。 */
    private String digest(String ticket) {
        try {
            MessageDigest sha256 = MessageDigest.getInstance("SHA-256");
            byte[] hash = sha256.digest(ticket.getBytes(StandardCharsets.US_ASCII));
            return HexFormat.of().formatHex(hash);
        } catch (NoSuchAlgorithmException failure) {
            throw new IllegalStateException("当前 JDK 缺少 SHA-256", failure);
        }
    }

    /**
     * 签发结果包含敏感票据，不应直接写入日志。
     * @param ticket 浏览器提交的一次性票据原文
     * @param expiresInSeconds 从存储写入时开始计算的有效秒数
     */
    public record IssuedTicket(String ticket, long expiresInSeconds) {
        /** @return 不包含票据原文的字符串 */
        @Override
        public String toString() {
            return "IssuedTicket[expiresInSeconds=" + expiresInSeconds + "]";
        }
    }
}
