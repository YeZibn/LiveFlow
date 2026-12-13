package com.liveflow.core.room.ticket.model;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/** 验证票据的规范编码、摘要稳定性和身份约束。 */
class RoomTicketTest {
    /** 签发和解析得到一致摘要，诊断文本不暴露票据。 */
    @Test
    void issuedTicketCanBeParsedAndHasStableDigestWithoutExposingItsValue() throws Exception {
        RoomTicket issued = RoomTicket.issue();
        RoomTicket parsed = RoomTicket.parse(issued.value());

        assertEquals(43, issued.value().length());
        assertEquals(issued.value(), parsed.value());
        String expected = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                .digest(issued.value().getBytes(StandardCharsets.US_ASCII)));
        assertEquals(expected, parsed.digest());
        assertFalse(issued.toString().contains(issued.value()));
    }

    /** 拒绝非法字符、错误长度及非规范编码。 */
    @Test
    void rejectsInvalidAndNonCanonicalTicketFormats() {
        assertThrows(IllegalArgumentException.class, () -> RoomTicket.parse(null));
        assertThrows(IllegalArgumentException.class, () -> RoomTicket.parse("invalid"));
        assertThrows(IllegalArgumentException.class, () -> RoomTicket.parse("A".repeat(42) + "B"));
    }

    /** 绑定要求有效账号及完整的房间和会话标识。 */
    @Test
    void bindingRequiresValidUserAndIdentifiers() {
        UUID sessionId = UUID.randomUUID();
        UUID roomId = UUID.randomUUID();
        RoomTicketBinding binding = new RoomTicketBinding(1, sessionId, roomId);
        assertEquals(sessionId, binding.sessionId());
        assertEquals(roomId, binding.roomId());
        assertThrows(IllegalArgumentException.class, () -> new RoomTicketBinding(0, sessionId, roomId));
        assertThrows(NullPointerException.class, () -> new RoomTicketBinding(1, null, roomId));
        assertThrows(NullPointerException.class, () -> new RoomTicketBinding(1, sessionId, null));
    }
}
