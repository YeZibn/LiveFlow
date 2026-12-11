package com.liveflow.core.room.ticket.model;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class RoomTicketTest {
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

    @Test
    void rejectsInvalidAndNonCanonicalTicketFormats() {
        assertThrows(IllegalArgumentException.class, () -> RoomTicket.parse(null));
        assertThrows(IllegalArgumentException.class, () -> RoomTicket.parse("invalid"));
        assertThrows(IllegalArgumentException.class, () -> RoomTicket.parse("A".repeat(42) + "B"));
    }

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
