package com.liveflow.api.room.message;

import com.liveflow.core.auth.session.AuthSessionStore.Session;
import com.liveflow.core.room.message.RoomEvents.Queued;
import com.liveflow.core.room.message.RoomEvents.Scope;
import com.liveflow.core.room.message.RoomHistoryService;
import com.liveflow.core.room.message.RoomMessageFailure;
import com.liveflow.core.room.message.RoomMessageService;
import com.liveflow.core.room.message.RoomMessageService.SendAttempt;
import com.liveflow.core.room.message.RoomTicketService;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class RoomMessageControllerTest {
    @Test
    void responseTimeoutCarriesReceiptWithoutCompletingTheBrokerFuture() {
        var messages = mock(RoomMessageService.class);
        var controller = new RoomMessageController(mock(RoomTicketService.class), messages, mock(RoomHistoryService.class),
                new SimpleMeterRegistry(), JsonMapper.builder().build());
        UUID session = UUID.randomUUID();
        String room = UUID.randomUUID().toString();
        String clientId = UUID.randomUUID().toString();
        var identity = new Session(42, session, Instant.now().plusSeconds(600), "test-csrf");
        var reservation = new Queued(UUID.randomUUID(), Instant.parse("2026-11-24T00:00:00.123Z"), UUID.randomUUID())
                .withAccepted("41", "2026-11-24T00:00:00.123Z");
        var broker = new CompletableFuture<Queued>();
        when(messages.send(new Scope(42, session, room), clientId, "测试弹幕"))
                .thenReturn(new SendAttempt(reservation, broker));
        var body = ("{\"clientMessageId\":\"" + clientId + "\",\"content\":\"测试弹幕\"}")
                .getBytes(StandardCharsets.UTF_8);

        var response = controller.send(identity, room, body);
        var timeout = assertThrows(ExecutionException.class, () -> response.get(5, TimeUnit.SECONDS));
        var failure = (RoomMessageFailure) timeout.getCause();
        assertThat(failure.code()).isEqualTo(RoomMessageFailure.Code.MESSAGE_SUBMISSION_UNKNOWN);
        var error = controller.businessError(failure);
        assertThat(error.getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
        assertThat(error.getHeaders().getFirst(HttpHeaders.RETRY_AFTER)).isNull();
        assertThat(error.getBody()).containsEntry("submissionId", reservation.submissionId())
                .containsEntry("receiptExpiresAt", "2026-11-24T00:30:00.123Z");
        assertThat(broker).isNotDone();
        assertThat(broker.complete(reservation)).isTrue();
    }

    @Test
    void confirmedSendReturnsAcceptedWithMessageIdAndRoomSeq() throws Exception {
        var messages = mock(RoomMessageService.class);
        var controller = new RoomMessageController(mock(RoomTicketService.class), messages, mock(RoomHistoryService.class),
                new SimpleMeterRegistry(), JsonMapper.builder().build());
        UUID session = UUID.randomUUID();
        String room = UUID.randomUUID().toString();
        String clientId = UUID.randomUUID().toString();
        var identity = new Session(42, session, Instant.now().plusSeconds(600), "test-csrf");
        var accepted = new Queued(UUID.randomUUID(), Instant.parse("2026-11-24T00:00:00.123Z"), UUID.randomUUID())
                .withAccepted("41", "2026-11-24T00:00:00.123Z");
        when(messages.send(new Scope(42, session, room), clientId, "测试弹幕"))
                .thenReturn(new SendAttempt(accepted, CompletableFuture.completedFuture(accepted)));
        var body = ("{\"clientMessageId\":\"" + clientId + "\",\"content\":\"测试弹幕\"}")
                .getBytes(StandardCharsets.UTF_8);

        var entity = controller.send(identity, room, body).get(2, TimeUnit.SECONDS);
        assertThat(entity.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        assertThat(entity.getBody().status()).isEqualTo("accepted");
        assertThat(entity.getBody().messageId()).isEqualTo(accepted.messageId());
        assertThat(entity.getBody().roomSeq()).isEqualTo("41");
        assertThat(entity.getBody().sentAt()).isEqualTo("2026-11-24T00:00:00.123Z");
    }
}
