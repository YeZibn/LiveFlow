package com.liveflow.core.room.message;

import com.liveflow.core.profile.service.UserProfileService;
import com.liveflow.core.resilience.RoomMessageCircuitBreaker;
import com.liveflow.core.room.message.RoomEvents.Accepted;
import com.liveflow.core.room.message.RoomEvents.Message;
import com.liveflow.core.room.message.RoomEvents.Queued;
import com.liveflow.core.room.message.RoomEvents.Receipt;
import com.liveflow.core.room.message.RoomEvents.Scope;
import com.liveflow.core.room.message.RoomMessagePorts.Admission;
import com.liveflow.core.room.message.RoomMessagePorts.Producer;
import com.liveflow.core.room.message.RoomMessagePorts.PublishSlot;
import com.liveflow.core.room.message.RoomMessagePorts.Receipts;
import com.liveflow.core.room.message.RoomMessagePorts.Reservation;
import com.liveflow.core.room.message.RoomMessagePorts.Sequencer;
import com.liveflow.core.room.service.RoomExistenceStore.Unavailable;
import com.liveflow.core.room.service.RoomService;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.dao.DataAccessResourceFailureException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class RoomMessageServiceTest {
    private final RoomService rooms = mock(RoomService.class);
    private final UserProfileService profiles = mock(UserProfileService.class);
    private final Admission admission = mock(Admission.class);
    private final Sequencer sequencer = mock(Sequencer.class);
    private final Producer producer = mock(Producer.class);
    private final Receipts receipts = mock(Receipts.class);
    private final RoomHistoryService history = mock(RoomHistoryService.class);
    private final RoomMessageCircuitBreaker circuit = mock(RoomMessageCircuitBreaker.class);
    private final RoomMessageCircuitBreaker.Permit permit = mock(RoomMessageCircuitBreaker.Permit.class);
    private final PublishSlot slot = mock(PublishSlot.class);
    private final RoomMessageService service = new RoomMessageService(
            rooms, profiles, admission, sequencer, producer, receipts, history, circuit);
    private final Scope scope = new Scope(42, UUID.randomUUID(), UUID.randomUUID().toString());
    private final String clientId = UUID.randomUUID().toString();
    private final String hash = RoomEvents.hash("你好");
    private final UUID messageId = UUID.randomUUID();
    private final Queued reserved = new Queued(UUID.randomUUID(), Instant.parse("2026-11-24T00:00:00.123Z"), messageId);
    private final Queued accepted = reserved.withAccepted("41", "2026-11-24T00:00:00.123Z");

    @BeforeEach
    void allowSend() {
        when(circuit.tryAcquire()).thenReturn(Optional.of(permit));
        when(producer.acquireSlot()).thenReturn(slot);
        when(sequencer.nextSequence(scope.roomId())).thenReturn(41L);
    }

    @Test
    void openCircuitRejectsBeforeAnySendDependency() {
        when(circuit.tryAcquire()).thenReturn(Optional.empty());

        assertThatThrownBy(() -> service.send(scope, clientId, "你好"))
                .isInstanceOfSatisfying(RoomMessageFailure.class,
                        failure -> assertThat(failure.code()).isEqualTo(RoomMessageFailure.Code.ROOM_MESSAGES_UNAVAILABLE));
        verifyNoInteractions(admission, rooms, profiles, sequencer, producer, permit);
    }

    @Test
    void brokerAcknowledgementReturnsAssignedSequenceAndRetainsFirstSenderSnapshot() throws Exception {
        when(rooms.exists(scope.roomId())).thenReturn(true);
        when(profiles.readDisplayName(42)).thenReturn("新名");
        var lease = new Reservation(reserved, UUID.randomUUID(), "首次显示名");
        when(admission.claim(scope, clientId, hash, "新名")).thenReturn(lease);
        var broker = new CompletableFuture<Void>();
        when(producer.publish(any(), eq(slot))).thenReturn(broker);

        var result = service.send(scope, clientId, "　你好 ");
        assertThat(result.reservation()).isEqualTo(accepted);
        assertThat(result.confirmation().isDone()).isFalse();
        verify(admission, never()).markAccepted(any(), any(), any(), any(), any());
        var command = ArgumentCaptor.forClass(Accepted.class);
        verify(producer).publish(command.capture(), eq(slot));
        assertThat(command.getValue().senderName()).isEqualTo("首次显示名");
        assertThat(command.getValue().roomSeq()).isEqualTo("41");
        assertThat(command.getValue().messageId()).isEqualTo(messageId);
        assertThat(command.getValue().sentAt()).isEqualTo("2026-11-24T00:00:00.123Z");
        broker.complete(null);
        assertThat(result.confirmation().get(2, TimeUnit.SECONDS)).isEqualTo(accepted);
        verify(permit).succeeded();
        verifyNoInteractions(receipts, history);
        verify(admission, timeout(1000)).markAccepted(scope, clientId, lease, "41", "2026-11-24T00:00:00.123Z");
    }

    @Test
    void knownBrokerAcknowledgementBypassesSequencerAndProducer() {
        when(rooms.exists(scope.roomId())).thenReturn(true);
        when(profiles.readDisplayName(42)).thenReturn("显示名");
        when(admission.claim(scope, clientId, hash, "显示名")).thenReturn(new Reservation(accepted, null, null));

        assertThat(service.send(scope, clientId, "你好").confirmation().join()).isEqualTo(accepted);
        verify(slot).release();
        verify(permit).release();
        verify(admission, never()).findQueued(any(), any(), any());
        verifyNoInteractions(sequencer);
        verify(producer, never()).publish(any(), any());
    }

    @Test
    void findsConcurrentAcknowledgementWhenProfileLookupFails() {
        when(rooms.exists(scope.roomId())).thenReturn(true);
        when(profiles.readDisplayName(42)).thenThrow(new DataAccessResourceFailureException("test"));
        when(admission.findQueued(scope, clientId, hash)).thenReturn(Optional.of(accepted));

        assertThat(service.send(scope, clientId, "你好").confirmation().join()).isEqualTo(accepted);
        verify(permit).release();
        verifyNoInteractions(sequencer, producer);
    }

    @Test
    void brokerConfirmedSubmissionCompletesDespiteRedisWritebackFailure() {
        when(rooms.exists(scope.roomId())).thenReturn(true);
        when(profiles.readDisplayName(42)).thenReturn("原名");
        var reservation = new Reservation(reserved, UUID.randomUUID(), "原名");
        when(admission.claim(scope, clientId, hash, "原名")).thenReturn(reservation);
        when(producer.publish(any(), eq(slot))).thenReturn(CompletableFuture.completedFuture(null));
        doThrow(new DataAccessResourceFailureException("writeback"))
                .when(admission).markAccepted(scope, clientId, reservation, "41", "2026-11-24T00:00:00.123Z");

        assertThat(service.send(scope, clientId, "你好").confirmation().join()).isEqualTo(accepted);
        verify(admission, timeout(1000)).markAccepted(scope, clientId, reservation, "41", "2026-11-24T00:00:00.123Z");
        verify(permit).succeeded();
        verify(permit, never()).failed(any(), any());
    }

    @Test
    void producerSlotRejectionHappensBeforeClaimingCooldown() {
        when(rooms.exists(scope.roomId())).thenReturn(true);
        when(profiles.readDisplayName(42)).thenReturn("显示名");
        when(producer.acquireSlot()).thenThrow(new RoomMessageFailure(RoomMessageFailure.Code.ROOM_MESSAGES_UNAVAILABLE));

        assertThatThrownBy(() -> service.send(scope, clientId, "你好"))
                .isInstanceOfSatisfying(RoomMessageFailure.class,
                        failure -> assertThat(failure.code()).isEqualTo(RoomMessageFailure.Code.ROOM_MESSAGES_UNAVAILABLE));
        verify(permit).release();
        verify(permit, never()).failed(any(), any());
        verify(admission, never()).claim(any(), any(), any(), any());
        verify(sequencer, never()).nextSequence(any());
    }

    @Test
    void sequencerFailureRollsBackClaimAndReleasesSlot() {
        when(rooms.exists(scope.roomId())).thenReturn(true);
        when(profiles.readDisplayName(42)).thenReturn("显示名");
        var reservation = new Reservation(reserved, UUID.randomUUID(), "显示名");
        when(admission.claim(scope, clientId, hash, "显示名")).thenReturn(reservation);
        when(sequencer.nextSequence(scope.roomId()))
                .thenThrow(RoomMessageFailure.dependency(RoomMessageFailure.Code.ROOM_MESSAGES_UNAVAILABLE,
                        RoomMessageCircuitBreaker.Dependency.REDIS, null));

        assertThatThrownBy(() -> service.send(scope, clientId, "你好"))
                .isInstanceOfSatisfying(RoomMessageFailure.class,
                        failure -> assertThat(failure.code()).isEqualTo(RoomMessageFailure.Code.ROOM_MESSAGES_UNAVAILABLE));
        verify(slot).release();
        verify(admission).rollback(scope, clientId, reservation);
        verify(producer, never()).publish(any(), any());
    }

    @Test
    void syncPreSendFailureRollsBackClaim() {
        when(rooms.exists(scope.roomId())).thenReturn(true);
        when(profiles.readDisplayName(42)).thenReturn("显示名");
        var reservation = new Reservation(reserved, UUID.randomUUID(), "显示名");
        when(admission.claim(scope, clientId, hash, "显示名")).thenReturn(reservation);
        when(producer.publish(any(), eq(slot)))
                .thenThrow(new RoomMessageFailure(RoomMessageFailure.Code.ROOM_MESSAGES_UNAVAILABLE));

        assertThatThrownBy(() -> service.send(scope, clientId, "你好"))
                .isInstanceOfSatisfying(RoomMessageFailure.class,
                        failure -> assertThat(failure.code()).isEqualTo(RoomMessageFailure.Code.ROOM_MESSAGES_UNAVAILABLE));
        verify(admission).rollback(scope, clientId, reservation);
    }

    @Test
    void pendingReceiptFallsBackToMysqlByMessageIdAndCachesAccepted() {
        UUID submissionId = reserved.submissionId();
        var pending = new Receipt(submissionId, "pending", messageId, null, null, "2026-11-24T00:30:00.123Z");
        when(receipts.find(scope, submissionId)).thenReturn(Optional.of(pending));
        when(history.findByMessageId(scope.roomId(), messageId))
                .thenReturn(Optional.of(new Message("41", messageId, "显示名", "你好", "2026-11-24T00:00:00.123Z")));

        var resolved = service.findReceipt(scope, submissionId).orElseThrow();
        assertThat(resolved.status()).isEqualTo("accepted");
        assertThat(resolved.roomSeq()).isEqualTo("41");
        assertThat(resolved.messageId()).isEqualTo(messageId);
        verify(receipts).cacheAccepted(scope, resolved);
    }

    @Test
    void pendingDuplicateUsesTheSamePersistedResultAsGet() {
        allowPendingDuplicate();
        var pending = new Receipt(reserved.submissionId(), "pending", messageId, null, null,
                "2026-11-24T00:30:00.123Z");
        when(receipts.find(scope, reserved.submissionId())).thenReturn(Optional.of(pending));
        when(history.findByMessageId(scope.roomId(), messageId)).thenReturn(Optional.of(
                new Message("41", messageId, "显示名", "你好", accepted.sentAt())));

        var duplicate = service.send(scope, clientId, "你好").confirmation().join();
        assertThat(duplicate).isEqualTo(accepted);
        assertThat(service.findReceipt(scope, reserved.submissionId())).hasValueSatisfying(receipt -> {
            assertThat(receipt.messageId()).isEqualTo(duplicate.messageId());
            assertThat(receipt.roomSeq()).isEqualTo(duplicate.roomSeq());
        });
        verify(slot).release();
        verify(producer, never()).publish(any(), any());
    }

    @Test
    void pendingDuplicatePreservesOriginalUnknownWhenReceiptDependencyFails() {
        allowPendingDuplicate();
        when(receipts.find(scope, reserved.submissionId())).thenThrow(new DataAccessResourceFailureException("test"));

        assertThatThrownBy(() -> service.send(scope, clientId, "你好"))
                .isInstanceOfSatisfying(RoomMessageFailure.class, failure -> {
                    assertThat(failure.code()).isEqualTo(RoomMessageFailure.Code.MESSAGE_SUBMISSION_UNKNOWN);
                    assertThat(failure.receipt()).isEqualTo(reserved);
                });
        assertThatThrownBy(() -> service.findReceipt(scope, reserved.submissionId()))
                .isInstanceOfSatisfying(RoomMessageFailure.class,
                        failure -> assertThat(failure.code()).isEqualTo(RoomMessageFailure.Code.ROOM_MESSAGES_UNAVAILABLE));
        verify(slot).release();
        verify(producer, never()).publish(any(), any());
    }

    private void allowPendingDuplicate() {
        when(rooms.exists(scope.roomId())).thenReturn(true);
        when(profiles.readDisplayName(42)).thenReturn("显示名");
        when(admission.claim(scope, clientId, hash, "显示名")).thenReturn(new Reservation(reserved, null, null));
    }

    @Test
    void roomLookupBudgetRejectsWithoutCooldownAndDoesNotCountAsDependencyFailure() {
        when(rooms.exists(scope.roomId())).thenThrow(new Unavailable());

        assertThatThrownBy(() -> service.send(scope, clientId, "你好"))
                .isInstanceOfSatisfying(RoomMessageFailure.class, failure -> {
                    assertThat(failure.code()).isEqualTo(RoomMessageFailure.Code.ROOM_MESSAGES_UNAVAILABLE);
                    assertThat(failure.dependency()).isNull();
                });
        verify(permit).release();
        verify(permit, never()).failed(any(), any());
        verify(admission, never()).claim(any(), any(), any(), any());
        verifyNoInteractions(profiles, producer);
    }

    @Test
    void roomLookupMysqlErrorCountsAsDependencyFailureBeforeAnyReservation() {
        when(rooms.exists(scope.roomId())).thenThrow(new DataAccessResourceFailureException("test"));

        assertThatThrownBy(() -> service.send(scope, clientId, "你好"))
                .isInstanceOfSatisfying(RoomMessageFailure.class,
                        failure -> assertThat(failure.dependency()).isEqualTo(RoomMessageCircuitBreaker.Dependency.MYSQL));
        verify(permit).failed(eq(RoomMessageCircuitBreaker.Dependency.MYSQL), any());
        verify(permit, never()).release();
        verify(admission, never()).claim(any(), any(), any(), any());
        verifyNoInteractions(profiles, producer);
    }

    @Test
    void pendingReservationReleasesPermitAndKeepsReadOnlyReceiptMetadata() {
        when(rooms.exists(scope.roomId())).thenReturn(true);
        when(profiles.readDisplayName(42)).thenReturn("显示名");
        when(admission.claim(scope, clientId, hash, "显示名")).thenThrow(
                new RoomMessageFailure(RoomMessageFailure.Code.MESSAGE_SUBMISSION_UNKNOWN).withReceipt(reserved));

        assertThatThrownBy(() -> service.send(scope, clientId, "你好"))
                .isInstanceOfSatisfying(RoomMessageFailure.class,
                        failure -> assertThat(failure.receipt()).isEqualTo(reserved));
        verify(slot).release();
        verify(permit).release();
        verify(producer, never()).publish(any(), any());
    }
}
