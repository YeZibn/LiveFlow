package com.liveflow.api.room.message;

import com.liveflow.core.auth.AuthFailure;
import com.liveflow.core.auth.session.AuthSessionStore;
import com.liveflow.core.room.message.RoomTicketStore.Binding;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * 独立的在线连接登录会话批量复查器。
 * 收集到期的已就绪连接并按最多 100 条/批调用 Redis Pipeline 校验，失效或被替换时通知连接关闭。
 */
final class RoomSessionRecheck {
    private static final int BATCH_SIZE = 100;

    private final AuthSessionStore sessions;
    private final Supplier<Collection<RoomConnection>> connectionSupplier;
    private final long recheckIntervalNanos;
    private final BiConsumer<RoomConnection, AuthFailure> onAuthFailure;
    private final Consumer<RoomConnection> onUnavailable;

    RoomSessionRecheck(AuthSessionStore sessions, Supplier<Collection<RoomConnection>> connectionSupplier,
            long recheckIntervalNanos, BiConsumer<RoomConnection, AuthFailure> onAuthFailure,
            Consumer<RoomConnection> onUnavailable) {
        this.sessions = sessions;
        this.connectionSupplier = connectionSupplier;
        this.recheckIntervalNanos = recheckIntervalNanos;
        this.onAuthFailure = onAuthFailure;
        this.onUnavailable = onUnavailable;
    }

    void recheckDue() {
        long now = System.nanoTime();
        List<DueConnection> due = new ArrayList<>();
        for (var connection : connectionSupplier.get()) {
            Binding binding = connection.tryBeginRecheck(now, recheckIntervalNanos);
            if (binding != null) {
                due.add(new DueConnection(connection, binding));
            }
        }
        for (int start = 0; start < due.size(); start += BATCH_SIZE) {
            var batch = List.copyOf(due.subList(start, Math.min(start + BATCH_SIZE, due.size())));
            Thread.startVirtualThread(() -> recheckBatch(batch));
        }
    }

    private void recheckBatch(List<DueConnection> batch) {
        var targets = batch.stream()
                .map(item -> new AuthSessionStore.SessionTarget(item.binding().userId(), item.binding().sessionId()))
                .toList();
        try {
            var states = sessions.checkCurrentBatch(targets);
            for (int i = 0; i < batch.size(); i++) {
                var connection = batch.get(i).connection();
                var state = states.get(i);
                if (state == AuthSessionStore.SessionState.INACTIVE) {
                    onAuthFailure.accept(connection, new AuthFailure(AuthFailure.Code.AUTH_SESSION_INACTIVE));
                } else if (state == AuthSessionStore.SessionState.REPLACED) {
                    onAuthFailure.accept(connection, new AuthFailure(AuthFailure.Code.AUTH_SESSION_REPLACED));
                }
            }
        } catch (AuthFailure failure) {
            for (var item : batch) onAuthFailure.accept(item.connection(), failure);
        } catch (RuntimeException failure) {
            for (var item : batch) onUnavailable.accept(item.connection());
        } finally {
            long checkedAt = System.nanoTime();
            for (var item : batch) {
                item.connection().finishRecheck(checkedAt);
            }
        }
    }

    private record DueConnection(RoomConnection connection, Binding binding) {}
}
