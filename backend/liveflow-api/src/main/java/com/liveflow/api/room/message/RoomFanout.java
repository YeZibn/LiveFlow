package com.liveflow.api.room.message;

import com.liveflow.core.room.message.RoomEvents.Message;
import com.liveflow.core.room.message.RoomMessageBroadcast;
import com.liveflow.core.room.message.RoomTicketStore.Binding;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import tools.jackson.databind.json.JsonMapper;

/**
 * 管理本实例房间成员、Redis Pub/Sub 订阅与延迟退订，以及事件驱动房间级微批扇出。
 * 房间锁仅保护成员集合、订阅代次与微批缓冲；Redis 订阅/退订均在锁外异步执行。
 */
final class RoomFanout {
    private static final Logger LOG = LoggerFactory.getLogger(RoomFanout.class);

    private final RoomMessageBroadcast broadcast;
    private final JsonMapper json;
    private final long batchWindowNanos;
    private final int batchMaxSize;
    private final int batchMaxBytes;
    private final long subscriptionGraceNanos;
    private final Consumer<RoomConnection> onSubscriptionUnavailable;
    private final Map<String, Room> rooms = new ConcurrentHashMap<>();
    private volatile ScheduledThreadPoolExecutor scheduler;
    private volatile boolean stopped;

    RoomFanout(RoomMessageBroadcast broadcast, JsonMapper json,
            long batchWindowNanos, int batchMaxSize, int batchMaxBytes, long subscriptionGraceNanos,
            Consumer<RoomConnection> onSubscriptionUnavailable) {
        this.broadcast = broadcast;
        this.json = json;
        this.batchWindowNanos = batchWindowNanos;
        this.batchMaxSize = batchMaxSize;
        this.batchMaxBytes = batchMaxBytes;
        this.subscriptionGraceNanos = subscriptionGraceNanos;
        this.onSubscriptionUnavailable = onSubscriptionUnavailable;
    }

    synchronized void start() {
        stopped = false;
        if (scheduler == null || scheduler.isShutdown()) {
            scheduler = newScheduler();
        }
    }

    void stop() {
        stopped = true;
        ScheduledThreadPoolExecutor current;
        synchronized (this) {
            current = scheduler;
            scheduler = null;
        }
        if (current != null) current.shutdownNow();
        for (Room room : rooms.values()) {
            Runnable cancel;
            synchronized (room) {
                room.retiring = true;
                rooms.remove(room.id, room);
                clearPendingLocked(room);
                cancelRetireLocked(room);
                room.retired.complete(null);
                cancel = room.cancel;
            }
            if (cancel != null) cancelSubscription(cancel);
        }
    }

    void join(RoomConnection connection, Binding binding) {
        String id = binding.roomId();
        while (!stopped) {
            Room room = rooms.computeIfAbsent(id, Room::new);
            boolean startSubscribe = false;
            synchronized (room) {
                if (rooms.get(id) != room) continue;
                if (room.retiring) {
                    // 同频道只允许一个代次在 Redis 注册：等旧退订彻底完成后再重新入房。
                    room.retired.thenRunAsync(() -> join(connection, binding), Thread::startVirtualThread);
                    return;
                }
                if (!connection.attachRoom(binding)) return;
                room.members.add(connection);
                cancelRetireLocked(room);
                if (room.ready) connection.markReady(id);
                if (!room.subscribing) {
                    room.subscribing = true;
                    startSubscribe = true;
                }
            }
            if (startSubscribe) Thread.startVirtualThread(() -> subscribe(room));
            return;
        }
        connection.close(CloseStatus.GOING_AWAY, null);
    }

    void leave(String roomId, RoomConnection connection) {
        if (roomId == null) return;
        Room room = rooms.get(roomId);
        if (room == null) return;
        synchronized (room) {
            if (rooms.get(roomId) != room) return;
            room.members.remove(connection);
            if (!room.retiring && room.members.isEmpty()) {
                scheduleRetireLocked(room);
            }
        }
    }

    private void subscribe(Room room) {
        try {
            Runnable cancel = broadcast.subscribe(room.id, message -> deliver(room, message),
                    () -> subscribed(room), () -> disconnected(room));
            boolean shouldCancel = false;
            synchronized (room) {
                if (rooms.get(room.id) == room && !room.retiring && !stopped) {
                    room.cancel = cancel;
                    if (room.members.isEmpty() && room.retireTask == null) {
                        scheduleRetireLocked(room);
                    }
                    return;
                }
                shouldCancel = true;
            }
            if (shouldCancel) {
                cancelSubscription(cancel);
                rooms.remove(room.id, room);
                room.retired.complete(null);
            }
        } catch (RuntimeException failure) {
            List<RoomConnection> affected;
            synchronized (room) {
                room.ready = false;
                room.subscribing = false;
                affected = List.copyOf(room.members);
                if (room.retiring) {
                    rooms.remove(room.id, room);
                    room.retired.complete(null);
                }
            }
            affected.forEach(onSubscriptionUnavailable);
        }
    }

    private void subscribed(Room room) {
        synchronized (room) {
            if (rooms.get(room.id) != room || room.retiring || stopped) return;
            room.ready = true;
            // 在同一把房间锁内先为成员登记 ready，再允许后续广播入队，保证 ready 严格先于首条弹幕。
            for (var member : room.members) {
                member.markReady(room.id);
            }
        }
    }

    private void disconnected(Room room) {
        synchronized (room) {
            if (rooms.get(room.id) == room && !room.retiring) {
                room.ready = false;
                clearPendingLocked(room);
            }
        }
    }

    private void scheduleRetireLocked(Room room) {
        cancelRetireLocked(room);
        long generation = ++room.retireGeneration;
        var exec = ensureScheduler();
        if (exec == null) return;
        try {
            room.retireTask = exec.schedule(() -> retireIfEmpty(room, generation),
                    subscriptionGraceNanos, TimeUnit.NANOSECONDS);
        } catch (RejectedExecutionException ignored) {
            // 停机阶段由 stop() 统一清理
        }
    }

    private void retireIfEmpty(Room room, long expectedGeneration) {
        Runnable cancel;
        boolean waitForInFlightSubscribe;
        synchronized (room) {
            if (rooms.get(room.id) != room || room.retiring || !room.members.isEmpty()
                    || room.retireGeneration != expectedGeneration) {
                return;
            }
            room.retiring = true;
            clearPendingLocked(room);
            cancelRetireLocked(room);
            cancel = room.cancel;
            waitForInFlightSubscribe = (room.subscribing && cancel == null);
        }
        if (!waitForInFlightSubscribe) {
            // 实际 Redis 退订在锁外虚拟线程执行，绝不阻塞定时调度线程。
            Thread.startVirtualThread(() -> {
                if (cancel != null) cancelSubscription(cancel);
                rooms.remove(room.id, room);
                room.retired.complete(null);
            });
        }
    }

    private void deliver(Room room, Message message) {
        var item = new MessageItem(message.roomSeq(), message.messageId(),
                message.senderName(), message.content(), message.sentAt());
        int itemBytes = estimateBytes(item);
        synchronized (room) {
            if (rooms.get(room.id) != room || room.retiring || !room.ready || stopped) return;
            if (batchWindowNanos == 0) {
                dispatchFrameLocked(room, text(new MessageFrame("message", item.roomSeq(), item.messageId(),
                        item.senderName(), item.content(), item.sentAt())), 1);
                return;
            }
            boolean opened = room.pending.isEmpty();
            room.pending.add(item);
            room.pendingBytes += itemBytes;
            if (room.pending.size() >= batchMaxSize || room.pendingBytes >= batchMaxBytes) {
                flushLocked(room);
                return;
            }
            if (opened) {
                long generation = ++room.batchGeneration;
                var exec = ensureScheduler();
                if (exec != null) {
                    try {
                        room.flushTask = exec.schedule(() -> flushBatch(room, generation),
                                batchWindowNanos, TimeUnit.NANOSECONDS);
                    } catch (RejectedExecutionException ignored) {
                        clearPendingLocked(room);
                    }
                }
            }
        }
    }

    private void flushBatch(Room room, long expectedGeneration) {
        synchronized (room) {
            if (rooms.get(room.id) != room || room.retiring || !room.ready || stopped
                    || room.pending.isEmpty() || room.batchGeneration != expectedGeneration) {
                return;
            }
            flushLocked(room);
        }
    }

    private void flushLocked(Room room) {
        if (room.pending.isEmpty()) return;
        int messageCount = room.pending.size();
        TextMessage frame;
        if (messageCount == 1) {
            var item = room.pending.getFirst();
            frame = text(new MessageFrame("message", item.roomSeq(), item.messageId(),
                    item.senderName(), item.content(), item.sentAt()));
        } else {
            frame = text(new BatchMessageFrame("messages", List.copyOf(room.pending)));
        }
        clearPendingLocked(room);
        dispatchFrameLocked(room, frame, messageCount);
    }

    private void dispatchFrameLocked(Room room, TextMessage frame, int messageCount) {
        for (var member : room.members) {
            member.enqueueDanmaku(frame, messageCount);
        }
    }

    private static void clearPendingLocked(Room room) {
        room.pending.clear();
        room.pendingBytes = 0;
        room.batchGeneration++;
        var task = room.flushTask;
        room.flushTask = null;
        if (task != null) task.cancel(false);
    }

    private static void cancelRetireLocked(Room room) {
        room.retireGeneration++;
        var task = room.retireTask;
        room.retireTask = null;
        if (task != null) task.cancel(false);
    }

    private ScheduledThreadPoolExecutor ensureScheduler() {
        var current = scheduler;
        if (current != null && !current.isShutdown()) return current;
        synchronized (this) {
            if (stopped) return null;
            if (scheduler == null || scheduler.isShutdown()) {
                scheduler = newScheduler();
            }
            return scheduler;
        }
    }

    private static ScheduledThreadPoolExecutor newScheduler() {
        var executor = new ScheduledThreadPoolExecutor(1, task -> {
            var thread = new Thread(task, "room-fanout-scheduler");
            thread.setDaemon(true);
            return thread;
        });
        executor.setRemoveOnCancelPolicy(true);
        return executor;
    }

    private TextMessage text(Object body) {
        return new TextMessage(json.writeValueAsBytes(body));
    }

    private static int estimateBytes(MessageItem item) {
        return item.content().length() * 3 + item.senderName().length() * 3 + 160;
    }

    private static void cancelSubscription(Runnable cancel) {
        try {
            cancel.run();
        } catch (RuntimeException failure) {
            LOG.debug("房间退订未确认 failure={}", failure.getClass().getSimpleName());
        }
    }

    /** Room 实例本身作为订阅代次，旧订阅的延迟回调通过实例身份校验过滤。 */
    private static final class Room {
        final String id;
        final Set<RoomConnection> members = new HashSet<>();
        final List<MessageItem> pending = new ArrayList<>();
        final CompletableFuture<Void> retired = new CompletableFuture<>();
        boolean ready;
        boolean subscribing;
        boolean retiring;
        long batchGeneration;
        int pendingBytes;
        ScheduledFuture<?> flushTask;
        long retireGeneration;
        ScheduledFuture<?> retireTask;
        Runnable cancel;

        Room(String id) { this.id = id; }
    }

    private record MessageItem(String roomSeq, java.util.UUID messageId, String senderName,
            String content, String sentAt) {}
    private record MessageFrame(String type, String roomSeq, java.util.UUID messageId, String senderName,
            String content, String sentAt) {}
    private record BatchMessageFrame(String type, List<MessageItem> items) {}
}
