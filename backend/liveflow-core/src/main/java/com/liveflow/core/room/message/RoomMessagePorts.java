package com.liveflow.core.room.message;

import com.liveflow.core.room.message.RoomEvents.Accepted;
import com.liveflow.core.room.message.RoomEvents.Queued;
import com.liveflow.core.room.message.RoomEvents.Receipt;
import com.liveflow.core.room.message.RoomEvents.Scope;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.function.LongSupplier;

/** 弹幕接入依赖的基础设施边界。 */
public interface RoomMessagePorts {

    /** 管理账号冷却、预约、回执占位、确认与同步失败回滚。 */
    interface Admission {
        /**
         * @param scope 已认证作用域
         * @param clientMessageId 客户端提交标识
         * @param contentHash 已规范化正文的摘要
         * @return 已确认的原预约，无绑定时为空
         * @throws RoomMessageFailure 已有预约待确认、正文冲突或 Redis 不可用
         */
        Optional<Queued> findQueued(Scope scope, String clientMessageId, String contentHash);

        /**
         * @param scope 已认证作用域
         * @param clientMessageId 客户端提交标识
         * @param contentHash 规范化的正文摘要
         * @param senderName 当前认证用户的显示名
         * @return 原确认结果或首次预约的单次发布许可
         * @throws RoomMessageFailure 冲突、限流、已有待确认预约或 Redis 不可用
         */
        Reservation claim(Scope scope, String clientMessageId, String contentHash, String senderName);

        /**
         * Broker 确认后原子更新预约与回执索引为已确认。
         * @param scope 已认证作用域
         * @param clientMessageId 客户端提交标识
         * @param reservation 已获得 Broker 确认的预约及许可
         * @param roomSeq 已分配的房间序号
         * @param sentAt 正式受理时间
         */
        void markAccepted(Scope scope, String clientMessageId, Reservation reservation, String roomSeq, String sentAt);

        /**
         * 消息尚未进入 Kafka 前发生同步失败时，原子撤销本次冷却、预约与回执占位。
         * @param scope 已认证作用域
         * @param clientMessageId 客户端提交标识
         * @param reservation 本次刚建立的预约及许可
         */
        void rollback(Scope scope, String clientMessageId, Reservation reservation);
    }

    /** 房间内递增序号分配与丢键自愈端口。 */
    interface Sequencer {
        /**
         * 为目标房间分配下一个严格递增的正整数序号；序号键缺失时使用水位加载器无锁自愈。
         * @param roomId 规范房间 UUID
         * @param latestStoredSeqLoader 仅在序号键缺失时回调，读取 MySQL 历史最大落库序号
         * @return 严格大于历史水位的新序号
         * @throws RoomMessageFailure Redis 或 MySQL 依赖不可用
         */
        long nextSequence(String roomId, LongSupplier latestStoredSeqLoader);
    }

    /**
     * @param queued 预约标识、预生成消息 ID 及首次许可时间
     * @param leaseId 首次发布许可的标识，读取已确认预约时为空
     * @param senderName 首次预约保存的显示名，读取已确认预约时可为空
     */
    record Reservation(Queued queued, UUID leaseId, String senderName) {}

    /** 本机 Producer 在途并发名额句柄。 */
    interface PublishSlot extends AutoCloseable {
        void release();

        @Override
        default void close() {
            release();
        }
    }

    /** 将已定序的正式弹幕直接交给 Kafka。 */
    interface Producer {
        /**
         * 检查停写状态并前置预占一个本机在途并发名额。
         * @return 需交由 publish 或失败路径释放的名额句柄
         * @throws RoomMessageFailure 本机停写、未就绪或并发名额已满
         */
        PublishSlot acquireSlot();

        /**
         * 将已定序的正式弹幕发往 accepted 主题，并在同步异常或异步完成后释放名额。
         * @param event 已分配序号的正式弹幕事件
         * @param slot 前置预占的并发名额
         * @return 仅在 Broker 确认后正常完成的异步结果
         * @throws RoomMessageFailure 确定未发往 Kafka 的同步失败或无法确认生产结果
         */
        CompletableFuture<Void> publish(Accepted event, PublishSlot slot);
    }

    /** 查询与回写当前作用域的提交回执。 */
    interface Receipts {
        /**
         * @param scope 已认证作用域
         * @param submissionId 公开预约标识
         * @return 仍处于查询期的回执记录（pending 或 accepted）
         */
        Optional<Receipt> find(Scope scope, UUID submissionId);

        /**
         * 当 MySQL 反查兜底确认已落库后，尽力将 Redis 回执更新为 accepted。
         * @param scope 已认证作用域
         * @param receipt 已确认的终态回执
         */
        void cacheAccepted(Scope scope, Receipt receipt);
    }
}
