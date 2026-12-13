package com.liveflow.core.room.history.exception;

/** 历史仓储写入失败。已知唯一键冲突由存储实现按幂等规则处理。 */
public final class HistoryStorageException extends RuntimeException {
    /** @param cause 原始技术异常，保留给故障排查使用 */
    public HistoryStorageException(Throwable cause) {
        super("历史弹幕写入失败", java.util.Objects.requireNonNull(cause));
    }
}
