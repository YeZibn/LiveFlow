package com.liveflow.core.room.history.exception;

/** 存储降级后仍有消息无法保存，向输入端报告首条失败消息的位置。 */
public final class HistorySaveException extends RuntimeException {
    /** 失败消息在本批中的下标，从零开始。 */
    private final int failedIndex;

    /**
     * @param failedIndex 有效弹幕列表中的下标，从零开始，不是消息队列的位点
     * @param cause 当前单条弹幕的实际存储故障
     */
    public HistorySaveException(int failedIndex, HistoryStorageException cause) {
        super("历史弹幕保存失败", cause);
        this.failedIndex = failedIndex;
    }

    /** @return 调用方传入的列表中第一条未能确认写入的弹幕下标 */
    public int failedIndex() {
        return failedIndex;
    }
}
