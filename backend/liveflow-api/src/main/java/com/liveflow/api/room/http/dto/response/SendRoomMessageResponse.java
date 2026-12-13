package com.liveflow.api.room.http.dto.response;

import java.util.UUID;

/**
 * Kafka 已确认的弹幕提交结果，不表示历史已落库或广播已完成。
 * @param status 当前固定为 accepted
 * @param messageId 本次提交生成的消息标识
 * @param roomSeq 本次分配的房间序号，以字符串返回以避免 JavaScript 整数精度损失
 */
public record SendRoomMessageResponse(String status, UUID messageId, String roomSeq) {}
