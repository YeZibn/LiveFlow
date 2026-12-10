package com.liveflow.api.room.dto;

import java.util.UUID;

/**
 * 弹幕校验结果；validated 不表示消息已保存或投递。
 * @param status 当前固定为 validated
 * @param messageId 本次校验通过后生成的消息标识
 * @param roomSeq 本次分配的房间序号，以字符串返回以避免 JavaScript 整数精度损失
 */
public record SendRoomMessageResponse(String status, UUID messageId, String roomSeq) {}
