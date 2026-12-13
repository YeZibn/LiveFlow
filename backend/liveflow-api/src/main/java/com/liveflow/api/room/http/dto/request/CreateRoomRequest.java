package com.liveflow.api.room.http.dto.request;

/** 创建房间的请求；房主身份从服务端认证会话取得。 @param title 用户输入的标题 */
public record CreateRoomRequest(String title) {}
