package com.liveflow.core.room.message.policy;

import com.liveflow.core.room.message.exception.RoomMessageFailure;
import java.util.regex.Pattern;

/** 弹幕正文规则：单行、去除两端 Unicode 空白后为 1～100 个 Unicode 码点。 */
public final class MessageContentPolicy {
    /** 用于识别正文首尾空白的规则。 */
    private static final Pattern EDGE_WHITESPACE = Pattern.compile("(?U)\\A\\s+|\\s+\\z");

    /** 仅提供静态规则，无需创建持有状态的实例。 */
    private MessageContentPolicy() {}

    /**
     * 校验并规范化正文，保留正文内部空白。
     * @param rawContent 客户端提交的原始正文
     * @return 去除两端空白后的合法正文
     * @throws RoomMessageFailure 正文缺失、包含非法字符或长度不合法
     */
    public static String normalize(String rawContent) {
        // 先检查原文，避免清理首尾空白时掩盖换行等控制字符。
        if (rawContent == null || containsInvalidCharacter(rawContent)) {
            throw new RoomMessageFailure(RoomMessageFailure.Code.INVALID_CONTENT);
        }
        String content = EDGE_WHITESPACE.matcher(rawContent).replaceAll("");
        // 按 Unicode 码点计数，合法的 UTF-16 代理项对算一个码点。
        int length = content.codePointCount(0, content.length());
        if (length < 1 || length > 100) {
            throw new RoomMessageFailure(RoomMessageFailure.Code.INVALID_CONTENT);
        }
        return content;
    }

    /** 按 Unicode 码点检查控制字符、行分隔符和未配对的代理项。 */
    private static boolean containsInvalidCharacter(String content) {
        for (int index = 0; index < content.length();) {
            int codePoint = content.codePointAt(index);
            if (Character.isISOControl(codePoint)
                    || codePoint == 0x2028 || codePoint == 0x2029
                    || (codePoint >= Character.MIN_SURROGATE && codePoint <= Character.MAX_SURROGATE)) {
                return true;
            }
            index += Character.charCount(codePoint);
        }
        return false;
    }
}
