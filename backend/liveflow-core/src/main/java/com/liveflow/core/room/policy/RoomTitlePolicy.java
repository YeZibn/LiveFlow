package com.liveflow.core.room.policy;

import com.liveflow.core.room.exception.RoomFailure;
import java.util.regex.Pattern;

/**
 * 房间标题规则：先检查原始输入为单行文本，再清理两端 Unicode 空白，
 * 清理后长度必须为 1～40 个 Unicode 码点。
 */
public final class RoomTitlePolicy {
    /** 只匹配两端的 Unicode 空白，保留标题中间空白。 */
    private static final Pattern EDGE_WHITESPACE = Pattern.compile("(?U)\\A\\s+|\\s+\\z");

    /** 仅提供静态规则，无需创建持有状态的实例。 */
    private RoomTitlePolicy() {}

    /**
     * 校验并规范化标题。
     * @param rawTitle 用户提交的原始标题
     * @return 校验通过、已清理两端空白的标题
     * @throws RoomFailure 标题缺失、长度不合法或包含不允许的字符
     */
    public static String normalize(String rawTitle) {
        // 先检查原始字符：不能让首尾的换行先被清理，从而绕过单行校验。
        if (rawTitle == null || !isSingleLine(rawTitle)) {
            throw new RoomFailure(RoomFailure.Code.INVALID_TITLE);
        }
        String normalized = EDGE_WHITESPACE.matcher(rawTitle).replaceAll("");
        // 使用码点计数：补充平面字符的 UTF-16 代理项对算作一个码点。
        int length = normalized.codePointCount(0, normalized.length());
        if (length < 1 || length > 40) {
            throw new RoomFailure(RoomFailure.Code.INVALID_TITLE);
        }
        return normalized;
    }

    /**
     * 拒绝 ISO 控制字符、Unicode 行段分隔符和未配对的 UTF-16 代理项。
     * 合法代理项对由 codePoints 合并成一个码点，不会落在代理项范围内。
     * @param value 已确认不为 null 的原始标题
     * @return 所有字符均符合单行规则时为 true
     */
    private static boolean isSingleLine(String value) {
        for (int index = 0; index < value.length();) {
            int codePoint = value.codePointAt(index);
            if (Character.isISOControl(codePoint)
                    || codePoint == 0x2028 || codePoint == 0x2029
                    || (codePoint >= Character.MIN_SURROGATE && codePoint <= Character.MAX_SURROGATE)) {
                return false;
            }
            index += Character.charCount(codePoint);
        }
        return true;
    }
}
