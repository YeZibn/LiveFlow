package com.liveflow.core.room.policy;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.UUID;
import org.junit.jupiter.api.Test;

/** 验证统一接受标准小写 UUID v4，并拒绝不符合约定的输入。 */
class RoomIdPolicyTest {
    /** 接受规范表示的版本四 UUID。 */
    @Test
    void parsesCanonicalVersionFour() {
        UUID expected = UUID.fromString("550e8400-e29b-41d4-a716-446655440000");
        assertEquals(expected, RoomIdPolicy.parse(expected.toString()));
    }

    /** 拒绝非规范格式和不符合版本或变体要求的 UUID。 */
    @Test
    void rejectsMalformedNoncanonicalVersionAndVariant() {
        assertThrows(IllegalArgumentException.class, () -> RoomIdPolicy.parse(null));
        assertThrows(IllegalArgumentException.class, () -> RoomIdPolicy.parse("not-a-uuid"));
        assertThrows(IllegalArgumentException.class, () -> RoomIdPolicy.parse("1-1-4-8-1"));
        assertThrows(IllegalArgumentException.class,
                () -> RoomIdPolicy.parse("550E8400-E29B-41D4-A716-446655440000"));
        assertThrows(IllegalArgumentException.class,
                () -> RoomIdPolicy.parse("550e8400-e29b-11d4-a716-446655440000"));
        assertThrows(IllegalArgumentException.class,
                () -> RoomIdPolicy.parse("550e8400-e29b-41d4-0716-446655440000"));
    }
}
