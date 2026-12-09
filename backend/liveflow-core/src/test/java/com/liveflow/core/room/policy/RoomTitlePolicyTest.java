package com.liveflow.core.room.policy;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.liveflow.core.room.exception.RoomFailure;
import org.junit.jupiter.api.Test;

/** 验证标题清理、单行要求与 Unicode 码点边界。 */
class RoomTitlePolicyTest {
    @Test
    void trimsUnicodeEdgesAndPreservesInternalSpaces() {
        assertEquals("Alice 的直播间", RoomTitlePolicy.normalize("　 Alice 的直播间 　"));
        assertEquals("游戏  直播", RoomTitlePolicy.normalize(" 游戏  直播 "));
    }

    @Test
    void validatesLengthByUnicodeCodePoint() {
        String fortyEmoji = "😀".repeat(40);
        assertEquals(fortyEmoji, RoomTitlePolicy.normalize(fortyEmoji));
        assertEquals("房".repeat(40), RoomTitlePolicy.normalize("房".repeat(40)));
        assertInvalid("房".repeat(41));
        assertInvalid("😀".repeat(41));
        assertInvalid("");
        assertInvalid("　 ");
        assertInvalid(null);
    }

    @Test
    void rejectsControlCharactersAndUnpairedSurrogatesBeforeTrimming() {
        assertInvalid("直播间\n");
        assertInvalid("\t直播间");
        assertInvalid("直播\u2028间");
        assertInvalid("直播\u2029间");
        assertInvalid("直播\uD800间");
        assertInvalid("直播\uDC00间");
    }

    private static void assertInvalid(String title) {
        RoomFailure failure = assertThrows(RoomFailure.class, () -> RoomTitlePolicy.normalize(title));
        assertEquals(RoomFailure.Code.INVALID_TITLE, failure.code());
    }
}
