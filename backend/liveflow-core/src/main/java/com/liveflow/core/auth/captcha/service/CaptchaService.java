package com.liveflow.core.auth.captcha.service;

import com.liveflow.core.auth.captcha.model.CaptchaPurpose;
import com.liveflow.core.auth.captcha.persistence.CaptchaRepository;
import com.liveflow.core.auth.captcha.exception.CaptchaStorageException;

import java.security.SecureRandom;
import java.time.Duration;
import java.util.Objects;
import java.util.UUID;
import java.util.regex.Pattern;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;

/**
 * 算术验证码用例：生成题目、保存答案并一次性消费和校验。
 * 本类返回的算式仅供后端生成图片，不应直接返回浏览器。
 */
@Service
@Profile("redis")
public class CaptchaService {
    /** 验证码从保存时开始有效 120 秒。 */
    public static final int VALIDITY_SECONDS = 120;
    /** 验证码最长可用时间。 */
    private static final Duration CAPTCHA_TTL = Duration.ofSeconds(VALIDITY_SECONDS);
    /** 接受 0～999 的标准十进制形式，不接受前导零、负号或空白。 */
    private static final Pattern ANSWER_PATTERN = Pattern.compile("0|[1-9][0-9]{0,2}");
    /** 生成不可预测的随机值。 */
    private final SecureRandom random = new SecureRandom();
    /** 保存并一次性消费验证码。 */
    private final CaptchaRepository captchaRepository;

    /** @param captchaRepository 保存和一次性消费验证码的共享存储 */
    public CaptchaService(CaptchaRepository captchaRepository) {
        this.captchaRepository = Objects.requireNonNull(captchaRepository, "验证码存储不能为空");
    }

    /**
     * 生成一道加减法题目，并在存储确认写入成功后返回。
     * @param purpose 验证码用途
     * @return 题目 ID 与供后端绘图的算式
     * @throws CaptchaStorageException 存储失败或写入结果无法确认
     */
    public CaptchaChallenge issue(CaptchaPurpose purpose) {
        Objects.requireNonNull(purpose, "验证码用途不能为空");
        int left;
        int right;
        int answer;
        String operator;
        if (random.nextBoolean()) {
            // 加法的两个操作数均为 1～49。
            left = random.nextInt(49) + 1;
            right = random.nextInt(49) + 1;
            answer = left + right;
            operator = "+";
        } else {
            // 被减数为 10～89，减数小于被减数，确保结果为正整数。
            left = random.nextInt(80) + 10;
            right = random.nextInt(left - 1) + 1;
            answer = left - right;
            operator = "-";
        }
        UUID captchaId = UUID.randomUUID();
        // 先确认答案写入成功，再交付题目；异常时不能向调用方确认签发成功。
        captchaRepository.save(captchaId, purpose, Integer.toString(answer), CAPTCHA_TTL);
        String expression = left + " " + operator + " " + right + " = ?";
        return new CaptchaChallenge(captchaId, expression);
    }

    /**
     * 一次性消费并校验验证码。
     *
     * <p>输入格式不合法时不访问存储；格式合法时原子取出并删除题目，
     * 即使用途不匹配或答案错误也不能再次使用。
     * @param purpose 当前操作要求的用途
     * @param captchaIdText 客户端提交的题目 ID
     * @param answer 客户端提交的答案
     * @return 用途与答案均匹配时为 true，其余验证失败为 false
     * @throws CaptchaStorageException 存储不可用或记录损坏
     */
    public boolean verify(CaptchaPurpose purpose, String captchaIdText, String answer) {
        if (purpose == null || !validAnswer(answer)) {
            return false;
        }
        UUID captchaId = parseCaptchaId(captchaIdText);
        if (captchaId == null) {
            return false;
        }
        // 存储层原子读取并删除；取出后再次提交不会通过。
        CaptchaRepository.StoredCaptcha stored = captchaRepository.consume(captchaId);
        if (stored == null) {
            return false;
        }
        return stored.purpose() == purpose && stored.answer().equals(answer);
    }

    /** @return 答案符合标准十进制格式时为 true */
    private boolean validAnswer(String answer) {
        return answer != null && ANSWER_PATTERN.matcher(answer).matches();
    }

    /** @return 规范 UUID 格式返回对应 ID；格式无效时返回 null */
    private UUID parseCaptchaId(String value) {
        if (value == null) {
            return null;
        }
        try {
            UUID captchaId = UUID.fromString(value);
            // 拒绝 UUID.fromString 可能接受的简写，但允许字母大小写不同。
            if (!captchaId.toString().equalsIgnoreCase(value)) {
                return null;
            }
            return captchaId;
        } catch (IllegalArgumentException failure) {
            return null;
        }
    }

    /**
     * 后端图片生成使用的题目，不应直接作为 HTTP 响应或输出到日志。
     * @param captchaId 题目 ID
     * @param expression 待绘制的明文算式
     */
    public record CaptchaChallenge(UUID captchaId, String expression) {
        /** @return 不包含明文算式的字符串 */
        @Override
        public String toString() {
            return "CaptchaChallenge[captchaId=" + captchaId + "]";
        }
    }
}
