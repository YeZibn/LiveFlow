package com.liveflow.core.auth.captcha;

import com.liveflow.core.auth.AuthFailure;
import com.liveflow.core.resilience.AuthRequestLimiter;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Base64;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Pattern;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import static com.liveflow.core.auth.AuthFailure.Code.AUTH_CAPTCHA_INVALID;
import static com.liveflow.core.auth.AuthFailure.Code.INVALID_REQUEST;

/** 生成离线纯矢量 SVG 算术验证码，并在提交时执行一次性消费校验。 */
@Service
public class AuthCaptchaService {

    private static final Pattern CAPTCHA_ID_PATTERN =
            Pattern.compile("[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}");
    private static final Pattern ANSWER_PATTERN = Pattern.compile("0|[1-9][0-9]{0,2}");
    private static final int WIDTH = 160;
    private static final int HEIGHT = 48;
    private static final String[] PALETTE = {"#1e293b", "#0f4c81", "#1b4332", "#4a1d96", "#7c2d12"};

    // 14 个字符在 12x20 局部坐标系下的纯矢量轮廓路径，避免在 SVG 中输出明文 <text>。
    private static final Map<Character, String> GLYPHS = Map.ofEntries(
            Map.entry('0', "M2,4 C2,1 10,1 10,4 L10,16 C10,19 2,19 2,16 Z"),
            Map.entry('1', "M3,5 L6,2 L6,18 M3,18 L9,18"),
            Map.entry('2', "M2,6 C2,2 10,2 10,6 C10,10 2,13 2,18 L10,18"),
            Map.entry('3', "M2,5 C2,2 10,2 10,6 C10,9 7,10 5,10 C8,10 10,11 10,15 C10,19 2,19 2,15"),
            Map.entry('4', "M9,18 L9,2 L2,13 L11,13"),
            Map.entry('5', "M10,2 L2,2 L2,9 C4,8 10,8 10,13 C10,19 2,19 2,15"),
            Map.entry('6', "M9,3 C5,2 2,6 2,12 C2,19 10,19 10,14 C10,10 2,10 2,14"),
            Map.entry('7', "M2,2 L10,2 L4,18"),
            Map.entry('8', "M6,10 C2,10 2,2 6,2 C10,2 10,10 6,10 C2,10 2,18 6,18 C10,18 10,10 6,10"),
            Map.entry('9', "M10,8 C10,12 2,12 2,7 C2,2 10,2 10,8 L10,13 C10,18 6,19 3,17"),
            Map.entry('+', "M6,5 L6,15 M1,10 L11,10"),
            Map.entry('-', "M2,10 L10,10"),
            Map.entry('=', "M2,7 L10,7 M2,13 L10,13"),
            Map.entry('?', "M2,6 C2,2 10,2 10,6 C10,9 6,10 6,13 M6,17 L6,18")
    );

    private final AuthCaptchaStore store;
    private final AuthRequestLimiter limits;
    private final int ttlSeconds;
    private final SecureRandom random = new SecureRandom();

    /**
     * @param store 算术验证码 Redis 存储端口
     * @param limits 取题来源限流器
     * @param ttlSeconds 题目有效期秒数
     */
    public AuthCaptchaService(AuthCaptchaStore store, AuthRequestLimiter limits,
            @Value("${liveflow.auth.captcha.ttl-seconds:120}") int ttlSeconds) {
        if (ttlSeconds < 1) {
            throw new IllegalArgumentException("算术验证码有效期必须为正数");
        }
        this.store = store;
        this.limits = limits;
        this.ttlSeconds = ttlSeconds;
    }

    /**
     * 限流通过后签发一道新的加减算术题。
     * @param purpose 适用入口（login 或 register）
     * @param source 可信连接来源地址
     * @return 可直接交付给前端的题目摘要
     */
    public Challenge issue(CaptchaPurpose purpose, String source) {
        limits.checkCaptchaIssueLimit(source);
        boolean addition = random.nextBoolean();
        int left;
        int right;
        int answer;
        char operator;
        if (addition) {
            left = 1 + random.nextInt(49);
            right = 1 + random.nextInt(49);
            answer = left + right;
            operator = '+';
        } else {
            left = 10 + random.nextInt(80);
            right = 1 + random.nextInt(left - 1);
            answer = left - right;
            operator = '-';
        }

        UUID captchaId = UUID.randomUUID();
        Instant expiresAt = Instant.now().truncatedTo(ChronoUnit.MILLIS).plusSeconds(ttlSeconds);
        store.save(captchaId, purpose, Integer.toString(answer), Duration.ofSeconds(ttlSeconds));

        String expression = left + " " + operator + " " + right + " = ?";
        String svg = renderSvg(expression);
        String dataUrl = "data:image/svg+xml;base64,"
                + Base64.getEncoder().encodeToString(svg.getBytes(StandardCharsets.UTF_8));
        return new Challenge(captchaId, dataUrl, expiresAt);
    }

    /**
     * 校验格式并在 Redis 原子消费验证码，无论对错均一次作废。
     * @param purpose 当前接口要求的用途
     * @param rawCaptchaId 客户端提交的题目标识
     * @param rawAnswer 客户端提交的计算结果
     * @throws AuthFailure 格式非法、题目缺失/过期/已消费、用途不匹配或答案错误
     */
    public void verify(CaptchaPurpose purpose, String rawCaptchaId, String rawAnswer) {
        if (!validInputs(rawCaptchaId, rawAnswer)) {
            throw new AuthFailure(INVALID_REQUEST);
        }
        UUID captchaId = UUID.fromString(rawCaptchaId);
        var stored = store.consume(captchaId);
        if (stored == null || stored.purpose() != purpose || !stored.answer().equals(rawAnswer)) {
            throw new AuthFailure(AUTH_CAPTCHA_INVALID);
        }
    }

    /** 检查客户端提交的验证码字段是否满足基本格式。 */
    public static boolean validInputs(String rawCaptchaId, String rawAnswer) {
        return rawCaptchaId != null && rawAnswer != null
                && CAPTCHA_ID_PATTERN.matcher(rawCaptchaId).matches()
                && ANSWER_PATTERN.matcher(rawAnswer).matches();
    }

    private String renderSvg(String expression) {
        var svg = new StringBuilder(1024);
        svg.append("<svg xmlns=\"http://www.w3.org/2000/svg\" width=\"").append(WIDTH)
                .append("\" height=\"").append(HEIGHT)
                .append("\" viewBox=\"0 0 ").append(WIDTH).append(' ').append(HEIGHT).append("\">");
        svg.append("<rect width=\"100%\" height=\"100%\" rx=\"6\" fill=\"#f8fafc\"/>");

        // 背景干扰曲线与噪点，不遮挡主要笔画。
        for (int i = 0; i < 3; i++) {
            int y1 = 8 + random.nextInt(HEIGHT - 16);
            int y2 = 8 + random.nextInt(HEIGHT - 16);
            int cx = 40 + random.nextInt(WIDTH - 80);
            int cy = 4 + random.nextInt(HEIGHT - 8);
            svg.append("<path d=\"M4,").append(y1)
                    .append(" Q").append(cx).append(',').append(cy)
                    .append(' ').append(WIDTH - 4).append(',').append(y2)
                    .append("\" fill=\"none\" stroke=\"#cbd5e1\" stroke-width=\"1.2\" stroke-linecap=\"round\"/>");
        }
        for (int i = 0; i < 14; i++) {
            int cx = 6 + random.nextInt(WIDTH - 12);
            int cy = 6 + random.nextInt(HEIGHT - 12);
            svg.append("<circle cx=\"").append(cx).append("\" cy=\"").append(cy)
                    .append("\" r=\"1\" fill=\"#94a3b8\" opacity=\"0.55\"/>");
        }

        String compact = expression.replace(" ", "");
        double step = (WIDTH - 20.0) / Math.max(1, compact.length());
        for (int i = 0; i < compact.length(); i++) {
            String path = GLYPHS.get(compact.charAt(i));
            if (path == null) {
                continue;
            }
            double x = 10.0 + i * step + (random.nextDouble() * 3.0 - 1.5);
            double y = 13.0 + (random.nextDouble() * 6.0 - 3.0);
            double angle = random.nextDouble() * 24.0 - 12.0;
            double scale = 0.92 + random.nextDouble() * 0.16;
            String color = PALETTE[random.nextInt(PALETTE.length)];
            svg.append(String.format(Locale.ROOT,
                    "<g transform=\"translate(%.1f,%.1f) rotate(%.1f,6,10) scale(%.2f)\">"
                            + "<path d=\"%s\" fill=\"none\" stroke=\"%s\" stroke-width=\"2.2\" "
                            + "stroke-linecap=\"round\" stroke-linejoin=\"round\"/></g>",
                    x, y, angle, scale, path, color));
        }
        svg.append("</svg>");
        return svg.toString();
    }

    /** 签发给前端的算术验证码摘要。 */
    public record Challenge(UUID captchaId, String image, Instant expiresAt) {}
}
