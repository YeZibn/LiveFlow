package com.liveflow.api.auth.controller;

import com.liveflow.api.auth.exception.CaptchaInvalidException;

import com.liveflow.core.auth.captcha.model.CaptchaPurpose;
import com.liveflow.core.auth.captcha.service.CaptchaService;
import com.liveflow.infrastructure.auth.captcha.image.CaptchaImageRenderer;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.UUID;
import org.springframework.context.annotation.Profile;
import org.springframework.http.HttpHeaders;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * 验证码 HTTP 入口。
 *
 * <p>浏览器先通过本接口获取题目 ID 和图片，再将 ID 与答案提交到登录或注册接口。
 * 正确答案保存在共享 Redis 中，响应不包含明文算式或答案。
 * 当前取题尚无限流，图片仅作为轻量防刷门槛。
 */
@RestController
@RequestMapping("/api/v1/auth")
@Profile("redis")
public class CaptchaController {
    /** 生成算式并将答案存入共享存储。 */
    private final CaptchaService captchaService;
    /** 将服务端算式绘制成图片。 */
    private final CaptchaImageRenderer captchaImageRenderer;

    /**
     * Spring 创建 Controller 时注入出题服务和图片生成器。
     * @param captchaService 出题和校验服务
     * @param captchaImageRenderer 算式图片生成器
     */
    public CaptchaController(CaptchaService captchaService, CaptchaImageRenderer captchaImageRenderer) {
        this.captchaService = captchaService;
        this.captchaImageRenderer = captchaImageRenderer;
    }

    /**
     * 签发指定用途的验证码。图片为内置字形绘制的 SVG data URL。
     * @param purpose login 或 register
     * @return 题目 ID、图片和从存储写入起计算的有效秒数
     */
    @GetMapping("/captcha")
    public ResponseEntity<CaptchaResponse> issue(@RequestParam String purpose) {
        // 外部接口只接受固定的小写用途，避免将任意字符串作为业务用途。
        CaptchaPurpose target = switch (purpose) {
            case "login" -> CaptchaPurpose.LOGIN;
            case "register" -> CaptchaPurpose.REGISTER;
            default -> throw new CaptchaInvalidException();
        };
        // issue 先生成题目，再将用途和答案写入 Redis；无法确认写入时抛出异常。
        CaptchaService.CaptchaChallenge challenge = captchaService.issue(target);
        // 算式仅传给服务端绘图组件，不放入 JSON 响应。
        String svg = captchaImageRenderer.renderSvg(challenge.expression());
        // 将 SVG 字节编码为 data URL，前端可以直接放入 img 元素的 src。
        // Base64 只是编码，不提供加密或防止图片识别的能力。
        String image = "data:image/svg+xml;base64,"
                + Base64.getEncoder().encodeToString(svg.getBytes(StandardCharsets.UTF_8));
        // 图片和题目只用于本次验证，避免浏览器或中间缓存复用旧响应。
        return ResponseEntity.ok().header(HttpHeaders.CACHE_CONTROL, "no-store")
                .body(new CaptchaResponse(challenge.captchaId(), image, CaptchaService.VALIDITY_SECONDS));
    }

    /**
     * 交给浏览器的题目信息，不包含正确答案。
     * @param captchaId 提交答案时使用的题目 ID
     * @param image SVG 图片的 data URL
     * @param expiresInSeconds 从 Redis 写入时开始计算的有效时长，不是响应后的剩余时间
     */
    public record CaptchaResponse(UUID captchaId, String image, int expiresInSeconds) {}
}
