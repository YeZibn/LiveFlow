package com.liveflow.api.auth.captcha.image;

import java.security.SecureRandom;
import java.util.Locale;
import java.util.Map;
import org.springframework.stereotype.Component;

/**
 * 将服务端生成的算式绘制为 SVG 图片。
 *
 * <p>字符轮廓由本类的固定路径提供，不依赖操作系统字体或外部图片服务。
 * 不输出明文 text 元素仅增加直接文本提取的难度；固定字形仍可能被程序识别，
 * 因此图片不能替代取题和认证入口的限流。
 */
@Component
public class CaptchaImageRenderer {
    /** 图片视口大小，单位为 SVG 用户坐标。 */
    private static final int WIDTH = 160;
    /** 验证码画布高度，单位为像素。 */
    private static final int HEIGHT = 48;
    /** 字形使用的固定颜色，避免把外部输入拼接到 SVG 属性。 */
    private static final String[] PALETTE = {"#1e293b", "#0f4c81", "#1b4332", "#4a1d96", "#7c2d12"};

    // 14 个字符在 12x20 局部坐标系下的纯矢量轮廓路径，避免在 SVG 中输出明文 <text>。
    /** 绘制验证码字符所需的字形数据。 */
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

    /** 用于生成背景干扰和每个字形的位置、角度、大小及颜色。 */
    private final SecureRandom random = new SecureRandom();

    /**
     * 绘制 SVG，仅接受算术题所需字符；所有路径均来自固定字形表。
     * @param expression 服务端生成的算式
     * @return SVG 图片文本，不包含正确答案
     * @throws IllegalArgumentException 算式包含字形表未支持的字符
     */
    public String renderSvg(String expression) {
        // 先创建固定大小的画布和浅色背景。
        StringBuilder svg = new StringBuilder(1024);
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

        // 空格只用于算式可读性；绘图时按字符均匀分配横向空间。
        String compact = expression.replace(" ", "");
        double step = (WIDTH - 20.0) / Math.max(1, compact.length());
        for (int i = 0; i < compact.length(); i++) {
            // 只渲染预设路径，不将输入字符原样拼入 SVG。
            String path = GLYPHS.get(compact.charAt(i));
            if (path == null) {
                throw new IllegalArgumentException("算式包含不支持的字符");
            }
            // 对每个字符轻微平移、旋转和缩放，保留人眼可读性。
            double x = 10.0 + i * step + (random.nextDouble() * 3.0 - 1.5);
            double y = 13.0 + (random.nextDouble() * 6.0 - 3.0);
            double angle = random.nextDouble() * 24.0 - 12.0;
            double scale = 0.92 + random.nextDouble() * 0.16;
            String color = PALETTE[random.nextInt(PALETTE.length)];
            // 指定 ROOT 区域，确保小数使用 SVG 所需的小数点格式。
            svg.append(String.format(Locale.ROOT,
                    "<g transform=\"translate(%.1f,%.1f) rotate(%.1f,6,10) scale(%.2f)\">"
                            + "<path d=\"%s\" fill=\"none\" stroke=\"%s\" stroke-width=\"2.2\" "
                            + "stroke-linecap=\"round\" stroke-linejoin=\"round\"/></g>",
                    x, y, angle, scale, path, color));
        }
        svg.append("</svg>");
        return svg.toString();
    }

}
