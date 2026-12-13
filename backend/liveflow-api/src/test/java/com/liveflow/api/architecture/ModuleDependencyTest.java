package com.liveflow.api.architecture;

import static org.junit.jupiter.api.Assertions.*;

import com.liveflow.LiveFlowApplication;
import com.liveflow.core.room.model.Room;
import com.liveflow.infrastructure.room.mapper.RoomMapper;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Path;
import java.util.spi.ToolProvider;
import org.junit.jupiter.api.Test;

/**
 * 用 JDK 自带的 jdeps 检查生产字节码，覆盖全限定类名和方法参数中的引用。
 * 三个模块各选一个类定位编译产物，测试代码及其集成测试替身不参与检查。
 */
class ModuleDependencyTest {
    /** 检查核心字节码不引用入口层、基础设施或具体中间件。 */
    @Test
    void coreDoesNotDependOnAdapters() throws Exception {
        check(Room.class, "com.liveflow.api.", "com.liveflow.infrastructure.",
                "org.apache.kafka.", "org.springframework.kafka.", "org.springframework.data.redis.",
                "io.lettuce.", "org.springframework.web.", "org.apache.ibatis.");
    }

    /** 验证入口层通过核心契约访问存储能力。 */
    @Test
    void apiDoesNotUseInfrastructureImplementations() throws Exception {
        check(LiveFlowApplication.class, "com.liveflow.infrastructure.",
                "org.springframework.data.redis.", "io.lettuce.", "org.apache.ibatis.");
    }

    /** 检查基础设施不反向编排核心服务，也不声明消费者入口。 */
    @Test
    void infrastructureDoesNotCallServicesOrDeclareKafkaListeners() throws Exception {
        check(RoomMapper.class, "com.liveflow.api.", "org.springframework.kafka.annotation.KafkaListener");
    }

    /** 只检查依赖的类名，不依赖 jdeps 的本地化输出或外部依赖是否在分析路径中。 */
    private static void check(Class<?> moduleClass, String... forbidden) throws Exception {
        Path classes = Path.of(moduleClass.getProtectionDomain().getCodeSource().getLocation().toURI());
        ToolProvider jdeps = ToolProvider.findFirst("jdeps").orElseThrow();
        StringWriter output = new StringWriter();
        PrintWriter writer = new PrintWriter(output);
        int result = jdeps.run(writer, writer, "-verbose:class", "-filter:none", classes.toString());
        assertEquals(0, result, output::toString);
        int checked = 0;
        for (String line : output.toString().lines().toList()) {
            String[] parts = line.trim().split("\\s+");
            if (parts.length < 3 || !parts[0].startsWith("com.liveflow.") || !parts[1].equals("->")) {
                continue;
            }
            checked++;
            String target = parts[2];
            for (String prefix : forbidden) {
                assertFalse(target.startsWith(prefix), line);
            }
            if (parts[0].startsWith("com.liveflow.infrastructure.") && target.startsWith("com.liveflow.core.")) {
                assertFalse(target.contains(".service."), line);
            }
        }
        assertTrue(checked > 0, "未读取到生产类依赖，请检查构建产物");
    }
}
