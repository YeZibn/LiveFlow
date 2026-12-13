package com.liveflow;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/** 启动应用并从根包扫描 API、核心服务及基础设施组件。 */
@SpringBootApplication
public class LiveFlowApplication {

    /** 将启动参数交给 Spring Boot，按启用的配置加载相应实现。 */
    public static void main(String[] args) {
        SpringApplication.run(LiveFlowApplication.class, args);
    }
}
