package com.liveflow.infrastructure.message;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.errors.TopicExistsException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

/** 校验 accepted 业务 Topic 并统一协调弹幕 Kafka 组件的生命周期。 */
@Component
public final class RoomKafkaRuntime implements SmartLifecycle {
    private static final Logger LOG = LoggerFactory.getLogger(RoomKafkaRuntime.class);
    private static final String RETENTION = "259200000";
    private final RoomKafkaSettings settings;
    private final RoomMessageTopology topology;
    private final RoomKafkaProducer producer;
    private final RoomKafkaConsumerGroupRuntime consumers;
    private final RoomKafkaMaintenanceScheduler maintenance;
    private volatile boolean running;

    RoomKafkaRuntime(RoomKafkaSettings settings, RoomMessageTopology topology, RoomKafkaProducer producer,
            RoomKafkaConsumerGroupRuntime consumers, RoomKafkaMaintenanceScheduler maintenance) {
        this.settings = settings;
        this.topology = topology;
        this.producer = producer;
        this.consumers = consumers;
        this.maintenance = maintenance;
    }

    /**
     * 按依赖顺序启动 Kafka 组件：
     * 1. 校验或自动创建 accepted 业务主题（核对分区数、副本数、min.insync.replicas 与保留策略）。
     * 2. 初始化幂等生产者，再启动广播/历史两个消费组与历史过期清理调度。
     * 3. 全部就绪后最后开放生产入口；任意一步失败时逆序清理已打开资源并保留原始异常。
     */
    @Override
    public synchronized void start() {
        if (!settings.enabled || running) return;
        try {
            configureTopics();
            producer.prepare();
            consumers.start();
            maintenance.start();
            producer.openAdmission();
            running = true;
        } catch (Exception failure) {
            stopComponents(failure);
            if (failure instanceof InterruptedException) Thread.currentThread().interrupt();
            throw new IllegalStateException("弹幕 Kafka 运行时初始化失败", failure);
        }
    }

    @Override
    public int getPhase() {
        return 0;
    }

    @Override
    public synchronized void stop() {
        if (running) stopComponents(null);
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    /**
     * 优雅停机：先关闭生产入口与定时清理任务，再依次关闭生产者与双消费组（主动离组加速分区再平衡）。
     * 任一组件关闭异常仅记录日志或附加为 suppressed 异常，不中断其余资源清理。
     */
    private void stopComponents(Exception startFailure) {
        running = false;
        producer.closeAdmission();
        maintenance.stop();
        cleanup("生产者", producer::stop, startFailure);
        cleanup("消费组", consumers::stop, startFailure);
    }

    private static void cleanup(String component, Runnable action, Exception startFailure) {
        try {
            action.run();
        } catch (RuntimeException closeFailure) {
            if (startFailure != null && closeFailure != startFailure) startFailure.addSuppressed(closeFailure);
            LOG.warn("弹幕 Kafka 组件关闭失败 component={}", component, closeFailure);
        }
    }

    /** @throws Exception 创建主题失败或现有主题配置与本实例设置不一致 */
    void configureTopics() throws Exception {
        List<String> topics = List.of(topology.topic("accepted"));
        int expectedPartitions = topology.partitions();
        try (Admin admin = Admin.create(settings.base)) {
            Set<String> existing = admin.listTopics().names().get(5, TimeUnit.SECONDS);
            var missing = topics.stream().filter(name -> !existing.contains(name))
                    .map(name -> new NewTopic(name, expectedPartitions, settings.replicas).configs(topicConfig())).toList();
            if (!missing.isEmpty()) {
                for (var result : admin.createTopics(missing).values().values()) {
                    try {
                        result.get(8, TimeUnit.SECONDS);
                    } catch (java.util.concurrent.ExecutionException failure) {
                        if (!(failure.getCause() instanceof TopicExistsException)) throw failure;
                    }
                }
            }
            var descriptions = admin.describeTopics(topics).allTopicNames().get(8, TimeUnit.SECONDS);
            var resources = topics.stream().map(name -> new ConfigResource(ConfigResource.Type.TOPIC, name)).toList();
            var configs = admin.describeConfigs(resources).all().get(8, TimeUnit.SECONDS);
            for (var resource : resources) {
                var partitions = descriptions.get(resource.name()).partitions();
                if (partitions.size() != expectedPartitions
                        || partitions.stream().anyMatch(p -> p.replicas().size() != settings.replicas)) {
                    throw new IllegalStateException("弹幕主题分区或副本配置不符 " + resource.name());
                }
                topicConfig().forEach((key, expected) -> {
                    String actual = configs.get(resource).get(key).value();
                    boolean matches = actual.equals(expected) || (key.equals(TopicConfig.CLEANUP_POLICY_CONFIG)
                            && Set.of(actual.split(",")).equals(Set.of(expected.split(","))));
                    if (!matches) throw new IllegalStateException("弹幕主题配置不符 " + resource.name() + " " + key);
                });
            }
        }
    }

    private Map<String, String> topicConfig() {
        return Map.of(TopicConfig.CLEANUP_POLICY_CONFIG, "delete",
                TopicConfig.RETENTION_MS_CONFIG, RETENTION,
                TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, Integer.toString(settings.minIsr),
                TopicConfig.UNCLEAN_LEADER_ELECTION_ENABLE_CONFIG, "false");
    }
}
