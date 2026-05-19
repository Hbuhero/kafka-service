package hbuhero.dev.kafka_service.config;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;

@Configuration
@Slf4j
public class KafkaTopicConfig {

    @Value("${kafka.topic.default-retention-ms}")
    public Long DEFAULT_RETENTION_MS;

    @Value("${kafka.topic.default-partitions}")
    private int DEFAULT_PARTITION;

    @Value("${kafka.topic.default-replicas}")
    private int DEFAULT_REPLICAS;

    /**
     * Create topics with 1 day retention (standard retention policy)
     */
    @Bean
    public KafkaAdmin.NewTopics createTopics() {
        return new KafkaAdmin.NewTopics(
                // All topics use 1 day retention (86400000ms = 24 hours)
                createTopicWithRetention("test-string-messages", DEFAULT_PARTITION, DEFAULT_REPLICAS, DEFAULT_RETENTION_MS),
                createTopicWithRetention("test-second-json-messages", DEFAULT_PARTITION, DEFAULT_REPLICAS, DEFAULT_RETENTION_MS),
                createTopicWithRetention("test-json-messages", DEFAULT_PARTITION, DEFAULT_REPLICAS, DEFAULT_RETENTION_MS),
                createTopicWithRetention("dead-letter-queue", DEFAULT_PARTITION, DEFAULT_REPLICAS, DEFAULT_RETENTION_MS)
        );
    }


    private NewTopic createTopicWithRetention(String name, int partitions, int replicas, Long retentionMs) {
        return TopicBuilder.name(name)
                .partitions(partitions)
                .replicas(replicas)
//                .config(TopicConfig.RETENTION_MS_CONFIG, retentionMs.toString())
//                .config(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_DELETE)
//                .config(TopicConfig.COMPRESSION_TYPE_CONFIG, "snappy")
//                .config(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, "1")
                .build();
    }

    /**
     * Create topic with conditional property.
     * This approach uses a custom property in application.properties
     */
    @Bean
    @ConditionalOnProperty(name = "kafka.producer.string.enabled", havingValue = "true")
    public NewTopic stringTopic() {
        return createTopicWithRetention("stock-topic", DEFAULT_PARTITION, DEFAULT_REPLICAS, DEFAULT_RETENTION_MS);

    }

}
