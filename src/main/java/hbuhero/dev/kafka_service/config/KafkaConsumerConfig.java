package hbuhero.dev.kafka_service.config;

import hbuhero.dev.kafka_service.dto.MessagePayload;
import hbuhero.dev.kafka_service.dto.SecondMessagePayload;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.kafka.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.boot.autoconfigure.kafka.DefaultKafkaConsumerFactoryCustomizer;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.boot.ssl.SslBundles;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.ContainerCustomizer;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;

import java.util.HashMap;
import java.util.Map;

@Configuration
public class KafkaConsumerConfig {
    /**
     * We will configure consumers in 2 ways using: Annotation(see in service folder) and Beans(below)
     * Both ways use KafkaListener annotation, where with annotation the configs are bundled in the @KafkaListener annotation
     * while with beans, the configs are put as configurationOverrides and @KafkaListeners only uses the containerFactory(use bean names defined) field
     * to include all settings
     */

    private final KafkaProperties kafkaProperties;

    public KafkaConsumerConfig(KafkaProperties kafkaProperties) {
        this.kafkaProperties = kafkaProperties;
    }

    // string consumer factory
    @Bean
    public DefaultKafkaConsumerFactory<String, String> stringKafkaConsumerFactory(ObjectProvider<DefaultKafkaConsumerFactoryCustomizer> customizers, ObjectProvider<SslBundles> sslBundles) {
        Map<String, Object> configurationOverrides = new HashMap<>();
        configurationOverrides.put(ConsumerConfig.GROUP_ID_CONFIG, "string-consumer");
        configurationOverrides.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringDeserializer");
        return createKafkaConsumerFactory(customizers, sslBundles, configurationOverrides);
    }

    // string container factory
    @Bean
    public ConcurrentKafkaListenerContainerFactory<Object, Object> stringKafkaListenerContainerFactory(
            ConcurrentKafkaListenerContainerFactoryConfigurer configurer,
            ConsumerFactory<String, String> stringKafkaConsumerFactory,
            ObjectProvider<ContainerCustomizer<Object, Object, ConcurrentMessageListenerContainer<Object, Object>>> kafkaContainerCustomizer
    ) {
        return createKafkaListenerContainerFactory(configurer, stringKafkaConsumerFactory, kafkaContainerCustomizer);
    }

    // json consumer factory
    @Bean
    public DefaultKafkaConsumerFactory<String, MessagePayload> jsonKafkaConsumerFactory(ObjectProvider<DefaultKafkaConsumerFactoryCustomizer> customizers, ObjectProvider<SslBundles> sslBundles) {
        Map<String, Object> configurationOverrides = new HashMap<>();
        configurationOverrides.put(ConsumerConfig.GROUP_ID_CONFIG, "json-consumer");
        configurationOverrides.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, "org.springframework.kafka.support.serializer.JsonDeserializer");
        configurationOverrides.put("spring.json.value.default.type", "hbuhero.dev.kafka_service.dto.MessagePayload");
        return createKafkaConsumerFactory(customizers, sslBundles, configurationOverrides);
    }

    // json container factory
    @Bean
    public ConcurrentKafkaListenerContainerFactory<Object, Object> jsonKafkaListenerContainerFactory(
            ConcurrentKafkaListenerContainerFactoryConfigurer configurer,
            ConsumerFactory<String, MessagePayload> jsonKafkaConsumerFactory,
            ObjectProvider<ContainerCustomizer<Object, Object, ConcurrentMessageListenerContainer<Object, Object>>> kafkaContainerCustomizer
    ) {
        return createKafkaListenerContainerFactory(configurer, jsonKafkaConsumerFactory, kafkaContainerCustomizer);

    }

    // second json consumer factory
    @Bean
    public DefaultKafkaConsumerFactory<String, SecondMessagePayload> secondMessagePayloadDefaultKafkaConsumerFactory(
            ObjectProvider<DefaultKafkaConsumerFactoryCustomizer> customizers,
            ObjectProvider<SslBundles> sslBundles
    ) {
        Map<String, Object> configurationOverrides = new HashMap<>();
        configurationOverrides.put(ConsumerConfig.GROUP_ID_CONFIG, "second-json-consumer");
        configurationOverrides.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, "org.springframework.kafka.support.serializer.JsonDeserializer");
        configurationOverrides.put("spring.json.value.default.type", "hbuhero.dev.kafka_service.dto.SecondMessagePayload");
        return createKafkaConsumerFactory(customizers, sslBundles, configurationOverrides);
    }

    // second json container factory
    @Bean
    public ConcurrentKafkaListenerContainerFactory<Object, Object> secondMessagePayloadKafkaListenerContainerFactory(
            ConcurrentKafkaListenerContainerFactoryConfigurer configurer,
            ConsumerFactory<String, SecondMessagePayload> jsonKafkaConsumerFactory,
            ObjectProvider<ContainerCustomizer<Object, Object, ConcurrentMessageListenerContainer<Object, Object>>> kafkaContainerCustomizer
    ) {
        return createKafkaListenerContainerFactory(configurer, jsonKafkaConsumerFactory, kafkaContainerCustomizer);
    }

    /**
     * Generic method for creating consumer factory. Used to create KafkaConsumer instances with low level configs: ssl, bootstrap-servers, etc
     * @param customizers
     * @param sslBundles
     * @param configurationOverrides, configuration overrides where needed.
     * @return DefaultKafkaConsumerFactory<String, T>
     *
     */
    public <T> DefaultKafkaConsumerFactory<String, T> createKafkaConsumerFactory(
            ObjectProvider<DefaultKafkaConsumerFactoryCustomizer> customizers,
            ObjectProvider<SslBundles> sslBundles,
            Map<String, Object> configurationOverrides
    ) {
        Map<String, Object> properties = this.kafkaProperties.buildConsumerProperties(sslBundles.getIfAvailable());
        properties.putAll(configurationOverrides);
        DefaultKafkaConsumerFactory<String, T> factory = new DefaultKafkaConsumerFactory<>(properties);
        // This part is important. Without the next line your Kafka client side metrics will not be exposed!
        customizers.orderedStream().forEach((customizer) -> customizer.customize(factory));
        return factory;
    }

    /**
     * Generic method for creating container factory. Used to create listener containers.
     * @param configurer
     * @param kafkaConsumerFactory
     * @param kafkaContainerCustomizer
     * @return ConcurrentKafkaListenerContainerFactory
     */
    public <T> ConcurrentKafkaListenerContainerFactory<Object, Object> createKafkaListenerContainerFactory(
            ConcurrentKafkaListenerContainerFactoryConfigurer configurer,
            ConsumerFactory<String, T> kafkaConsumerFactory,
            ObjectProvider<ContainerCustomizer<Object, Object, ConcurrentMessageListenerContainer<Object, Object>>> kafkaContainerCustomizer
    ) {
        ConcurrentKafkaListenerContainerFactory<Object, Object> factory = new ConcurrentKafkaListenerContainerFactory<>();
//        factory.setConcurrency(3); // Set concurrent consumer threads
        configurer.configure(factory, (ConsumerFactory) kafkaConsumerFactory);
        kafkaContainerCustomizer.ifAvailable(factory::setContainerCustomizer);
        return factory;
    }



}
