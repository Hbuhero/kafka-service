package hbuhero.dev.kafka_service.config;

import hbuhero.dev.kafka_service.dto.MessagePayload;
import hbuhero.dev.kafka_service.dto.SecondMessagePayload;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.boot.context.properties.PropertyMapper;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.core.*;
import org.springframework.kafka.support.ProducerListener;
import org.springframework.kafka.support.converter.RecordMessageConverter;
import org.springframework.kafka.support.serializer.JsonSerializer;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;


@Configuration
@EnableKafka

/*
  This class contains 2 ways of creating ProducerFactory and their corresponding KafkaTemplate
  1. By using Spring autoconfiguration to create default ProducerFactory and KafkaTemplate beans (Simply comment whole file)
  2. By using registered beans and explicitly specifying producer configuration (Comment from line 96)
  3. Combination of the first 2 approach by injecting an appropriate ProducerFactory and configurationOverides to dynamically create
     a needed KafkaTemplate (Comment from line 41-95)
 */
public class KafkaProducerConfig {

    @Value("${spring.kafka.bootstrap-servers:localhost:9092}")
    private String bootstrapServers;

    @Value("${spring.kafka.consumer.group-id:shamba-bora-group}")
    private String groupId;


//    /**
//     * JSON ProducerFactory by defining configuration properties.
//     * Spring does not auto create default DefaultKafkaProducerFactory
//     */
//    @Bean
//    public ProducerFactory<String, MessagePayload> kafkaProducerFactory() {
//        Map<String, Object> configProps = new HashMap<>();
//        configProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
//        configProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
//        configProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
//        configProps.put(ProducerConfig.ACKS_CONFIG, "all");
//        configProps.put(ProducerConfig.RETRIES_CONFIG, 3);
//        configProps.put(ProducerConfig.LINGER_MS_CONFIG, 1);
//        configProps.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
//        configProps.put(ProducerConfig.BATCH_SIZE_CONFIG, 16384);
//        configProps.put(ProducerConfig.BUFFER_MEMORY_CONFIG, 33554432);
//        return new DefaultKafkaProducerFactory<>(configProps);
//    }
//
//    /**
//     * JSON KafkaTemplate using the JSON ProducerFactory from
//     * {@link #kafkaProducerFactory()}
//     */
//    @Bean
//    public KafkaTemplate<String, MessagePayload> kafkaTemplate() {
//        return new KafkaTemplate<>(kafkaProducerFactory());
//    }
//
//    /**
//     * String ProducerFactory by defining configuration properties.
//     * Spring does not auto create default DefaultKafkaProducerFactory
//     */
//    @Bean
//    public ProducerFactory<String, String> stringKafkaProducerFactory() {
//        Map<String, Object> configProps = new HashMap<>();
//        configProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
//        configProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
//        configProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
//        configProps.put(ProducerConfig.ACKS_CONFIG, "all");
//        configProps.put(ProducerConfig.RETRIES_CONFIG, 3);
//        configProps.put(ProducerConfig.LINGER_MS_CONFIG, 1);
//        configProps.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
//        configProps.put(ProducerConfig.BATCH_SIZE_CONFIG, 16384);
//        configProps.put(ProducerConfig.BUFFER_MEMORY_CONFIG, 33554432);
//        return new DefaultKafkaProducerFactory<>(configProps);
//    }
//
//    /**
//     * JSON KafkaTemplate using the JSON ProducerFactory from
//     * {@link #kafkaProducerFactory()}
//     */
//    @Bean
//    public KafkaTemplate<String, String> stringKafkaTemplate() {return new KafkaTemplate<>(stringKafkaProducerFactory());}


    /**
     * JSON KafkaTemplate with base configuration using
     * {@link #createKafkaTemplate(ProducerFactory, ProducerListener, ObjectProvider, KafkaProperties, Map)}
     */
    @Bean
    public KafkaTemplate<String, MessagePayload> messagePayloadKafkaTemplate(
            ProducerFactory<String, MessagePayload> producerFactory,
            ProducerListener<Object, Object> kafkaProducerListener,
            ObjectProvider<RecordMessageConverter> messageConverter,
            KafkaProperties properties
    ) {
        return createKafkaTemplate(producerFactory, kafkaProducerListener, messageConverter, properties, Collections.emptyMap());
    }

    @Bean
    public KafkaTemplate<String, SecondMessagePayload> secondMessagePayloadKafkaTemplate(
            ProducerFactory<String, SecondMessagePayload> producerFactory,
            ProducerListener<Object, Object> kafkaProducerListener,
            ObjectProvider<RecordMessageConverter> messageConverter,
            KafkaProperties properties
    ) {
        return createKafkaTemplate(producerFactory, kafkaProducerListener, messageConverter, properties, Collections.emptyMap());
    }

    /**
     * String KafkaTemplate with overridden VALUE_SERIALIZER_CLASS_CONFIG using
     * {@link #createKafkaTemplate(ProducerFactory, ProducerListener, ObjectProvider, KafkaProperties, Map)}
     */
    @Bean
    public KafkaTemplate<String, String> stringKafkaTemplate(
            ProducerFactory<String, String> producerFactory,
            ProducerListener<Object, Object> kafkaProducerListener,
            ObjectProvider<RecordMessageConverter> messageConverter,
            KafkaProperties properties
    ) {
        Map<String, Object> configurationOverrides = new HashMap<>();
        configurationOverrides.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);

        return createKafkaTemplate(producerFactory, kafkaProducerListener, messageConverter, properties, configurationOverrides);
    }

    /**
     *  Create template with base producer factory and configuration overrides.
     *  This uses both application properties approach with bean configuration
     */
    private <T> KafkaTemplate<String, T> createKafkaTemplate(
            ProducerFactory<String, T> kafkaProducerFactory,
            ProducerListener<Object, Object> kafkaProducerListener,
            ObjectProvider<RecordMessageConverter> messageConverter,
            KafkaProperties properties,
            Map<String, Object> configurationOverrides
    ) {

        KafkaTemplate<String, T> kafkaTemplate = new KafkaTemplate<>(kafkaProducerFactory, configurationOverrides);

        PropertyMapper map = PropertyMapper.get().alwaysApplyingWhenNonNull();

        /*
          Sets message converter if exactly one bean exists.
          Enables using Spring's Message<?> API with headers instead of raw ProducerRecords.
         */
        messageConverter.ifUnique(kafkaTemplate::setMessageConverter);

        /*
          Registers callback for send success/failure events.
          Enables centralized logging, metrics collection, and error handling.
          Without this: failures are silent unless explicitly handled per call.
         */
        map.from(kafkaProducerListener).to(((KafkaTemplate) kafkaTemplate)::setProducerListener);

        /*
          Sets default topic for convenience methods.
          Allows to send(key, value) without specifying topic each time.
          Without this: topic must be provided in every send() call.
         */
        map.from(properties.getTemplate().getDefaultTopic()).to(kafkaTemplate::setDefaultTopic);

        /*
          Sets transaction ID prefix for transactional producers.
          Required for exactly-once semantics. Spring appends unique suffix per instance.
          Without this: transactional sends fail. Non-transactional templates unaffected.
         */
        map.from(properties.getTemplate().getTransactionIdPrefix())
                .to(kafkaTemplate::setTransactionIdPrefix);

        /*
          Enables Spring Observability integration.
          Automatically instruments template with:
          - Micrometer metrics (send count, latency, errors)
          - Distributed tracing (OpenTelemetry/Zipkin spans)
          Without this: no automatic metrics or tracing - manual implementation required.
         */
        map.from(properties.getTemplate().isObservationEnabled()).to(kafkaTemplate::setObservationEnabled);
        return kafkaTemplate;
    }
}
