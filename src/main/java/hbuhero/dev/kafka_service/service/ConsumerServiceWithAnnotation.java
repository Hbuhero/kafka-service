package hbuhero.dev.kafka_service.service;

import hbuhero.dev.kafka_service.dto.MessagePayload;
import hbuhero.dev.kafka_service.dto.SecondMessagePayload;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

@Component
public class ConsumerServiceWithAnnotation {

    private static final Logger logger = LogManager.getLogger(ConsumerServiceWithAnnotation.class);

    @KafkaListener(
            topics = "test-json-messages",
            id = "consumerServiceWithAnnotationJson",
            groupId = "json-consumer",
            idIsGroup = false,
            concurrency = "3",
            properties = {
//                    "key.deserializer=org.springframework.kafka.support.serializer.StringDeserializer",
                    "value.deserializer=org.springframework.kafka.support.serializer.JsonDeserializer"
            }
    )
    public void consume(MessagePayload messagePayload, @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
        logger.info("Consumed from topic: {} in json format: {}", topic, messagePayload);
    }

    @KafkaListener(
            topics = "test-string-messages",
            id = "consumerServiceWithAnnotationString",
            groupId = "string-consumer",
            idIsGroup = false,
            properties = {
//                    "key.deserializer=org.springframework.kafka.support.serializer.StringDeserializer",
                    "value.deserializer=org.apache.kafka.common.serialization.StringDeserializer"
            }
    )
    public void consume(String messagePayload, @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
        logger.info("Consumed from topic: {} in json format: {}", topic, messagePayload);
    }

    @KafkaListener(
            topics = "test-second-json-messages",
            id = "consumerServiceWithAnnotationSecondJson",
            groupId = "second-json-consumer",
            idIsGroup = false,
            properties = {
//                    "key.deserializer=org.springframework.kafka.support.serializer.StringDeserializer",
                    "spring.json.value.default.type=hbuhero.dev.kafka_service.dto.SecondMessagePayload",
                    "value.deserializer=org.springframework.kafka.support.serializer.JsonDeserializer"
            },
            containerFactory = "secondMessagePayloadKafkaListenerContainerFactory"
    )
    public void consume(SecondMessagePayload messagePayload, @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
        logger.info("Consumed from topic: {} in json format: {}", topic, messagePayload);
    }

    @KafkaListener(
            topics = {"test-json-messages"},
            id = "consumerServiceWithAnnotationCombined",
            groupId = "combined-json-consumer",
            idIsGroup = false
    )
    public void consume(Object message, @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
        logger.info("Consumed from topic: {} in json format: {} by combined", topic, message);
    }

}
