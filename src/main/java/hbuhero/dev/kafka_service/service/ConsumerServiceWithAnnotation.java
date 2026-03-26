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
            concurrency = "4",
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
//                    "spring.json.trusted.packages=hbuhero.dev.kafka_service.dto.SecondMessagePayload",
                    "spring.json.value.default.type=hbuhero.dev.kafka_service.dto.SecondMessagePayload",
                    "value.deserializer=org.springframework.kafka.support.serializer.JsonDeserializer"
            },
            containerFactory = "secondMessagePayloadKafkaListenerContainerFactory"
    )
    public void consume(SecondMessagePayload messagePayload, @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
        logger.info("Consumed from topic: {} in json format: {}", topic, messagePayload);
    }

    @KafkaListener(
            topics = {"test-json-messages", "test-second-json-messages"},
            id = "consumerServiceWithAnnotationCombined",
            groupId = "combined-json-consumer",
            idIsGroup = false
    )
    public void consume(Object message, @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
        logger.info("Consumed from topic: {} in json format: {} by combined", topic, message);
    }

    // test for json value but different body
    // for json consumer it was important to include trusted packages
    // for different json bodies we must specify the mapping to map the json to a certain object
    // this is by spring.json.value.default.type(fallback) or spring.json.type.mapping(actual config)

    // know what is crucial for a consumer to work well
    // common de/serializer classes available

    // adding another consumer with different group id and same topics(with existing consumer groups) will fan out the topic messages
    // this will make a single message consumed twice. Kafka does not load balance between consumers hence that configuration cant work
    // if the original consumer is down

    // concurrency == parallelism
    // a topic can have multiple partition. Lets have a scenario where a topic has 4 consumers.
    // If a consumer group is one, it will consume all the messages in the topic's partition. C1 -> P1..4

    // if the consumer listener has concurrency of 2, meaning has 2 consumer instances, the topic's partition will be divided among them
    // C1 -> P1:2, C2 -> P3:4
    // This is true if there are equal number of consumer and partitions i.e each consumer will have 1 partition

    // In case the consumers are more than the number of partition, Kafka cannot assign more than one consumer per partition.
    // So effective max concurrency = number of partitions. The other instances will be inactive/
}
