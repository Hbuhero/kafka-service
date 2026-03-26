package hbuhero.dev.kafka_service.service;

import hbuhero.dev.kafka_service.dto.SecondMessagePayload;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class SecondMessagePayloadProducerService {
    private final Logger logger = LogManager.getLogger(SecondMessagePayloadProducerService.class);

    private final KafkaTemplate<String, SecondMessagePayload> kafkaTemplate;

    public SecondMessagePayloadProducerService(KafkaTemplate<String, SecondMessagePayload> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void sendMessage(String topic, SecondMessagePayload message) {
        logger.info("Producing to topic: {} JSON data: {}", topic, message);

        kafkaTemplate.send(topic, message.getEventId(), message);

        logger.info("Produced to topic: {} JSON data: {}", topic, message);
    }
}
