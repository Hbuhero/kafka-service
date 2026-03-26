package hbuhero.dev.kafka_service.service;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.UUID;

@Service
public class StringProducerService {
    static Logger logger = LogManager.getLogger(StringProducerService.class);

    private final KafkaTemplate<String, String> kafkaTemplate;

    public StringProducerService(KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void sendMessage(String topic, String payload) {
        logger.info("Producing to topic: {} JSON data: {}", topic, payload);

        kafkaTemplate.send(topic, UUID.randomUUID().toString(), payload);

        logger.info("Produced to topic: {} JSON data: {}", topic, payload);
    }
}
