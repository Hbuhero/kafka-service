package hbuhero.dev.kafka_service.service;

import hbuhero.dev.kafka_service.dto.MessagePayload;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class ProducerService {
    static Logger logger = LogManager.getLogger(ProducerService.class);

    private final KafkaTemplate<String, MessagePayload> kafkaTemplate;


    public ProducerService(KafkaTemplate<String, MessagePayload> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void sendMessage(String topic, MessagePayload message) {
        logger.info("Producing to topic: {} JSON data: {}", topic, message);

        kafkaTemplate.send(topic, message.getEventId(), message);

        logger.info("Produced to topic: {} JSON data: {}", topic, message);
    }
}
