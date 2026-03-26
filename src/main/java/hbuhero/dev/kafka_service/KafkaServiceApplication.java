package hbuhero.dev.kafka_service;

import hbuhero.dev.kafka_service.dto.MessagePayload;
import hbuhero.dev.kafka_service.dto.SecondMessagePayload;
import hbuhero.dev.kafka_service.service.ProducerService;
import hbuhero.dev.kafka_service.service.SecondMessagePayloadProducerService;
import hbuhero.dev.kafka_service.service.StringProducerService;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.UUID;

@SpringBootApplication
@RestController
public class KafkaServiceApplication {

    public KafkaServiceApplication(ProducerService producerService, StringProducerService service, SecondMessagePayloadProducerService secondMessagePayloadProducerService) {
        this.producerService = producerService;
        this.service = service;
        this.secondMessagePayloadProducerService = secondMessagePayloadProducerService;
    }

    public static void main(String[] args) {
		SpringApplication.run(KafkaServiceApplication.class, args);
	}

	static Logger logger = LogManager.getLogger(KafkaServiceApplication.class);

	private final ProducerService producerService;
	private final StringProducerService service;
	private final SecondMessagePayloadProducerService secondMessagePayloadProducerService;

	@GetMapping("/produce")
	public ResponseEntity<?> produce(@RequestBody String payload) {
		logger.info("Accepted Request");

		MessagePayload messagePayload = new MessagePayload(UUID.randomUUID().toString(), "PRODUCE", payload, Instant.now(), "kafka-service");
		producerService.sendMessage("test-json-messages", messagePayload);

		return new ResponseEntity<>("sent successfully", HttpStatus.OK);

	}

	@GetMapping("/produce/string")
	public ResponseEntity<?> produceString(@RequestBody String payload) {
		logger.info("Accepted Request");

		service.sendMessage("test-string-messages", payload);

		return new ResponseEntity<>("sent successfully", HttpStatus.OK);

	}

	@GetMapping("/produce-second-json-message")
	public ResponseEntity<?> produceSecond(@RequestBody String payload) {
		logger.info("Accepted Request");

		SecondMessagePayload messagePayload = new SecondMessagePayload(UUID.randomUUID().toString(), "PRODUCE", payload, Instant.now(), "kafka-service");
		secondMessagePayloadProducerService.sendMessage("test-second-json-messages", messagePayload);

		return new ResponseEntity<>("sent successfully", HttpStatus.OK);

	}

}
