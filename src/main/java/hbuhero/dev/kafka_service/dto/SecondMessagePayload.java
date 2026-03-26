package hbuhero.dev.kafka_service.dto;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class SecondMessagePayload {
    private String eventId;
    private String eventType;
    private String payload;
    private Instant timestamp;
    private String source;
}
