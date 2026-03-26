package hbuhero.dev.kafka_service.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import java.time.Instant;
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class MessagePayload {
    private String eventId;
    private String eventType;
    private String payload;
    private Instant timestamp;
    private String source;
}
