package com.example.orderpipeline.events;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.util.Optional;

/**
 * Converts envelopes to and from JSON. Kafka values are plain strings so that a message moved to the
 * dead-letter topic keeps its exact bytes and can be replayed unchanged.
 */
public class EventCodec {

    private final ObjectMapper mapper = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);

    public String serialize(EventEnvelope<?> envelope) {
        try {
            return mapper.writeValueAsString(envelope);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Cannot serialize event " + envelope.eventId(), e);
        }
    }

    public <T> EventEnvelope<T> deserialize(String json, Class<T> payloadType) {
        EventEnvelope<T> envelope;
        try {
            var type = mapper.getTypeFactory().constructParametricType(EventEnvelope.class, payloadType);
            envelope = mapper.readValue(json, type);
        } catch (JsonProcessingException | IllegalArgumentException e) {
            throw new MalformedEventException("Event is not valid JSON for " + payloadType.getSimpleName(), e);
        }
        if (envelope == null || envelope.eventId() == null || envelope.correlationId() == null
                || envelope.payload() == null) {
            throw new MalformedEventException("Event is missing eventId, correlationId or payload");
        }
        return envelope;
    }

    /** Best-effort lookup used to populate logging context before the event is fully parsed. */
    public Optional<String> correlationIdOf(String json) {
        if (json == null) {
            return Optional.empty();
        }
        try {
            JsonNode node = mapper.readTree(json).get("correlationId");
            return node == null || node.isNull() ? Optional.empty() : Optional.of(node.asText());
        } catch (JsonProcessingException e) {
            return Optional.empty();
        }
    }
}
