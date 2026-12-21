package com.example.orderpipeline.events;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.math.BigDecimal;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class EventCodecTest {

    private final EventCodec codec = new EventCodec();

    @Test
    void roundTripPreservesEnvelopeAndPayload() {
        var payload = new OrderCreated(UUID.randomUUID(), "customer-1", new BigDecimal("19.99"));
        var original = EventEnvelope.create("corr-1", payload);

        var restored = codec.deserialize(codec.serialize(original), OrderCreated.class);

        assertThat(restored).isEqualTo(original);
        assertThat(restored.schemaVersion()).isEqualTo(EventEnvelope.CURRENT_SCHEMA_VERSION);
    }

    @Test
    void invalidJsonIsMalformed() {
        assertThatThrownBy(() -> codec.deserialize("not json", OrderCreated.class))
                .isInstanceOf(MalformedEventException.class);
    }

    @Test
    void missingEventIdIsMalformed() {
        var json = "{\"correlationId\":\"c\",\"schemaVersion\":1,\"payload\":{\"orderId\":\"" + UUID.randomUUID() + "\"}}";

        assertThatThrownBy(() -> codec.deserialize(json, PaymentCompleted.class))
                .isInstanceOf(MalformedEventException.class);
    }

    @Test
    void correlationIdIsReadableEvenWhenPayloadIsInvalid() {
        var json = "{\"correlationId\":\"corr-9\",\"payload\":\"garbage\"}";

        assertThat(codec.correlationIdOf(json)).contains("corr-9");
        assertThat(codec.correlationIdOf("not json")).isEmpty();
    }
}
