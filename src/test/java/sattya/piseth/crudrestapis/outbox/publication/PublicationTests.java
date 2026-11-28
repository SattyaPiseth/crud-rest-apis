package sattya.piseth.crudrestapis.outbox.publication;

import java.util.UUID;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.assertThat;

class PublicationTests {
    @Test
    void toStringRedactsEventIdentityAndPayload() {
        var event = new Publication(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(),
                "notification.created", 1, "sensitive-payload");

        assertThat(event.toString()).isEqualTo("Publication[redacted]")
                .doesNotContain("sensitive-payload", event.eventId().toString(), event.tenantId().toString());
    }
}