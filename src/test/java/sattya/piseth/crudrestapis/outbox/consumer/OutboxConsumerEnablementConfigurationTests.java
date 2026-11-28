package sattya.piseth.crudrestapis.outbox.consumer;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import static org.assertj.core.api.Assertions.assertThat;

class OutboxConsumerEnablementConfigurationTests {
    @Test
    void invalidActivationValueFailsClosed() {
        new ApplicationContextRunner().withUserConfiguration(OutboxConsumerEnablementConfiguration.class)
                .withPropertyValues("app.outbox.consumer.enabled=enabled")
                .run(application -> assertThat(application.getStartupFailure())
                        .hasMessage("app.outbox.consumer.enabled must be true or false"));
    }
}