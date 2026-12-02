package sattya.piseth.crudrestapis.outbox.consumer;

import org.springframework.beans.factory.config.BeanFactoryPostProcessor;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;

@Configuration(proxyBeanMethods = false)
class OutboxConsumerEnablementConfiguration {
    private OutboxConsumerEnablementConfiguration() {
    }

    private static final String FALSE_VALUE = "false";

    @Bean
    static BeanFactoryPostProcessor validateConsumerEnablement(Environment environment) {
        return factory -> {
            var value = environment.getProperty("app.outbox.consumer.enabled", FALSE_VALUE);
            if (!value.equalsIgnoreCase("true") && !value.equalsIgnoreCase(FALSE_VALUE))
                throw new IllegalArgumentException("app.outbox.consumer.enabled must be true or false");
        };
    }
}
