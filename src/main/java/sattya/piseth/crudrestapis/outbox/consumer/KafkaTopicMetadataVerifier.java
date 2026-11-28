package sattya.piseth.crudrestapis.outbox.consumer;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;

public final class KafkaTopicMetadataVerifier implements AutoCloseable {
    private static final long METADATA_TIMEOUT_SECONDS = 5;
    private static final Pattern CONFIG_NAME = Pattern.compile("for configuration ([A-Za-z0-9._-]+)");
    private final Admin sourceAdmin;
    private final Admin quarantineAdmin;

    KafkaTopicMetadataVerifier(KafkaReceiptConsumerSettings sourceSettings,
                               KafkaQuarantineSettings quarantineSettings) {
        Admin source = null;
        Admin quarantine = null;
        var verifying = "source";
        try {
            source = createAdmin(sourceSettings.bootstrapServers(), sourceSettings.securityProtocol(),
                    sourceSettings.securityProperties());
            verifying = "quarantine";
            quarantine = createAdmin(quarantineSettings.bootstrapServers(), quarantineSettings.securityProtocol(),
                    quarantineSettings.securityProperties());
            verifying = "source";
            verifyTopic(source, sourceSettings.sourceTopic());
            verifying = "quarantine";
            verifyTopic(quarantine, quarantineSettings.topic());
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            close(source, quarantine);
            throw unavailable(verifying, interrupted);
        } catch (ExecutionException | TimeoutException | RuntimeException failure) {
            close(source, quarantine);
            throw unavailable(verifying, failure);
        }
        this.sourceAdmin = source;
        this.quarantineAdmin = quarantine;
    }

    private static Admin createAdmin(List<String> bootstrapServers, String securityProtocol,
                                     Map<String, String> securityProperties) {
        var properties = new HashMap<String, Object>();
        properties.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, String.join(",", bootstrapServers));
        properties.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 5_000);
        properties.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 5_000);
        properties.put("security.protocol", securityProtocol);
        properties.putAll(securityProperties);
        return AdminClient.create(properties);
    }

    private static void verifyTopic(Admin admin, String topic)
            throws InterruptedException, ExecutionException, TimeoutException {
        var descriptions = admin.describeTopics(List.of(topic)).allTopicNames()
                .get(METADATA_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        var description = descriptions.get(topic);
        if (description == null || description.partitions().isEmpty())
            throw new IllegalStateException("Topic metadata is missing");
    }

    private static IllegalStateException unavailable(String purpose, Throwable failure) {
        var root = failure;
        for (int depth = 0; depth < 8 && root.getCause() != null && root.getCause() != root; depth++)
            root = root.getCause();
        var configName = "";
        if (root instanceof org.apache.kafka.common.config.ConfigException) {
            Matcher match = CONFIG_NAME.matcher(root.getMessage());
            if (match.find()) configName = ": " + match.group(1);
        }
        return new IllegalStateException("Required Kafka " + purpose + " topic metadata is unavailable; verify broker connectivity, topic, and ACLs ("
                + root.getClass().getSimpleName() + configName + ")");
    }

    @Override
    public void close() {
        close(sourceAdmin, quarantineAdmin);
    }

    private static void close(Admin source, Admin quarantine) {
        if (source != null) source.close(Duration.ofSeconds(1));
        if (quarantine != null) quarantine.close(Duration.ofSeconds(1));
    }
}