package sattya.piseth.kafkaacceptance;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.Properties;
import java.util.Set;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.admin.AdminClientConfig;

final class AdminClientConfiguration {
    private static final int TIMEOUT_MS = 30_000;
    private static final Set<String> ALLOWED_PROPERTIES = Set.of(
            AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,
            CommonClientConfigs.SECURITY_PROTOCOL_CONFIG,
            "ssl.keystore.type", "ssl.keystore.location", "ssl.keystore.password", "ssl.key.password",
            "ssl.truststore.type", "ssl.truststore.location", "ssl.truststore.password",
            "ssl.endpoint.identification.algorithm", "ssl.enabled.protocols", "ssl.protocol");
    private static final Set<String> TLS_PROTOCOLS = Set.of("TLSv1.2", "TLSv1.3");

    private AdminClientConfiguration() {}

    static Properties load(Path path, ProtectedFileAccess protectedFiles) {
        if (path == null || !path.isAbsolute() || path.getParent() == null) throw invalid();
        protectedFiles.verifyOwnerProtectedDirectory(path.getParent());
        byte[] content = protectedFiles.readOwnerProtected(path, 16_384);
        var properties = new Properties();
        try (var input = new InputStreamReader(new ByteArrayInputStream(content), StandardCharsets.UTF_8)) {
            properties.load(input);
        } catch (IOException | RuntimeException exception) {
            throw invalid();
        } finally {
            java.util.Arrays.fill(content, (byte) 0);
        }

        if (!ALLOWED_PROPERTIES.containsAll(properties.stringPropertyNames())) throw invalid();
        validateBootstrapServers(required(properties, AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG));
        if (!"SSL".equalsIgnoreCase(required(properties, CommonClientConfigs.SECURITY_PROTOCOL_CONFIG))) throw invalid();
        if (!"PKCS12".equalsIgnoreCase(required(properties, "ssl.keystore.type"))
                || !"PKCS12".equalsIgnoreCase(required(properties, "ssl.truststore.type"))) throw invalid();
        verifyStore(properties, "ssl.keystore.location", protectedFiles);
        verifyStore(properties, "ssl.truststore.location", protectedFiles);
        required(properties, "ssl.keystore.password");
        required(properties, "ssl.key.password");
        required(properties, "ssl.truststore.password");
        if (!"https".equalsIgnoreCase(required(properties, "ssl.endpoint.identification.algorithm"))) throw invalid();
        validateProtocols(required(properties, "ssl.enabled.protocols"));
        var preferredProtocol = properties.getProperty("ssl.protocol");
        if (preferredProtocol != null && !TLS_PROTOCOLS.contains(preferredProtocol.trim())) throw invalid();
        properties.setProperty(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, Integer.toString(TIMEOUT_MS));
        properties.setProperty(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, Integer.toString(TIMEOUT_MS));
        return properties;
    }

    private static void validateBootstrapServers(String servers) {
        var entries = servers.split(",", -1);
        for (var entry : entries) {
            if (entry.isBlank() || entry.contains("://") || entry.contains("@")) throw invalid();
        }
    }

    private static void verifyStore(Properties properties, String property, ProtectedFileAccess protectedFiles) {
        try {
            var path = Path.of(required(properties, property));
            if (!path.isAbsolute() || path.getParent() == null) throw invalid();
            protectedFiles.verifyOwnerProtectedDirectory(path.getParent());
            protectedFiles.verifyOwnerProtectedFile(path);
        } catch (RuntimeException exception) {
            throw invalid();
        }
    }

    private static void validateProtocols(String configured) {
        var protocols = configured.split(",", -1);
        var unique = new HashSet<String>();
        for (var protocol : protocols) {
            var normalized = protocol.trim();
            if (!TLS_PROTOCOLS.contains(normalized) || !unique.add(normalized)) throw invalid();
        }
    }

    private static String required(Properties properties, String name) {
        var value = properties.getProperty(name);
        if (value == null || value.isBlank()) throw invalid();
        return value.trim();
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("mTLS AdminClient configuration is invalid");
    }
}