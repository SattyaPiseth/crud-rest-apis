package sattya.piseth.crudrestapis.config;

import java.io.IOException;
import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import org.springframework.beans.factory.config.BeanFactoryPostProcessor;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.core.env.Environment;

@Configuration(proxyBeanMethods = false)
@Profile("secured")
class SecuredEnvironmentConfiguration {
    private SecuredEnvironmentConfiguration() {
    }

    private static final String INVALID_CONFIGURATION =
            "Secured environment configuration is invalid; verify security settings without logging values";
    private static final String JAAS_PREFIX =
            "org.apache.kafka.common.security.scram.ScramLoginModule required username=\"";
    private static final String JAAS_PASSWORD_SEPARATOR = "\" password=\"";
    private static final String JAAS_SUFFIX = "\";";
    private static final Set<String> APPROVED_TLS_PROTOCOLS = Set.of("TLSv1.2", "TLSv1.3");

    @Bean
    static BeanFactoryPostProcessor validateSecuredEnvironment(Environment environment) {
        return ignored -> validate(environment);
    }

    private static void validate(Environment environment) {
        var apiEnabled = enabled(environment, "app.api.enabled");
        var outboxEnabled = enabled(environment, "app.outbox.enabled");
        var kafkaPublisherEnabled = enabled(environment, "app.outbox.kafka.enabled");
        var receiptConsumerEnabled = enabled(environment, "app.outbox.consumer.enabled");
        var principals = new HashSet<String>();

        if (outboxEnabled && kafkaPublisherEnabled) {
            validateKafkaClient(environment, "app.outbox.kafka.security.protocol",
                    "app.outbox.kafka.security-properties", "app.outbox.kafka.security-principal", principals);
        }
        if (receiptConsumerEnabled) {
            validateKafkaClient(environment, "app.outbox.consumer.kafka.security.protocol",
                    "app.outbox.consumer.kafka.security-properties",
                    "app.outbox.consumer.kafka.security-principal", principals);
            validateKafkaClient(environment, "app.outbox.consumer.quarantine.kafka.security.protocol",
                    "app.outbox.consumer.quarantine.kafka.security-properties",
                    "app.outbox.consumer.quarantine.kafka.security-principal", principals);
        }

        if (apiEnabled || environment.containsProperty("spring.datasource.url"))
            validateJdbcUrl(environment, "spring.datasource.url");
        if (outboxEnabled) validateJdbcUrl(environment, "app.outbox.jdbc-url");
        if (receiptConsumerEnabled) validateJdbcUrl(environment, "app.outbox.consumer.jdbc-url");
    }

    private static boolean enabled(Environment environment, String name) {
        var value = environment.getProperty(name, "false");
        if (value.equalsIgnoreCase("true")) return true;
        if (value.equalsIgnoreCase("false")) return false;
        throw invalid();
    }

    private static void validateKafkaClient(Environment environment, String protocolProperty,
                                            String securityPrefix, String principalProperty,
                                            Set<String> principals) {
        if (!"SASL_SSL".equalsIgnoreCase(required(environment, protocolProperty))) throw invalid();
        var mechanism = required(environment, securityPrefix + ".sasl.mechanism");
        if (!"SCRAM-SHA-512".equalsIgnoreCase(mechanism)) throw invalid();

        var expectedPrincipal = required(environment, principalProperty);
        if (!validPrincipal(expectedPrincipal) || !principals.add(expectedPrincipal)) throw invalid();
        var jaas = required(environment, securityPrefix + ".sasl.jaas.config");
        if (!expectedPrincipal.equals(scramUsername(jaas))) throw invalid();

        var truststore = required(environment, securityPrefix + ".ssl.truststore.location");
        try {
            var truststorePath = Path.of(truststore);
            if (!isReadableFile(truststorePath)) throw invalid();
        } catch (RuntimeException _) {
            throw invalid();
        }

        if (!"https".equalsIgnoreCase(required(environment,
                securityPrefix + ".ssl.endpoint.identification.algorithm"))) throw invalid();
        var protocols = required(environment, securityPrefix + ".ssl.enabled.protocols").split(",", -1);
        var enabledProtocols = new HashSet<String>();
        for (var protocol : protocols) {
            var normalized = protocol.trim();
            if (!APPROVED_TLS_PROTOCOLS.contains(normalized) || !enabledProtocols.add(normalized)) throw invalid();
        }
        var preferredProtocol = environment.getProperty(securityPrefix + ".ssl.protocol");
        if (preferredProtocol != null && !APPROVED_TLS_PROTOCOLS.contains(preferredProtocol.trim())) throw invalid();
    }

    private static String scramUsername(String jaas) {
        if (jaas.length() > 4096 || !jaas.startsWith(JAAS_PREFIX) || !jaas.endsWith(JAAS_SUFFIX)) return null;
        int separator = jaas.indexOf(JAAS_PASSWORD_SEPARATOR, JAAS_PREFIX.length());
        if (separator < 0 || separator != jaas.lastIndexOf(JAAS_PASSWORD_SEPARATOR)) return null;
        var username = jaas.substring(JAAS_PREFIX.length(), separator);
        if (!validPrincipal(username)) return null;

        int passwordStart = separator + JAAS_PASSWORD_SEPARATOR.length();
        int passwordEnd = jaas.length() - JAAS_SUFFIX.length();
        if (passwordStart >= passwordEnd) return null;
        for (int index = passwordStart; index < passwordEnd; index++) {
            char character = jaas.charAt(index);
            if (character < 0x21 || character > 0x7e || character == '"' || character == '\\') return null;
        }
        return username;
    }

    private static boolean validPrincipal(String principal) {
        if (principal.isEmpty() || principal.length() > 100 || !isAsciiAlphaNumeric(principal.charAt(0))) return false;
        for (int index = 1; index < principal.length(); index++) {
            char character = principal.charAt(index);
            if (!isAsciiAlphaNumeric(character) && character != '.' && character != '_' && character != ':'
                    && character != '-') return false;
        }
        return true;
    }

    private static boolean isAsciiAlphaNumeric(char character) {
        return character >= 'a' && character <= 'z' || character >= 'A' && character <= 'Z'
                || character >= '0' && character <= '9';
    }

    private static void validateJdbcUrl(Environment environment, String propertyName) {
        var jdbcUrl = required(environment, propertyName);
        try {
            if (!jdbcUrl.startsWith("jdbc:postgresql://")) throw invalid();
            var uri = URI.create(jdbcUrl.substring("jdbc:".length()));
            if (!"postgresql".equalsIgnoreCase(uri.getScheme()) || uri.getHost() == null
                    || uri.getRawUserInfo() != null || uri.getRawFragment() != null) throw invalid();

            var tlsParameters = jdbcTlsParameters(uri.getRawQuery());
            var rootCertificate = tlsParameters.get("sslrootcert");
            if (!"verify-full".equalsIgnoreCase(tlsParameters.get("sslmode"))
                    || rootCertificate == null || rootCertificate.isBlank()) throw invalid();
            var caPath = Path.of(rootCertificate);
            if (!isReadableFile(caPath)) throw invalid();
        } catch (RuntimeException _) {
            throw invalid();
        }
    }

    private static Map<String, String> jdbcTlsParameters(String query) {
        var tlsParameters = new HashMap<String, String>();
        if (query == null) return tlsParameters;
        for (var parameter : query.split("&", -1)) {
            if (parameter.isEmpty()) throw invalid();
            int separator = parameter.indexOf('=');
            var name = decode(separator < 0 ? parameter : parameter.substring(0, separator))
                    .toLowerCase(Locale.ROOT);
            var value = decode(separator < 0 ? "" : parameter.substring(separator + 1));
            validateJdbcParameter(tlsParameters, name, value);
        }
        return tlsParameters;
    }

    private static void validateJdbcParameter(Map<String, String> tlsParameters, String name, String value) {
        if (name.equals("user") || name.equals("password")) throw invalid();
        if (name.equals("sslmode") || name.equals("sslrootcert")) {
            if (tlsParameters.putIfAbsent(name, value) != null) throw invalid();
        } else if (name.startsWith("ssl")) {
            throw invalid();
        }
    }

    private static boolean isReadableFile(Path path) {
        if (!path.isAbsolute() || !Files.isRegularFile(path)) return false;
        try (var input = Files.newInputStream(path)) {
            return input.read() >= 0;
        } catch (IOException _) {
            return false;
        }
    }

    private static String decode(String value) {
        return URLDecoder.decode(value, StandardCharsets.UTF_8);
    }

    private static String required(Environment environment, String name) {
        var value = environment.getProperty(name);
        if (value == null || value.isBlank()) throw invalid();
        return value.trim();
    }

    private static IllegalStateException invalid() {
        return new IllegalStateException(INVALID_CONFIGURATION);
    }
}
