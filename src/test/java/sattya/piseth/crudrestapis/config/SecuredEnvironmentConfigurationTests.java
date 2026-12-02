package sattya.piseth.crudrestapis.config;

import java.io.IOException;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import static org.assertj.core.api.Assertions.assertThat;

class SecuredEnvironmentConfigurationTests {
    private static final String INVALID_CONFIGURATION =
            "Secured environment configuration is invalid; verify security settings without logging values";

    @TempDir
    Path temporaryDirectory;

    private final ApplicationContextRunner context = new ApplicationContextRunner()
            .withUserConfiguration(SecuredEnvironmentConfiguration.class);

    @Test
    void securedProfileAllowsDisabledIntegrationsWithoutDatabaseOrKafkaSettings() {
        securedContext(Map.of()).run(application -> assertThat(application).hasNotFailed());
    }

    @Test
    void policyDoesNotChangeUnprofiledLocalAndTestContexts() {
        context.withPropertyValues("app.outbox.enabled=true", "app.outbox.kafka.enabled=true",
                        "app.outbox.kafka.security.protocol=PLAINTEXT")
                .run(application -> assertThat(application).hasNotFailed());
    }

    @Test
    void acceptsDistinctScramClientsAndVerifiedJdbcUrls() throws IOException {
        var caFile = temporaryFile("test-ca");
        var truststore = temporaryFile("test-truststore");
        var properties = validProperties(caFile, truststore);

        securedContext(properties).run(application -> assertThat(application).hasNotFailed());
    }

    @Test
    void rejectsWeakKafkaSecurityAndMismatchedIdentitiesWithoutLeakingValues() throws IOException {
        var caFile = temporaryFile("test-ca");
        var truststore = temporaryFile("test-truststore");
        var emptyTruststore = Files.createFile(temporaryDirectory.resolve("empty-truststore"));
        var valid = validProperties(caFile, truststore);
        var producerSecurity = "app.outbox.kafka.security-properties.";
        var producerPrincipal = "app.outbox.kafka.security-principal";
        var consumerPrincipal = "app.outbox.consumer.kafka.security-principal";

        assertRejected(valid, Map.of("app.outbox.kafka.security.protocol", "PLAINTEXT"));
        assertRejected(valid, Map.of(producerSecurity + "sasl.mechanism", "PLAIN"));
        assertRejected(valid, Map.of(producerSecurity + "ssl.endpoint.identification.algorithm", ""));
        assertRejected(valid, Map.of(producerSecurity + "ssl.enabled.protocols", "TLSv1.1"));
        assertRejected(valid, Map.of(producerSecurity + "ssl.truststore.location", temporaryDirectory.resolve("missing.p12").toString()));
        assertRejected(valid, Map.of(producerSecurity + "ssl.truststore.location", temporaryDirectory.toString()));
        assertRejected(valid, Map.of(producerSecurity + "ssl.truststore.location", emptyTruststore.toString()));
        assertRejected(valid, Map.of(producerPrincipal, ""));
        assertRejected(valid, Map.of(consumerPrincipal, valid.get(producerPrincipal)));
        assertRejected(valid, Map.of(producerSecurity + "sasl.jaas.config",
                jaas("different-user", "synthetic-password-sentinel")));
        assertRejected(valid, Map.of(producerSecurity + "sasl.jaas.config", "unsupported login form"));
        assertRejected(valid, Map.of(producerSecurity + "sasl.jaas.config",
                jaas(valid.get(producerPrincipal), "")));
    }

    @Test
    void rejectsMissingActiveDatasourceUrlsAndNonBooleanFlags() throws IOException {
        var caFile = temporaryFile("test-ca");
        var truststore = temporaryFile("test-truststore");
        var clients = validProperties(caFile, truststore);

        assertRejected(Map.of("app.api.enabled", "true"), Map.of());
        assertRejected(Map.of("app.outbox.enabled", "true"), Map.of());
        assertRejected(clients, Map.of("app.outbox.jdbc-url", ""));
        assertRejected(clients, Map.of("app.outbox.consumer.jdbc-url", ""));
        assertRejected(Map.of("app.api.enabled", "enabled"), Map.of());
    }

    @Test
    void rejectsWeakDuplicateCredentialAndUnreadableCaUrlParameters() throws IOException {
        var caFile = temporaryFile("test-ca");
        var truststore = temporaryFile("test-truststore");
        var emptyCa = Files.createFile(temporaryDirectory.resolve("empty-ca"));
        var valid = validProperties(caFile, truststore);
        var urlProperty = "spring.datasource.url";
        var missingCa = "jdbc:postgresql://localhost:5432/acceptance?sslmode=verify-full";
        var ca = URLEncoder.encode(caFile.toString(), StandardCharsets.UTF_8);

        assertRejected(valid, Map.of(urlProperty,
                "jdbc:postgresql://localhost:5432/acceptance?sslmode=require&sslrootcert=" + ca));
        assertRejected(valid, Map.of(urlProperty, missingCa));
        assertRejected(valid, Map.of(urlProperty,
                "jdbc:postgresql://localhost:5432/acceptance?sslmode=verify-full&sslmode=verify-full&sslrootcert=" + ca));
        assertRejected(valid, Map.of(urlProperty,
                "jdbc:postgresql://localhost:5432/acceptance?sslmode=verify-full&sslrootcert=" + ca
                        + "&sslrootcert=" + ca));
        assertRejected(valid, Map.of(urlProperty,
                "jdbc:postgresql://user:password@localhost:5432/acceptance?sslmode=verify-full&sslrootcert=" + ca));
        assertRejected(valid, Map.of(urlProperty,
                "jdbc:postgresql://localhost:5432/acceptance?%75ser=consumer&sslmode=verify-full&sslrootcert=" + ca));
        assertRejected(valid, Map.of(urlProperty,
                "jdbc:postgresql://localhost:5432/acceptance?sslmode=verify-full&sslrootcert="
                        + URLEncoder.encode(temporaryDirectory.resolve("missing.crt").toString(), StandardCharsets.UTF_8)));
        assertRejected(valid, Map.of(urlProperty,
                "jdbc:postgresql://localhost:5432/acceptance?sslmode=verify-full&sslrootcert="
                        + URLEncoder.encode(emptyCa.toString(), StandardCharsets.UTF_8)));
        assertRejected(valid, Map.of(urlProperty,
                "jdbc:postgresql://localhost:5432/acceptance?sslmode=verify-full&ssl=false&sslrootcert=" + ca));
    }

    private ApplicationContextRunner securedContext(Map<String, String> properties) {
        return context.withInitializer(applicationContext ->
                        applicationContext.getEnvironment().setActiveProfiles("secured"))
                .withPropertyValues(toPropertyValues(properties));
    }

    @Test
    void rejectsMalformedScramCredentialsAndPrincipalBoundaries() throws IOException {
        var valid = validProperties(temporaryFile("ca"), temporaryFile("truststore"));
        var principalProperty = "app.outbox.kafka.security-principal";
        var jaasProperty = "app.outbox.kafka.security-properties.sasl.jaas.config";
        for (var principal : new String[]{"-first", "x".repeat(101), "user@realm", "user/name", "user name"}) {
            assertRejected(valid, Map.of(principalProperty, principal, jaasProperty, jaas(principal, "secret")));
        }
        var principal = "azAZ09._:-";
        var accepted = new LinkedHashMap<>(valid);
        accepted.put(principalProperty, principal);
        accepted.put(jaasProperty, jaas(principal, "!~"));
        securedContext(accepted).run(application -> assertThat(application).hasNotFailed());

        for (var malformed : new String[]{
                "x".repeat(4097), jaas("producer-identity", "secret") + "extra",
                "org.apache.kafka.common.security.scram.ScramLoginModule required username=\"producer-identity\";",
                jaas("producer-identity", "secret\" password=\"second"),
                jaas("", "secret"), jaas("-invalid", "secret"),
                jaas("producer-identity", "space inside"), jaas("producer-identity", "nonascii\u007f"),
                jaas("producer-identity", "quote\"inside"), jaas("producer-identity", "slash\\inside")}) {
            assertRejected(valid, Map.of(jaasProperty, malformed));
        }
    }

    @Test
    void validatesExplicitTlsProtocolsAndTruststorePaths() throws IOException {
        var valid = validProperties(temporaryFile("ca"), temporaryFile("truststore"));
        var prefix = "app.outbox.kafka.security-properties.";
        for (var protocols : new String[]{"TLSv1.2,TLSv1.2", "TLSv1.3,", ",TLSv1.3"}) {
            assertRejected(valid, Map.of(prefix + "ssl.enabled.protocols", protocols));
        }
        for (var protocol : new String[]{"TLSv1.1", ""}) {
            assertRejected(valid, Map.of(prefix + "ssl.protocol", protocol));
        }
        for (var path : new String[]{"relative.p12", "invalid\u0000path"}) {
            assertRejected(valid, Map.of(prefix + "ssl.truststore.location", path));
        }
        var accepted = new LinkedHashMap<>(valid);
        accepted.put(prefix + "ssl.protocol", "TLSv1.3");
        securedContext(accepted).run(application -> assertThat(application).hasNotFailed());
    }

    @Test
    void rejectsMalformedJdbcUrlsAndAmbiguousSecurityParameters() throws IOException {
        var caFile = temporaryFile("ca");
        var valid = validProperties(caFile, temporaryFile("truststore"));
        var base = "jdbc:postgresql://localhost/acceptance";
        var ca = URLEncoder.encode(caFile.toString(), StandardCharsets.UTF_8);
        for (var url : new String[]{
                "jdbc:mysql://localhost/acceptance", "jdbc:postgresql:///acceptance", base,
                jdbcUrl(caFile) + "#fragment", jdbcUrl(caFile) + "&", jdbcUrl(caFile) + "&password=secret",
                base + "?sslrootcert=" + ca, base + "?sslmode", base + "?sslmode=verify-full&sslrootcert=",
                base + "?sslmode=verify-full&sslrootcert=%20", base + "?sslmode=verify-full&sslrootcert=relative.crt",
                jdbcUrl(caFile) + "&SSLROOTCERT=" + ca, jdbcUrl(caFile) + "&sslmode=verify-full",
                jdbcUrl(caFile) + "&sslRootCert=%GG"}) {
            assertRejected(valid, Map.of("spring.datasource.url", url));
        }
        var accepted = new LinkedHashMap<>(valid);
        accepted.put("app.api.enabled", "true");
        accepted.put("spring.datasource.url", jdbcUrl(caFile) + "&ApplicationName=receipt&ordinaryFlag");
        securedContext(accepted).run(application -> assertThat(application).hasNotFailed());
    }

    @Test
    void failsClosedWhenCertificateReadFailsAfterFileValidation() throws IOException {
        var caFile = temporaryFile("ca");
        var valid = validProperties(caFile, temporaryFile("truststore"));
        try (var files = org.mockito.Mockito.mockStatic(Files.class, org.mockito.Mockito.CALLS_REAL_METHODS)) {
            files.when(() -> Files.newInputStream(caFile)).thenThrow(new IOException("unreadable certificate"));
            assertRejected(valid);
        }
    }

    private void assertRejected(Map<String, String> base, Map<String, String> overrides) {
        var properties = new LinkedHashMap<>(base);
        properties.putAll(overrides);
        assertRejected(properties);
    }

    private void assertRejected(Map<String, String> properties) {
        securedContext(properties).run(application -> {
            assertThat(application.getStartupFailure()).isNotNull();
            assertThat(application.getStartupFailure().toString())
                    .contains(INVALID_CONFIGURATION)
                    .doesNotContain("synthetic-password-sentinel");
        });
    }

    private Map<String, String> validProperties(Path caFile, Path truststore) {
        var properties = new LinkedHashMap<String, String>();
        properties.put("app.api.enabled", "false");
        properties.put("app.outbox.enabled", "true");
        properties.put("app.outbox.kafka.enabled", "true");
        properties.put("app.outbox.consumer.enabled", "true");
        properties.put("spring.datasource.url", jdbcUrl(caFile));
        properties.put("app.outbox.jdbc-url", jdbcUrl(caFile));
        properties.put("app.outbox.consumer.jdbc-url", jdbcUrl(caFile));
        addKafkaClient(properties, "app.outbox.kafka", "producer-identity", truststore);
        addKafkaClient(properties, "app.outbox.consumer.kafka", "receipt-identity", truststore);
        addKafkaClient(properties, "app.outbox.consumer.quarantine.kafka", "quarantine-identity", truststore);
        return properties;
    }

    private static void addKafkaClient(Map<String, String> properties, String prefix,
                                       String principal, Path truststore) {
        properties.put(prefix + ".security.protocol", "SASL_SSL");
        properties.put(prefix + ".security-principal", principal);
        properties.put(prefix + ".security-properties.sasl.mechanism", "SCRAM-SHA-512");
        properties.put(prefix + ".security-properties.sasl.jaas.config", jaas(principal, "synthetic-password-sentinel"));
        properties.put(prefix + ".security-properties.ssl.truststore.location", truststore.toString());
        properties.put(prefix + ".security-properties.ssl.endpoint.identification.algorithm", "https");
        properties.put(prefix + ".security-properties.ssl.enabled.protocols", "TLSv1.2,TLSv1.3");
    }

    private static String jaas(String username, String password) {
        return "org.apache.kafka.common.security.scram.ScramLoginModule required username=\"" + username
                + "\" password=\"" + password + "\";";
    }

    private String jdbcUrl(Path caFile) {
        return "jdbc:postgresql://localhost:5432/acceptance?sslmode=verify-full&sslrootcert="
                + URLEncoder.encode(caFile.toString(), StandardCharsets.UTF_8);
    }

    private Path temporaryFile(String name) throws IOException {
        var file = temporaryDirectory.resolve(name);
        Files.writeString(file, "non-secret-test-fixture");
        return file;
    }

    private static String[] toPropertyValues(Map<String, String> properties) {
        return properties.entrySet().stream().map(entry -> entry.getKey() + "=" + entry.getValue())
                .toArray(String[]::new);
    }
}
