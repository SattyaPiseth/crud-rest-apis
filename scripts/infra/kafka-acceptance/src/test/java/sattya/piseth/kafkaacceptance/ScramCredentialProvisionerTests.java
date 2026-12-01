package sattya.piseth.kafkaacceptance;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFileAttributeView;
import java.nio.file.attribute.PosixFilePermission;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AlterUserScramCredentialsResult;
import org.apache.kafka.clients.admin.DescribeUserScramCredentialsOptions;
import org.apache.kafka.clients.admin.DescribeUserScramCredentialsResult;
import org.apache.kafka.clients.admin.ScramCredentialInfo;
import org.apache.kafka.clients.admin.ScramMechanism;
import org.apache.kafka.clients.admin.UserScramCredentialAlteration;
import org.apache.kafka.clients.admin.UserScramCredentialDeletion;
import org.apache.kafka.clients.admin.UserScramCredentialUpsertion;
import org.apache.kafka.clients.admin.UserScramCredentialsDescription;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.internals.KafkaFutureImpl;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ScramCredentialProvisionerTests {
    private static final String PASSWORD = "SyntheticPasswordValue_0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ";
    private static final String ADMIN_PASSWORD = "admin-password-sentinel";

    @TempDir
    Path temporaryDirectory;

    @Test
    void upsertsScramSha512AndKeepsSecretsOutOfSanitizedReport() throws Exception {
        var files = inputFiles();
        writeCredential(files.credentials(), "outbox-producer", "producer-user", PASSWORD);
        var admin = mock(Admin.class);
        var response = alterResponse("producer-user", KafkaFuture.completedFuture(null));
        var observedPassword = new AtomicReference<byte[]>();
        when(admin.alterUserScramCredentials(anyList(), any())).thenAnswer(invocation -> {
            var alteration = (UserScramCredentialUpsertion) ((List<?>) invocation.getArgument(0)).get(0);
            assertThat(alteration.user()).isEqualTo("producer-user");
            assertThat(alteration.credentialInfo())
                    .isEqualTo(new ScramCredentialInfo(ScramMechanism.SCRAM_SHA_512, 8192));
            observedPassword.set(alteration.password().clone());
            return response;
        });
        var capturedAdminProperties = new AtomicReference<Properties>();
        var provisioner = new ScramCredentialProvisioner(properties -> {
            var snapshot = new Properties();
            snapshot.putAll(properties);
            capturedAdminProperties.set(snapshot);
            return admin;
        }, fixtureFileAccess());

        var report = provisioner.apply(ScramCredentialProvisioner.Operation.UPSERT, files.adminProperties(),
                files.credentials(), List.of("outbox-producer"));
        try {
            assertThat(report.exitCode()).isZero();
            assertThat(report.summary()).contains("completedAliases=[outbox-producer]")
                    .doesNotContain(PASSWORD, ADMIN_PASSWORD, "producer-user");
            assertThat(new String(observedPassword.get(), java.nio.charset.StandardCharsets.US_ASCII)).isEqualTo(PASSWORD);
            assertThat(capturedAdminProperties.get()).containsEntry("security.protocol", "SSL")
                    .containsEntry("ssl.endpoint.identification.algorithm", "https")
                    .doesNotContainKey("sasl.jaas.config");
            verify(admin).close();
        } finally {
            var observed = observedPassword.get();
            if (observed != null) java.util.Arrays.fill(observed, (byte) 0);
            var captured = capturedAdminProperties.get();
            if (captured != null) captured.clear();
        }
    }

    @Test
    void reportsPartialPerPrincipalFailureAndReturnsNonzero() throws Exception {
        var files = inputFiles();
        writeCredential(files.credentials(), "outbox-producer", "producer-user", PASSWORD);
        writeCredential(files.credentials(), "receipt-consumer", "receipt-user", PASSWORD);
        var admin = mock(Admin.class);
        when(admin.alterUserScramCredentials(anyList(), any())).thenAnswer(invocation -> {
            var alteration = (UserScramCredentialUpsertion) ((List<?>) invocation.getArgument(0)).get(0);
            var future = alteration.user().equals("producer-user")
                    ? KafkaFuture.<Void>completedFuture(null)
                    : failedFuture(new IllegalStateException(PASSWORD));
            return alterResponse(alteration.user(), future);
        });
        var provisioner = new ScramCredentialProvisioner(ignored -> admin, fixtureFileAccess());

        var report = provisioner.apply(ScramCredentialProvisioner.Operation.UPSERT, files.adminProperties(),
                files.credentials(), List.of("outbox-producer", "receipt-consumer"));

        assertThat(report.exitCode()).isEqualTo(1);
        assertThat(report.summary()).contains("completedAliases=[outbox-producer]", "failedAliases=[receipt-consumer]")
                .contains("not atomic")
                .doesNotContain(PASSWORD, ADMIN_PASSWORD, "producer-user", "receipt-user");
    }

    @Test
    void upsertIsSafeToRerunForTheSameAlias() throws Exception {
        var files = inputFiles();
        writeCredential(files.credentials(), "outbox-producer", "producer-user", PASSWORD);
        var admin = mock(Admin.class);
        when(admin.alterUserScramCredentials(anyList(), any()))
                .thenAnswer(invocation -> alterResponse("producer-user", KafkaFuture.completedFuture(null)));
        var provisioner = new ScramCredentialProvisioner(ignored -> admin, fixtureFileAccess());

        var first = provisioner.apply(ScramCredentialProvisioner.Operation.UPSERT, files.adminProperties(),
                files.credentials(), List.of("outbox-producer"));
        var second = provisioner.apply(ScramCredentialProvisioner.Operation.UPSERT, files.adminProperties(),
                files.credentials(), List.of("outbox-producer"));

        assertThat(first.exitCode()).isZero();
        assertThat(second.exitCode()).isZero();
        verify(admin, times(2)).alterUserScramCredentials(anyList(), any());
    }

    @Test
    void revokeDeletesOnlySha512AndIsIdempotentWhenAlreadyAbsent() throws Exception {
        var files = inputFiles();
        writePrincipal(files.credentials(), "outbox-producer", "producer-user");
        var admin = mock(Admin.class);
        var describe = mock(DescribeUserScramCredentialsResult.class);
        var description = new UserScramCredentialsDescription("producer-user",
                List.of(new ScramCredentialInfo(ScramMechanism.SCRAM_SHA_512, 8192)));
        when(admin.describeUserScramCredentials(anyList(), any(DescribeUserScramCredentialsOptions.class)))
                .thenReturn(describe);
        when(describe.description("producer-user")).thenReturn(KafkaFuture.completedFuture(description));
        var observedDeletion = new AtomicReference<UserScramCredentialDeletion>();
        var deleteResponse = alterResponse("producer-user", KafkaFuture.completedFuture(null));
        when(admin.alterUserScramCredentials(anyList(), any())).thenAnswer(invocation -> {
            observedDeletion.set((UserScramCredentialDeletion) ((List<?>) invocation.getArgument(0)).get(0));
            return deleteResponse;
        });
        var provisioner = new ScramCredentialProvisioner(ignored -> admin, fixtureFileAccess());

        var report = provisioner.apply(ScramCredentialProvisioner.Operation.REVOKE, files.adminProperties(),
                files.credentials(), List.of("outbox-producer"));

        assertThat(report.exitCode()).isZero();
        assertThat(observedDeletion.get().user()).isEqualTo("producer-user");
        assertThat(observedDeletion.get().mechanism()).isEqualTo(ScramMechanism.SCRAM_SHA_512);
        assertThat(report.summary()).doesNotContain("producer-user", PASSWORD);
    }

    @Test
    void repeatedRevokeTreatsAnAbsentCredentialAsSuccessWithoutDeleting() throws Exception {
        var files = inputFiles();
        writePrincipal(files.credentials(), "outbox-producer", "producer-user");
        var admin = mock(Admin.class);
        var describe = mock(DescribeUserScramCredentialsResult.class);
        var description = new UserScramCredentialsDescription("producer-user", List.of());
        when(admin.describeUserScramCredentials(anyList(), any(DescribeUserScramCredentialsOptions.class)))
                .thenReturn(describe);
        when(describe.description("producer-user")).thenReturn(KafkaFuture.completedFuture(description));
        var provisioner = new ScramCredentialProvisioner(ignored -> admin, fixtureFileAccess());

        var first = provisioner.apply(ScramCredentialProvisioner.Operation.REVOKE, files.adminProperties(),
                files.credentials(), List.of("outbox-producer"));
        var second = provisioner.apply(ScramCredentialProvisioner.Operation.REVOKE, files.adminProperties(),
                files.credentials(), List.of("outbox-producer"));

        assertThat(first.exitCode()).isZero();
        assertThat(second.exitCode()).isZero();
        verify(admin, never()).alterUserScramCredentials(anyList(), any());
    }

    @Test
    void protectedFileChecksFailClosedAndArgumentAliasesAreAllowlisted() throws Exception {
        var files = inputFiles();
        var admin = mock(Admin.class);
        var provisioner = new ScramCredentialProvisioner(ignored -> admin);
        var fileView = Files.getFileAttributeView(files.adminProperties(), PosixFileAttributeView.class);
        if (fileView != null) {
            Files.setPosixFilePermissions(files.adminProperties(), Set.of(PosixFilePermission.OWNER_READ,
                    PosixFilePermission.OWNER_WRITE, PosixFilePermission.OTHERS_READ));
            var report = provisioner.apply(ScramCredentialProvisioner.Operation.UPSERT, files.adminProperties(),
                    files.credentials(), List.of("outbox-producer"));
            assertThat(report.exitCode()).isEqualTo(1);
            assertThat(report.summary()).doesNotContain(ADMIN_PASSWORD);
            verify(admin, never()).alterUserScramCredentials(anyList(), any());
        }
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> provisioner.apply(
                        ScramCredentialProvisioner.Operation.UPSERT, files.adminProperties(), files.credentials(),
                        List.of(PASSWORD)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("SCRAM operation arguments are invalid");
    }

    private InputFiles inputFiles() throws IOException {
        var adminProperties = temporaryDirectory.resolve("admin.properties");
        var credentials = Files.createDirectory(temporaryDirectory.resolve("credentials"));
        protectDirectory(credentials);
        var keystore = temporaryDirectory.resolve("admin.p12");
        var truststore = temporaryDirectory.resolve("truststore.p12");
        writeProtected(keystore, "synthetic-keystore");
        writeProtected(truststore, "synthetic-truststore");
        var content = "bootstrap.servers=private-admin.example:9094\n"
                + "security.protocol=SSL\n"
                + "ssl.keystore.type=PKCS12\n"
                + "ssl.keystore.location=" + propertiesPath(keystore) + "\n"
                + "ssl.keystore.password=synthetic-keystore-password\n"
                + "ssl.key.password=synthetic-key-password\n"
                + "ssl.truststore.type=PKCS12\n"
                + "ssl.truststore.location=" + propertiesPath(truststore) + "\n"
                + "ssl.truststore.password=synthetic-truststore-password\n"
                + "ssl.endpoint.identification.algorithm=https\n"
                + "ssl.enabled.protocols=TLSv1.2,TLSv1.3\n";
        writeProtected(adminProperties, content);
        return new InputFiles(adminProperties, credentials);
    }

    private void writeCredential(Path directory, String alias, String principal, String password) throws IOException {
        writeProtected(directory.resolve(alias + ".scram"), "principal=" + principal + "\npassword=" + password + "\n");
    }

    private void writePrincipal(Path directory, String alias, String principal) throws IOException {
        writeProtected(directory.resolve(alias + ".principal"), "principal=" + principal + "\n");
    }

    private static void writeProtected(Path path, String content) throws IOException {
        Files.writeString(path, content);
        var view = Files.getFileAttributeView(path, PosixFileAttributeView.class);
        if (view != null) Files.setPosixFilePermissions(path,
                Set.of(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE));
    }

    private static String propertiesPath(Path path) {
        return path.toString().replace("\\", "\\\\");
    }

    private static void protectDirectory(Path path) throws IOException {
        var view = Files.getFileAttributeView(path, PosixFileAttributeView.class);
        if (view != null) Files.setPosixFilePermissions(path, Set.of(PosixFilePermission.OWNER_READ,
                PosixFilePermission.OWNER_WRITE, PosixFilePermission.OWNER_EXECUTE));
    }

    private ProtectedFileAccess fixtureFileAccess() {
        if (Files.getFileAttributeView(temporaryDirectory, PosixFileAttributeView.class) != null)
            return ProtectedFileAccess.strict();
        return new ProtectedFileAccess() {
            @Override
            public byte[] readOwnerProtected(Path path, int maximumBytes) {
                try {
                    if (!path.isAbsolute() || !Files.isRegularFile(path) || !Files.isReadable(path)
                            || Files.size(path) < 1 || Files.size(path) > maximumBytes) throw new IllegalArgumentException();
                    return Files.readAllBytes(path);
                } catch (IOException | RuntimeException exception) {
                    throw new IllegalArgumentException("Test fixture input is invalid");
                }
            }

            @Override
            public void verifyOwnerProtectedDirectory(Path path) {
                if (!path.isAbsolute() || !Files.isDirectory(path) || !Files.isReadable(path))
                    throw new IllegalArgumentException("Test fixture input is invalid");
            }

            @Override
            public void verifyOwnerProtectedFile(Path path) {
                if (!path.isAbsolute() || !Files.isRegularFile(path) || !Files.isReadable(path))
                    throw new IllegalArgumentException("Test fixture input is invalid");
            }
        };
    }

    private static AlterUserScramCredentialsResult alterResponse(String principal, KafkaFuture<Void> future) {
        var result = mock(AlterUserScramCredentialsResult.class);
        when(result.values()).thenReturn(Map.of(principal, future));
        return result;
    }

    private static KafkaFuture<Void> failedFuture(Throwable failure) {
        var future = new KafkaFutureImpl<Void>();
        future.completeExceptionally(failure);
        return future;
    }

    private record InputFiles(Path adminProperties, Path credentials) {}
}