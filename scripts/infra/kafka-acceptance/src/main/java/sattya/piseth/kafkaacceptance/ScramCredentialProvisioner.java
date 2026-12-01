package sattya.piseth.kafkaacceptance;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AlterUserScramCredentialsOptions;
import org.apache.kafka.clients.admin.ScramCredentialInfo;
import org.apache.kafka.clients.admin.ScramMechanism;
import org.apache.kafka.clients.admin.UserScramCredentialAlteration;
import org.apache.kafka.clients.admin.UserScramCredentialDeletion;
import org.apache.kafka.clients.admin.UserScramCredentialUpsertion;
import org.apache.kafka.common.errors.ResourceNotFoundException;

public final class ScramCredentialProvisioner {
    private static final int CREDENTIAL_ITERATIONS = 8192;
    private static final int API_TIMEOUT_MS = 30_000;
    private static final Set<String> ALIASES = Set.of(
            "outbox-producer", "outbox-producer-blue", "outbox-producer-green",
            "receipt-consumer", "receipt-consumer-blue", "receipt-consumer-green",
            "quarantine-publisher", "quarantine-publisher-blue", "quarantine-publisher-green",
            "unauthorized-producer");
    private final AdminFactory adminFactory;
    private final ProtectedFileAccess protectedFiles;

    ScramCredentialProvisioner(AdminFactory adminFactory) {
        this(adminFactory, ProtectedFileAccess.strict());
    }

    ScramCredentialProvisioner(AdminFactory adminFactory, ProtectedFileAccess protectedFiles) {
        this.adminFactory = adminFactory;
        this.protectedFiles = protectedFiles;
    }

    public static void main(String[] args) {
        int exitCode = new ScramCredentialProvisioner(Admin::create).run(args);
        if (exitCode != 0) System.exit(exitCode);
    }

    int run(String[] args) {
        if (args.length < 4) {
            System.err.println("Usage: <upsert|revoke> <protected-admin-properties> <protected-credential-directory> <approved-alias> [...]");
            return 2;
        }
        try {
            var operation = Operation.parse(args[0]);
            var adminProperties = Path.of(args[1]);
            var credentialDirectory = Path.of(args[2]);
            var aliases = Arrays.asList(args).subList(3, args.length);
            var report = apply(operation, adminProperties, credentialDirectory, aliases);
            System.out.println(report.summary());
            return report.exitCode();
        } catch (RuntimeException exception) {
            System.err.println("SCRAM operation failed; verify approved aliases and protected input files. Details withheld.");
            return 1;
        }
    }

    ProvisioningReport apply(Operation operation, Path adminPath, Path credentialDirectory, List<String> aliases) {
        validateInvocation(adminPath, credentialDirectory, aliases);
        Properties properties;
        try {
            properties = AdminClientConfiguration.load(adminPath, protectedFiles);
            protectedFiles.verifyOwnerProtectedDirectory(credentialDirectory);
        } catch (RuntimeException exception) {
            return ProvisioningReport.failed(operation, aliases, true, false);
        }

        Admin admin;
        try {
            admin = adminFactory.create(properties);
        } catch (RuntimeException exception) {
            properties.clear();
            return ProvisioningReport.failed(operation, aliases, true, false);
        }
        properties.clear();

        var results = new ArrayList<AliasResult>();
        boolean interrupted = false;
        for (var alias : aliases) {
            if (interrupted) {
                results.add(new AliasResult(alias, false));
                continue;
            }
            try {
                applyOne(admin, operation, credentialDirectory, alias, protectedFiles);
                results.add(new AliasResult(alias, true));
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                interrupted = true;
                results.add(new AliasResult(alias, false));
            } catch (Exception exception) {
                results.add(new AliasResult(alias, false));
            }
        }

        boolean closeFailed = false;
        try {
            admin.close();
        } catch (RuntimeException exception) {
            closeFailed = true;
        }
        return new ProvisioningReport(operation, results, closeFailed, false);
    }

    private static void applyOne(Admin admin, Operation operation, Path directory, String alias,
                                 ProtectedFileAccess protectedFiles) throws Exception {
        try (var material = ScramCredentialMaterial.load(directory, alias,
                operation == Operation.UPSERT, protectedFiles)) {
            if (operation == Operation.UPSERT) {
                upsert(admin, material);
            } else {
                revoke(admin, material.principal());
            }
        }
    }

    private static void upsert(Admin admin, ScramCredentialMaterial material) throws Exception {
        byte[] password = material.passwordCopy();
        UserScramCredentialUpsertion upsertion = null;
        try {
            upsertion = new UserScramCredentialUpsertion(material.principal(),
                    new ScramCredentialInfo(ScramMechanism.SCRAM_SHA_512, CREDENTIAL_ITERATIONS), password);
            var alterations = List.<UserScramCredentialAlteration>of(upsertion);
            var result = admin.alterUserScramCredentials(alterations,
                    new AlterUserScramCredentialsOptions().timeoutMs(API_TIMEOUT_MS));
            var future = result.values().get(material.principal());
            if (future == null) throw new IllegalStateException("SCRAM operation result was incomplete");
            future.get(API_TIMEOUT_MS + 5_000L, TimeUnit.MILLISECONDS);
        } finally {
            Arrays.fill(password, (byte) 0);
            if (upsertion != null) Arrays.fill(upsertion.password(), (byte) 0);
        }
    }

    private static void revoke(Admin admin, String principal) throws Exception {
        try {
            var description = admin.describeUserScramCredentials(List.of(principal),
                            new org.apache.kafka.clients.admin.DescribeUserScramCredentialsOptions()
                                    .timeoutMs(API_TIMEOUT_MS))
                    .description(principal).get(API_TIMEOUT_MS + 5_000L, TimeUnit.MILLISECONDS);
            boolean hasSha512 = description.credentialInfos().stream()
                    .anyMatch(credential -> credential.mechanism() == ScramMechanism.SCRAM_SHA_512);
            if (!hasSha512) return;
        } catch (ExecutionException exception) {
            if (exception.getCause() instanceof ResourceNotFoundException) return;
            throw exception;
        }

        var deletion = new UserScramCredentialDeletion(principal, ScramMechanism.SCRAM_SHA_512);
        var result = admin.alterUserScramCredentials(List.of(deletion),
                new AlterUserScramCredentialsOptions().timeoutMs(API_TIMEOUT_MS));
        var future = result.values().get(principal);
        if (future == null) throw new IllegalStateException("SCRAM operation result was incomplete");
        future.get(API_TIMEOUT_MS + 5_000L, TimeUnit.MILLISECONDS);
    }

    private static void validateInvocation(Path adminPath, Path credentialDirectory, List<String> aliases) {
        if (adminPath == null || !adminPath.isAbsolute() || credentialDirectory == null
                || !credentialDirectory.isAbsolute() || aliases == null || aliases.isEmpty()) throw invalidInvocation();
        var unique = new HashSet<String>();
        for (var alias : aliases) {
            if (!ALIASES.contains(alias) || !unique.add(alias)) throw invalidInvocation();
        }
    }

    private static IllegalArgumentException invalidInvocation() {
        return new IllegalArgumentException("SCRAM operation arguments are invalid");
    }

    enum Operation {
        UPSERT,
        REVOKE;

        static Operation parse(String value) {
            return switch (value) {
                case "upsert" -> UPSERT;
                case "revoke" -> REVOKE;
                default -> throw invalidInvocation();
            };
        }
    }

    @FunctionalInterface
    interface AdminFactory {
        Admin create(Properties properties);
    }

    record AliasResult(String alias, boolean completed) {}

    record ProvisioningReport(Operation operation, List<AliasResult> results,
                              boolean adminCloseFailed, boolean adminInitializationFailed) {
        ProvisioningReport {
            results = List.copyOf(results);
        }

        static ProvisioningReport failed(Operation operation, List<String> aliases,
                                         boolean initializationFailed, boolean closeFailed) {
            return new ProvisioningReport(operation,
                    aliases.stream().map(alias -> new AliasResult(alias, false)).toList(),
                    closeFailed, initializationFailed);
        }

        int exitCode() {
            return adminCloseFailed || adminInitializationFailed || results.stream().anyMatch(result -> !result.completed())
                    ? 1 : 0;
        }

        String summary() {
            var completed = results.stream().filter(AliasResult::completed).map(AliasResult::alias).toList();
            var failed = results.stream().filter(result -> !result.completed()).map(AliasResult::alias).toList();
            return "SCRAM " + operation.name().toLowerCase() + " result: completedAliases=" + completed
                    + ", failedAliases=" + failed + ", adminInitializationFailed=" + adminInitializationFailed
                    + ", adminCloseFailed=" + adminCloseFailed
                    + ". Per-principal operations are not atomic; reconcile partial outcomes before retrying.";
        }
    }
}