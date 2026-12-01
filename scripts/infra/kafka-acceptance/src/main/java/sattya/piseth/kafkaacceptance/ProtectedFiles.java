package sattya.piseth.kafkaacceptance;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.attribute.AclEntry;
import java.nio.file.attribute.AclEntryPermission;
import java.nio.file.attribute.AclEntryType;
import java.nio.file.attribute.AclFileAttributeView;
import java.nio.file.attribute.PosixFileAttributeView;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.UserPrincipal;
import java.util.EnumSet;
import java.util.Locale;
import java.util.Set;

final class ProtectedFiles {
    private static final String INVALID_INPUT = "Protected file input is invalid";
    private static final Set<PosixFilePermission> NON_OWNER_PERMISSIONS = EnumSet.of(
            PosixFilePermission.GROUP_READ, PosixFilePermission.GROUP_WRITE, PosixFilePermission.GROUP_EXECUTE,
            PosixFilePermission.OTHERS_READ, PosixFilePermission.OTHERS_WRITE, PosixFilePermission.OTHERS_EXECUTE);
    private static final Set<AclEntryPermission> DATA_PERMISSIONS = EnumSet.of(
            AclEntryPermission.READ_DATA, AclEntryPermission.WRITE_DATA, AclEntryPermission.APPEND_DATA,
            AclEntryPermission.LIST_DIRECTORY, AclEntryPermission.DELETE, AclEntryPermission.WRITE_ACL,
            AclEntryPermission.WRITE_OWNER);

    private ProtectedFiles() {}

    static byte[] readOwnerProtected(Path path, int maximumBytes) {
        try {
            verify(path, false);
            long size = Files.size(path);
            if (size < 1 || size > maximumBytes) throw invalid();
            try (InputStream input = Files.newInputStream(path, LinkOption.NOFOLLOW_LINKS)) {
                var contents = input.readNBytes(maximumBytes + 1);
                if (contents.length != size || contents.length > maximumBytes) {
                    java.util.Arrays.fill(contents, (byte) 0);
                    throw invalid();
                }
                return contents;
            }
        } catch (IOException | RuntimeException exception) {
            throw invalid();
        }
    }

    static void verifyOwnerProtectedDirectory(Path path) {
        try {
            if (!path.isAbsolute() || !Files.isDirectory(path, LinkOption.NOFOLLOW_LINKS)
                    || !Files.isReadable(path)) throw invalid();
            verifyPermissions(path, true);
        } catch (IOException | RuntimeException exception) {
            throw invalid();
        }
    }

    static void verifyOwnerProtectedFile(Path path) {
        try {
            verify(path, false);
        } catch (IOException | RuntimeException exception) {
            throw invalid();
        }
    }

    private static void verify(Path path, boolean directory) throws IOException {
        if (!path.isAbsolute() || !Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)
                || !Files.isReadable(path)) throw invalid();
        verifyPermissions(path, directory);
    }

    private static void verifyPermissions(Path path, boolean directory) throws IOException {
        var posix = Files.getFileAttributeView(path, PosixFileAttributeView.class, LinkOption.NOFOLLOW_LINKS);
        if (posix != null) {
            var permissions = posix.readAttributes().permissions();
            if (!permissions.contains(PosixFilePermission.OWNER_READ)
                    || !java.util.Collections.disjoint(permissions, NON_OWNER_PERMISSIONS)
                    || permissions.contains(PosixFilePermission.OWNER_EXECUTE) && !directory) throw invalid();
            if (directory && !permissions.contains(PosixFilePermission.OWNER_EXECUTE)) throw invalid();
            return;
        }

        var acl = Files.getFileAttributeView(path, AclFileAttributeView.class, LinkOption.NOFOLLOW_LINKS);
        if (acl == null) throw invalid();
        UserPrincipal owner = Files.getOwner(path, LinkOption.NOFOLLOW_LINKS);
        boolean ownerCanRead = false;
        for (AclEntry entry : acl.getAcl()) {
            if (entry.type() != AclEntryType.ALLOW || java.util.Collections.disjoint(entry.permissions(), DATA_PERMISSIONS))
                continue;
            var name = entry.principal().getName().toUpperCase(Locale.ROOT);
            if (owner.equals(entry.principal())) {
                ownerCanRead |= entry.permissions().contains(AclEntryPermission.READ_DATA)
                        || directory && entry.permissions().contains(AclEntryPermission.LIST_DIRECTORY);
            } else if (!isTrustedSystemPrincipal(name)) {
                throw invalid();
            }
        }
        if (!ownerCanRead) throw invalid();
    }

    private static boolean isTrustedSystemPrincipal(String principal) {
        return principal.equals("NT AUTHORITY\\SYSTEM") || principal.equals("BUILTIN\\ADMINISTRATORS");
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException(INVALID_INPUT);
    }
}