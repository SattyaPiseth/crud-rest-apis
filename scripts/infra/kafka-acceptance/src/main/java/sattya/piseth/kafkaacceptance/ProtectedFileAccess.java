package sattya.piseth.kafkaacceptance;

import java.nio.file.Path;

interface ProtectedFileAccess {
    byte[] readOwnerProtected(Path path, int maximumBytes);

    void verifyOwnerProtectedDirectory(Path path);

    void verifyOwnerProtectedFile(Path path);

    static ProtectedFileAccess strict() {
        return new ProtectedFileAccess() {
            @Override
            public byte[] readOwnerProtected(Path path, int maximumBytes) {
                return ProtectedFiles.readOwnerProtected(path, maximumBytes);
            }

            @Override
            public void verifyOwnerProtectedDirectory(Path path) {
                ProtectedFiles.verifyOwnerProtectedDirectory(path);
            }

            @Override
            public void verifyOwnerProtectedFile(Path path) {
                ProtectedFiles.verifyOwnerProtectedFile(path);
            }
        };
    }
}