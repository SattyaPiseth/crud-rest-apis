package sattya.piseth.kafkaacceptance;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Arrays;

final class ScramCredentialMaterial implements AutoCloseable {
    private static final byte[] PRINCIPAL_PREFIX = "principal=".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] PASSWORD_PREFIX = "password=".getBytes(StandardCharsets.US_ASCII);
    private static final int MAX_FILE_BYTES = 4096;
    private final String principal;
    private final byte[] password;

    private ScramCredentialMaterial(String principal, byte[] password) {
        this.principal = principal;
        this.password = password;
    }

    static ScramCredentialMaterial load(Path directory, String alias, boolean requirePassword,
                                        ProtectedFileAccess protectedFiles) {
        if (!validAlias(alias)) throw invalid();
        protectedFiles.verifyOwnerProtectedDirectory(directory);
        var extension = requirePassword ? ".scram" : ".principal";
        byte[] content = protectedFiles.readOwnerProtected(directory.resolve(alias + extension), MAX_FILE_BYTES);
        try {
            int firstLineEnd = lineEnd(content, 0);
            if (firstLineEnd < PRINCIPAL_PREFIX.length
                    || !startsWith(content, PRINCIPAL_PREFIX, 0, firstLineEnd)) throw invalid();
            int principalEnd = trimCarriageReturn(content, firstLineEnd);
            var principal = asciiString(content, PRINCIPAL_PREFIX.length, principalEnd);
            if (!validPrincipal(principal)) throw invalid();

            byte[] password = null;
            if (requirePassword) {
                int passwordStart = firstLineEnd + 1;
                int passwordLineEnd = lineEnd(content, passwordStart);
                int passwordValueEnd = trimCarriageReturn(content, passwordLineEnd);
                if (passwordLineEnd < 0 || !startsWith(content, PASSWORD_PREFIX, passwordStart, passwordValueEnd))
                    throw invalid();
                int valueStart = passwordStart + PASSWORD_PREFIX.length;
                int valueLength = passwordValueEnd - valueStart;
                if (passwordLineEnd < content.length - 1 || valueLength < 32 || valueLength > 256)
                    throw invalid();
                password = Arrays.copyOfRange(content, valueStart, passwordValueEnd);
                if (!validPassword(password)) {
                    Arrays.fill(password, (byte) 0);
                    throw invalid();
                }
            } else if (firstLineEnd < content.length - 1) {
                throw invalid();
            }
            return new ScramCredentialMaterial(principal, password);
        } finally {
            Arrays.fill(content, (byte) 0);
        }
    }

    String principal() {
        return principal;
    }

    byte[] passwordCopy() {
        if (password == null) throw invalid();
        return password.clone();
    }

    @Override
    public void close() {
        if (password != null) Arrays.fill(password, (byte) 0);
    }

    @Override
    public String toString() {
        return "ScramCredentialMaterial[principal=<redacted>, password=<redacted>]";
    }

    private static int lineEnd(byte[] content, int start) {
        for (int index = start; index < content.length; index++) {
            if (content[index] == '\n') return index;
        }
        return content.length;
    }

    private static int trimCarriageReturn(byte[] content, int lineEnd) {
        return lineEnd > 0 && content[lineEnd - 1] == '\r' ? lineEnd - 1 : lineEnd;
    }

    private static boolean startsWith(byte[] content, byte[] prefix, int start, int end) {
        if (end - start < prefix.length) return false;
        for (int index = 0; index < prefix.length; index++) {
            if (content[start + index] != prefix[index]) return false;
        }
        return true;
    }

    private static String asciiString(byte[] content, int start, int end) {
        for (int index = start; index < end; index++) {
            if (content[index] < 0x21 || content[index] > 0x7e) throw invalid();
        }
        return new String(content, start, end - start, StandardCharsets.US_ASCII);
    }

    private static boolean validAlias(String alias) {
        if (alias == null || alias.isEmpty() || alias.length() > 64) return false;
        for (int index = 0; index < alias.length(); index++) {
            char character = alias.charAt(index);
            if (!(character >= 'a' && character <= 'z' || character >= 'A' && character <= 'Z'
                    || character >= '0' && character <= '9' || character == '.' || character == '_'
                    || character == '-')) return false;
        }
        return !alias.equals(".") && !alias.equals("..");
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

    private static boolean validPassword(byte[] password) {
        for (byte value : password) {
            if (!(value >= 'a' && value <= 'z' || value >= 'A' && value <= 'Z'
                    || value >= '0' && value <= '9' || value == '_' || value == '-')) return false;
        }
        return true;
    }

    private static boolean isAsciiAlphaNumeric(char character) {
        return character >= 'a' && character <= 'z' || character >= 'A' && character <= 'Z'
                || character >= '0' && character <= '9';
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("SCRAM credential file is invalid");
    }
}