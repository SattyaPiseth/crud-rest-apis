import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.xml.sax.SAXException;

public final class ReportValidatorTests {
    private static final String VALID_JUNIT = """
            <?xml version="1.0" encoding="UTF-8"?>
            <testsuite name="sample" tests="2" failures="0" errors="0" skipped="1">
              <testcase name="first" classname="SampleTest"><skipped/></testcase>
              <testcase name="second" classname="SampleTest"/>
            </testsuite>
            """;
    private static final String VALID_JACOCO = """
            <?xml version="1.0" encoding="UTF-8"?>
            <!DOCTYPE report PUBLIC "-//JACOCO//DTD Report 1.1//EN" "report.dtd">
            <report name="sample">
              <package name="example">
                <class name="example/Sample">
                  <counter type="INSTRUCTION" missed="1" covered="2"/>
                </class>
              </package>
            </report>
            """;

    private ReportValidatorTests() {}

    public static void main(String[] args) throws Exception {
        Path root = Files.createTempDirectory("report-validator-tests-");
        try {
            validJUnitIsAccepted(root);
            missingJUnitIsRejected(root);
            emptyJUnitDirectoryIsRejected(root);
            emptyJUnitIsRejected(root);
            malformedJUnitIsRejected(root);
            zeroTestJUnitIsRejected(root);
            allSkippedJUnitIsRejected(root);
            inconsistentJUnitIsRejected(root);
            inconsistentSkippedJUnitIsRejected(root);
            externalDtdIsRejected(root);
            externalEntityIsRejected(root);
            validJaCoCoIsAccepted(root);
            unknownJaCoCoDoctypeIsRejected(root);
            malformedJaCoCoIsRejected(root);
            emptyJaCoCoIsRejected(root);
            System.out.println("ReportValidator fixtures passed: 15");
        } finally {
            try (var paths = Files.walk(root)) {
                for (Path path : paths.sorted(java.util.Comparator.reverseOrder()).toList()) {
                    Files.deleteIfExists(path);
                }
            }
        }
    }

    private static void validJUnitIsAccepted(Path root) throws Exception {
        Path directory = Files.createDirectory(root.resolve("junit-valid"));
        Files.writeString(directory.resolve("TEST-SampleTest.xml"), VALID_JUNIT);
        Path nested = Files.createDirectory(directory.resolve("nested"));
        Files.writeString(nested.resolve("TEST-SecondTest.xml"),
                "<testsuite name=\"second\" tests=\"1\" skipped=\"0\"><testcase name=\"third\"/></testsuite>\n");
        String result = ReportValidator.validateJUnitDirectory(directory);
        require(result.contains("reports=2, executedTests=2, skippedTests=1"), "recursive JUnit report and skipped counts");
    }

    private static void missingJUnitIsRejected(Path root) throws Exception {
        expectFailure("missing JUnit directory", () -> ReportValidator.validateJUnitDirectory(root.resolve("junit-missing")));
    }

    private static void emptyJUnitDirectoryIsRejected(Path root) throws Exception {
        expectFailure("directory without JUnit reports", () -> ReportValidator.validateJUnitDirectory(
                Files.createDirectory(root.resolve("junit-no-reports"))));
    }

    private static void emptyJUnitIsRejected(Path root) throws Exception {
        Path directory = Files.createDirectory(root.resolve("junit-empty"));
        Files.createFile(directory.resolve("TEST-Empty.xml"));
        expectFailure("empty JUnit report", () -> ReportValidator.validateJUnitDirectory(directory));
    }

    private static void malformedJUnitIsRejected(Path root) throws Exception {
        Path directory = Files.createDirectory(root.resolve("junit-malformed"));
        Files.writeString(directory.resolve("TEST-Malformed.xml"), "<testsuite>");
        expectFailure("malformed JUnit report", () -> ReportValidator.validateJUnitDirectory(directory));
    }

    private static void zeroTestJUnitIsRejected(Path root) throws Exception {
        Path directory = Files.createDirectory(root.resolve("junit-zero"));
        Files.writeString(directory.resolve("TEST-Zero.xml"),
                "<testsuite name=\"empty\" tests=\"0\" failures=\"0\"/>\n");
        expectFailure("zero-test JUnit report", () -> ReportValidator.validateJUnitDirectory(directory));
    }

    private static void allSkippedJUnitIsRejected(Path root) throws Exception {
        Path directory = Files.createDirectory(root.resolve("junit-all-skipped"));
        Files.writeString(directory.resolve("TEST-Skipped.xml"),
                "<testsuite name=\"skipped\" tests=\"1\" skipped=\"1\"><testcase name=\"one\"><skipped/></testcase></testsuite>\n");
        expectFailure("JUnit report with no executed tests", () -> ReportValidator.validateJUnitDirectory(directory));
    }

    private static void inconsistentJUnitIsRejected(Path root) throws Exception {
        Path directory = Files.createDirectory(root.resolve("junit-inconsistent"));
        Files.writeString(directory.resolve("TEST-Inconsistent.xml"),
                "<testsuite name=\"sample\" tests=\"2\"><testcase name=\"one\"/></testsuite>\n");
        expectFailure("inconsistent JUnit report", () -> ReportValidator.validateJUnitDirectory(directory));
    }

    private static void inconsistentSkippedJUnitIsRejected(Path root) throws Exception {
        Path directory = Files.createDirectory(root.resolve("junit-inconsistent-skipped"));
        Files.writeString(directory.resolve("TEST-InconsistentSkipped.xml"),
                "<testsuite name=\"sample\" tests=\"1\" skipped=\"1\"><testcase name=\"one\"/></testsuite>\n");
        expectFailure("inconsistent JUnit skipped count", () -> ReportValidator.validateJUnitDirectory(directory));
    }

    private static void externalDtdIsRejected(Path root) throws Exception {
        Path directory = Files.createDirectory(root.resolve("junit-external-dtd"));
        Path externalDtd = Files.writeString(root.resolve("external-report.dtd"), "not a DTD");
        String report = "<!DOCTYPE testsuite SYSTEM \"" + externalDtd.toUri() + "\">\n" +
                "<testsuite name=\"sample\" tests=\"1\"><testcase name=\"one\"/></testsuite>\n";
        Files.writeString(directory.resolve("TEST-ExternalDtd.xml"), report);
        expectFailure("external DTD", () -> ReportValidator.validateJUnitDirectory(directory));
    }

    private static void externalEntityIsRejected(Path root) throws Exception {
        Path directory = Files.createDirectory(root.resolve("junit-external-entity"));
        Path externalValue = Files.writeString(root.resolve("external-test-count.txt"), "1");
        String report = "<!DOCTYPE testsuite [<!ENTITY testCount SYSTEM \"" + externalValue.toUri() + "\">]>\n" +
                "<testsuite name=\"sample\" tests=\"&testCount;\" skipped=\"0\">" +
                "<testcase name=\"one\"/></testsuite>\n";
        Files.writeString(directory.resolve("TEST-ExternalEntity.xml"), report);
        expectFailure("external XML entity", () -> ReportValidator.validateJUnitDirectory(directory));
    }

    private static void validJaCoCoIsAccepted(Path root) throws Exception {
        Path report = Files.writeString(root.resolve("jacoco-valid.xml"), VALID_JACOCO);
        String result = ReportValidator.validateJaCoCoReport(report);
        require(result.contains("packages=1, counters=1"), "valid JaCoCo report structure");
    }

    private static void unknownJaCoCoDoctypeIsRejected(Path root) throws Exception {
        String report = "<!DOCTYPE report SYSTEM \"file:///external.dtd\"><report name=\"sample\">" +
                "<package name=\"example\"><counter missed=\"0\" covered=\"1\"/></package></report>\n";
        Path path = Files.writeString(root.resolve("jacoco-unknown-doctype.xml"), report);
        expectFailure("unrecognized JaCoCo document type", () -> ReportValidator.validateJaCoCoReport(path));
    }

    private static void malformedJaCoCoIsRejected(Path root) throws Exception {
        Path report = Files.writeString(root.resolve("jacoco-malformed.xml"), "<report>");
        expectFailure("malformed JaCoCo report", () -> ReportValidator.validateJaCoCoReport(report));
    }

    private static void emptyJaCoCoIsRejected(Path root) throws Exception {
        Path report = Files.createFile(root.resolve("jacoco-empty.xml"));
        expectFailure("empty JaCoCo report", () -> ReportValidator.validateJaCoCoReport(report));
    }

    private static void expectFailure(String description, CheckedAction action) throws Exception {
        try {
            action.run();
            throw new AssertionError("Expected rejection: " + description);
        } catch (IOException | SAXException expected) {
            // The report validator must reject this fixture.
        }
    }

    private static void require(boolean condition, String description) {
        if (!condition) {
            throw new AssertionError("Unexpected validation result: " + description);
        }
    }

    @FunctionalInterface
    private interface CheckedAction {
        void run() throws Exception;
    }
}