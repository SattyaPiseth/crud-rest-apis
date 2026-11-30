import java.io.IOException;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import javax.xml.XMLConstants;
import javax.xml.parsers.DocumentBuilder;
import javax.xml.parsers.DocumentBuilderFactory;
import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.NodeList;
import org.xml.sax.ErrorHandler;
import org.xml.sax.InputSource;
import org.xml.sax.SAXException;
import org.xml.sax.SAXParseException;

public final class ReportValidator {
    private ReportValidator() {}

    public static void main(String[] args) throws Exception {
        if (args.length != 2) {
            throw new IllegalArgumentException("Usage: ReportValidator <junit|jacoco> <path>");
        }

        switch (args[0]) {
            case "junit" -> System.out.println(validateJUnitDirectory(Path.of(args[1])));
            case "jacoco" -> System.out.println(validateJaCoCoReport(Path.of(args[1])));
            default -> throw new IllegalArgumentException("Unsupported report type: " + args[0]);
        }
    }

    static String validateJUnitDirectory(Path directory) throws Exception {
        if (!Files.isDirectory(directory)) {
            throw new IOException("JUnit report directory is missing: " + directory);
        }

        List<Path> reports;
        try (var files = Files.walk(directory)) {
            reports = files.filter(Files::isRegularFile)
                    .filter(path -> path.getFileName().toString().startsWith("TEST-"))
                    .filter(path -> path.getFileName().toString().endsWith(".xml"))
                    .sorted()
                    .toList();
        }
        if (reports.isEmpty()) {
            throw new IOException("No JUnit XML reports found in: " + directory);
        }

        long totalExecutedTests = 0;
        long totalSkippedTests = 0;
        for (Path report : reports) {
            Document document = parse(report);
            Element root = document.getDocumentElement();
            if (!"testsuite".equals(root.getTagName()) && !"testsuites".equals(root.getTagName())) {
                throw new IOException("Unexpected JUnit XML root element in " + report + ": " + root.getTagName());
            }
            if (!root.hasAttribute("tests")) {
                throw new IOException("JUnit XML is missing its tests count in: " + report);
            }

            long declaredTests = parseNonNegativeLong(root.getAttribute("tests"), "tests", report);
            long declaredSkipped = root.hasAttribute("skipped")
                    ? parseNonNegativeLong(root.getAttribute("skipped"), "skipped", report)
                    : 0;
            NodeList testcases = document.getElementsByTagName("testcase");
            long testcaseCount = testcases.getLength();
            if (declaredTests != testcaseCount) {
                throw new IOException("JUnit test count does not match testcase elements in: " + report);
            }
            long skippedCaseCount = 0;
            for (int index = 0; index < testcases.getLength(); index++) {
                Element testcase = (Element) testcases.item(index);
                if (testcase.getElementsByTagName("skipped").getLength() > 0) {
                    skippedCaseCount++;
                }
            }
            if (declaredSkipped > declaredTests || declaredSkipped != skippedCaseCount) {
                throw new IOException("JUnit skipped count does not match testcase data in: " + report);
            }
            totalExecutedTests += declaredTests - declaredSkipped;
            totalSkippedTests += declaredSkipped;
        }

        if (totalExecutedTests == 0) {
            throw new IOException("JUnit XML reports contain zero executed tests: " + directory);
        }
        return "JUnit XML validated: reports=" + reports.size() + ", executedTests=" + totalExecutedTests
                + ", skippedTests=" + totalSkippedTests;
    }

    static String validateJaCoCoReport(Path report) throws Exception {
        Document document = parseJaCoCo(report);
        Element root = document.getDocumentElement();
        if (!"report".equals(root.getTagName())) {
            throw new IOException("Unexpected JaCoCo XML root element: " + root.getTagName());
        }

        NodeList packages = document.getElementsByTagName("package");
        NodeList counters = document.getElementsByTagName("counter");
        if (packages.getLength() == 0 || counters.getLength() == 0) {
            throw new IOException("JaCoCo XML is missing package or coverage counter data: " + report);
        }
        for (int index = 0; index < counters.getLength(); index++) {
            Element counter = (Element) counters.item(index);
            parseNonNegativeLong(counter.getAttribute("missed"), "missed", report);
            parseNonNegativeLong(counter.getAttribute("covered"), "covered", report);
        }
        return "JaCoCo XML validated: packages=" + packages.getLength() + ", counters=" + counters.getLength();
    }

    private static Document parse(Path path) throws Exception {
        validateXmlFile(path);
        return secureDocumentBuilder().parse(path.toFile());
    }

    private static Document parseJaCoCo(Path path) throws Exception {
        validateXmlFile(path);
        String xml = Files.readString(path, StandardCharsets.UTF_8);
        String doctype = "<!DOCTYPE report PUBLIC \"-//JACOCO//DTD Report 1.1//EN\" \"report.dtd\">";
        int doctypeStart = xml.indexOf("<!DOCTYPE");
        if (doctypeStart >= 0) {
            int doctypeEnd = xml.indexOf('>', doctypeStart);
            int rootStart = xml.indexOf("<report");
            if (doctypeEnd < 0 || rootStart < 0 || doctypeStart > rootStart
                    || !doctype.equals(xml.substring(doctypeStart, doctypeEnd + 1))
                    || xml.indexOf("<!DOCTYPE", doctypeEnd + 1) >= 0) {
                throw new IOException("Unexpected JaCoCo XML document type: " + path);
            }
            xml = xml.substring(0, doctypeStart) + xml.substring(doctypeEnd + 1);
        }
        InputSource source = new InputSource(new StringReader(xml));
        source.setSystemId(path.toUri().toString());
        return secureDocumentBuilder().parse(source);
    }

    private static void validateXmlFile(Path path) throws IOException {
        if (!Files.isRegularFile(path) || Files.size(path) == 0) {
            throw new IOException("XML report is missing or empty: " + path);
        }
    }

    private static DocumentBuilder secureDocumentBuilder() throws Exception {
        DocumentBuilderFactory factory = DocumentBuilderFactory.newInstance();
        factory.setFeature(XMLConstants.FEATURE_SECURE_PROCESSING, true);
        factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
        factory.setFeature("http://xml.org/sax/features/external-general-entities", false);
        factory.setFeature("http://xml.org/sax/features/external-parameter-entities", false);
        factory.setFeature("http://apache.org/xml/features/nonvalidating/load-external-dtd", false);
        factory.setXIncludeAware(false);
        factory.setExpandEntityReferences(false);
        factory.setAttribute(XMLConstants.ACCESS_EXTERNAL_DTD, "");
        factory.setAttribute(XMLConstants.ACCESS_EXTERNAL_SCHEMA, "");

        var builder = factory.newDocumentBuilder();
        builder.setErrorHandler(new ErrorHandler() {
            @Override
            public void warning(SAXParseException exception) throws SAXException {
                throw exception;
            }

            @Override
            public void error(SAXParseException exception) throws SAXException {
                throw exception;
            }

            @Override
            public void fatalError(SAXParseException exception) throws SAXException {
                throw exception;
            }
        });
        builder.setEntityResolver((publicId, systemId) -> {
            if (publicId != null || systemId != null) {
                return new InputSource(new StringReader(""));
            }
            throw new SAXException("Unexpected XML entity resolution request");
        });
        return builder;
    }

    private static long parseNonNegativeLong(String value, String attribute, Path report) throws IOException {
        try {
            long parsed = Long.parseLong(value);
            if (parsed < 0) {
                throw new NumberFormatException("negative value");
            }
            return parsed;
        } catch (NumberFormatException exception) {
            throw new IOException("Invalid " + attribute + " count in XML report: " + report, exception);
        }
    }
}