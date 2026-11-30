@Library('shared-library') _

pipeline {
    agent any

    options {
        timestamps()
        disableConcurrentBuilds()
        buildDiscarder(logRotator(numToKeepStr: '20', artifactNumToKeepStr: '10'))
        skipDefaultCheckout(true)
        timeout(time: 30, unit: 'MINUTES')
    }

    parameters {
        string(name: 'EXPECTED_SHA', defaultValue: '', description: 'Optional full 40-character commit SHA required for a routine branch run.')
    }

    environment {
        PROJECT_NAME = 'crud-rest-apis'
    }

    stages {
        stage('Checkout') {
            steps {
                deleteDir()
                checkout scm
                script {
                    def checkedOutSha = sh(script: 'git rev-parse HEAD', returnStdout: true).trim()
                    if (!(checkedOutSha ==~ /[0-9a-f]{40}/)) {
                        error('Checkout did not resolve to a full 40-character Git commit SHA.')
                    }
                    def expectedSha = params.EXPECTED_SHA?.trim()
                    if (expectedSha) {
                        if (!(expectedSha ==~ /(?i)[0-9a-f]{40}/)) {
                            error('EXPECTED_SHA must be a full 40-character hexadecimal commit SHA.')
                        }
                        if (checkedOutSha != expectedSha.toLowerCase()) {
                            error("Checked out SHA ${checkedOutSha} does not match EXPECTED_SHA.")
                        }
                    }

                    env.APPLICATION_SHA = checkedOutSha
                    env.SONAR_PROJECT_KEY = env.PROJECT_NAME
                    sh 'mkdir -p .jenkins-sonar'
                    writeFile file: '.jenkins-sonar/application-sha.txt', text: "${checkedOutSha}\n"
                    echo "Checked out application SHA: ${checkedOutSha}"
                    echo "SonarQube project key: ${env.SONAR_PROJECT_KEY}"
                }
            }
        }

        stage('Verify Agent Prerequisites and JDK Tools') {
            steps {
                script {
                    sh '''#!/bin/sh
set -eu
test "$(uname -s)" = Linux || { echo 'A Linux Jenkins agent is required.' >&2; exit 1; }
command -v git >/dev/null 2>&1 || { echo 'Git is required on the Jenkins agent.' >&2; exit 1; }
git --version
command -v docker >/dev/null 2>&1 || { echo 'Docker CLI is required on the Jenkins agent.' >&2; exit 1; }
docker --version
docker_os="$(docker info --format '{{.OSType}}')"
test "$docker_os" = linux || { echo 'Docker daemon must support Linux containers.' >&2; exit 1; }
'''
                    def jdkEvidence = []
                    [[purpose: 'Application compilation and tests', name: 'temurin-27'],
                     [purpose: 'Managed SonarScanner runtime', name: 'temurin-21']].each { jdk ->
                        def jdkHome = tool(name: jdk.name, type: 'hudson.model.JDK')
                        withEnv(["JAVA_HOME=${jdkHome}", "PATH+JDK=${jdkHome}/bin"]) {
                            def versionOutput = sh(script: 'java -version 2>&1 && javac -version 2>&1',
                                    returnStdout: true).trim().replace('\n', ' | ')
                            echo "${jdk.purpose} preflight (${jdk.name}): ${versionOutput}"
                            jdkEvidence << "${jdk.purpose}: ${jdk.name}\n${versionOutput}"
                        }
                    }
                    writeFile file: '.jenkins-sonar/jdk-preflight.txt', text: jdkEvidence.join('\n\n') + '\n'
                }
            }
        }

        stage('Verify Gradle Project') {
            steps {
                script {
                    if (!fileExists('gradlew') || !fileExists('build.gradle')) {
                        error('Expected the crud-rest-apis Gradle wrapper and build.gradle.')
                    }
                }
            }
        }

        stage('Test and Coverage') {
            steps {
                script {
                    def jdkHome = tool(name: 'temurin-27', type: 'hudson.model.JDK')
                    withEnv(["JAVA_HOME=${jdkHome}", "PATH+JDK=${jdkHome}/bin"]) {
                        sh '''#!/bin/sh
set -eu
# Integration tests use PostgreSQL and Kafka Testcontainers; the agent preflight
# above verifies Linux Docker daemon connectivity and Linux-container support.
mkdir -p .jenkins-sonar/report-validator
"$JAVA_HOME/bin/javac" -Xlint:all -d .jenkins-sonar/report-validator \
    scripts/ci/ReportValidator.java scripts/ci/ReportValidatorTests.java
"$JAVA_HOME/bin/java" -cp .jenkins-sonar/report-validator ReportValidatorTests
sh ./gradlew --no-daemon --warning-mode all test jacocoTestReport
# Strict validation runs only after Gradle succeeds; post actions still publish
# any test results that Gradle produced when the test command fails.
"$JAVA_HOME/bin/java" -cp .jenkins-sonar/report-validator ReportValidator junit build/test-results/test \
    > .jenkins-sonar/junit-validation.txt
cat .jenkins-sonar/junit-validation.txt
"$JAVA_HOME/bin/java" -cp .jenkins-sonar/report-validator ReportValidator jacoco \
    build/reports/jacoco/test/jacocoTestReport.xml > .jenkins-sonar/jacoco-validation.txt
cat .jenkins-sonar/jacoco-validation.txt
"$JAVA_HOME/bin/javap" -classpath build/classes/java/main \
    sattya.piseth.crudrestapis.shared.domain.TenantEntity \
    sattya.piseth.crudrestapis.notification.application.IngestionResult \
    > .jenkins-sonar/accessor-signatures.txt
'''
                    }
                }
            }
            post {
                always {
                    // Keep reports visible after Gradle failures without allowing missing reports to mask them.
                    junit(testResults: 'build/test-results/test/TEST-*.xml', allowEmptyResults: true)
                    archiveArtifacts(
                        artifacts: 'build/reports/jacoco/test/**,build/test-results/test/TEST-*.xml,' +
                                '.jenkins-sonar/application-sha.txt,.jenkins-sonar/jdk-preflight.txt,' +
                                '.jenkins-sonar/junit-validation.txt,.jenkins-sonar/jacoco-validation.txt,' +
                                '.jenkins-sonar/accessor-signatures.txt',
                        allowEmptyArchive: true
                    )
                }
            }
        }

        stage('SonarQube Analysis') {
            steps {
                script {
                    def javaHomeBefore = env.JAVA_HOME
                    def pathBefore = env.PATH
                    def scannerJavaHomeBefore = env.SONAR_SCANNER_JAVA_HOME
                    def scannerHomeBefore = env.SONAR_SCANNER_HOME
                    def scannerSkipJreProvisioningBefore = env.SONAR_SCANNER_SKIP_JRE_PROVISIONING
                    def scannerJavaExePathBefore = env.SONAR_SCANNER_JAVA_EXE_PATH
                    def scannerOptsBefore = env.SONAR_SCANNER_OPTS
                    def scannerJavaOptsBefore = env.SONAR_SCANNER_JAVA_OPTS
                    def sonarUserHomeBefore = env.SONAR_USER_HOME
                    def sonarHostUrlBefore = env.SONAR_HOST_URL
                    def sonarTokenBefore = env.SONAR_TOKEN
                    writeFile file: '.jenkins-sonar/scanner-runtime-evidence.txt', text:
                            "Configured scanner JDK tool: temurin-21\n" +
                            'JDK preflight is not proof of the engine runtime. Confirm the Java version in ' +
                            'this build\'s SonarScanner startup output.\n'

                    // The Shared Library owns the single server-side Quality Gate wait and enforcement.
                    def scanFailure = null
                    try {
                        runSonarScan(
                            projectKey: env.SONAR_PROJECT_KEY,
                            projectName: env.PROJECT_NAME,
                            jdkToolName: 'temurin-27',
                            scannerJdkToolName: 'temurin-21',
                            scannerToolName: 'sonar-scanner',
                            installationName: 'sonarqube',
                            debug: false,
                            scannerDebug: false,
                            captureWarnings: true,
                            detectTests: true,
                            detectJacoco: true,
                            coveragePaths: 'build/reports/jacoco/test/jacocoTestReport.xml',
                            // Keep Java 27 compatibility policy unchanged pending analyzer support; see pipeline docs.
                            scannerFinalFieldCompatibility: true,
                            failOnUnresolvedTypes: false,
                            failOnScannerWarnings: false
                        )
                    } catch (Exception exception) {
                        scanFailure = exception
                    }

                    def leakedEnvironment = []
                    if (env.JAVA_HOME != javaHomeBefore) leakedEnvironment << 'JAVA_HOME'
                    if (env.PATH != pathBefore) leakedEnvironment << 'PATH'
                    if (env.SONAR_SCANNER_JAVA_HOME != scannerJavaHomeBefore) leakedEnvironment << 'SONAR_SCANNER_JAVA_HOME'
                    if (env.SONAR_SCANNER_HOME != scannerHomeBefore) leakedEnvironment << 'SONAR_SCANNER_HOME'
                    if (env.SONAR_SCANNER_SKIP_JRE_PROVISIONING != scannerSkipJreProvisioningBefore) {
                        leakedEnvironment << 'SONAR_SCANNER_SKIP_JRE_PROVISIONING'
                    }
                    if (env.SONAR_SCANNER_JAVA_EXE_PATH != scannerJavaExePathBefore) {
                        leakedEnvironment << 'SONAR_SCANNER_JAVA_EXE_PATH'
                    }
                    if (env.SONAR_SCANNER_OPTS != scannerOptsBefore) leakedEnvironment << 'SONAR_SCANNER_OPTS'
                    if (env.SONAR_SCANNER_JAVA_OPTS != scannerJavaOptsBefore) leakedEnvironment << 'SONAR_SCANNER_JAVA_OPTS'
                    if (env.SONAR_USER_HOME != sonarUserHomeBefore) leakedEnvironment << 'SONAR_USER_HOME'
                    if (env.SONAR_HOST_URL != sonarHostUrlBefore) leakedEnvironment << 'SONAR_HOST_URL'
                    if (env.SONAR_TOKEN != sonarTokenBefore) leakedEnvironment << 'SONAR_TOKEN'
                    if (!leakedEnvironment.isEmpty()) {
                        if (scanFailure == null) {
                            error('SonarScanner environment was not restored for: ' + leakedEnvironment.join(', '))
                        }
                        echo 'SonarScanner environment restoration issue after failed analysis; affected variables: ' +
                                leakedEnvironment.join(', ')
                    }
                    if (scanFailure != null) {
                        throw scanFailure
                    }
                    echo 'SonarScanner-managed environment variables were restored to their pre-scan values.'
                }
            }
        }
    }

    post {
        success { echo '[SUCCESS] Tests, coverage generation and Quality Gate passed.' }
        failure { echo '[FAILED] Inspect test results and the SonarQube Quality Gate conditions.' }
        unstable { echo '[UNSTABLE] Jenkins pipeline unstable.' }
        always {
            echo "Pipeline: ${env.JOB_NAME}; Build: ${env.BUILD_NUMBER}; Result: ${currentBuild.currentResult}"
            echo "Build URL: ${env.BUILD_URL}"
            // Archive reviewed metadata only; raw scanner/classpath properties and debug/environment dumps are excluded.
            archiveArtifacts(
                artifacts: '.jenkins-sonar/application-sha.txt,.jenkins-sonar/jdk-preflight.txt,' +
                        '.jenkins-sonar/scanner-runtime-evidence.txt,.jenkins-sonar/accessor-signatures.txt,' +
                        '.jenkins-sonar/junit-validation.txt,.jenkins-sonar/jacoco-validation.txt',
                allowEmptyArchive: true
            )
        }
        cleanup {
            cleanWs(deleteDirs: true, disableDeferredWipeout: true)
        }
    }
}
