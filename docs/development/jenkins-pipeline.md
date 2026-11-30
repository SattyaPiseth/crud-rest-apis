# Jenkins pipeline operations

## Reproducibility and Quality Gate ownership

The normal application pipeline (`Jenkinsfile`) uses
`@Library('shared-library') _` so centrally managed consumers continue to
receive the released Shared Library version. The isolated acceptance pipeline
is a separate `Jenkinsfile.acceptance` and pins revision
`382ce953e541266589013363a91e8dac44ec02f9`. Pinning makes acceptance behavior
reproducible, but it does not automatically receive later library fixes; update
the pin only after reviewing and testing a specific revision.

The pinned `runSonarScan` Shared Library step owns the server-side analysis
completion and the single Quality Gate wait/enforcement. Do not add a separate
`waitForQualityGate` step. A 30-minute pipeline timeout bounds the complete run;
the Shared Library's internal Quality Gate policy remains unchanged, although
the outer pipeline deadline can terminate the job first if the overall run
exceeds 30 minutes.

## Exact-SHA and isolated-project acceptance

- Routine builds may leave `EXPECTED_SHA` blank or provide a full 40-character
  SHA. The acceptance pipeline requires it and stops before build work unless
  the checkout matches exactly. `.jenkins-sonar/application-sha.txt` records
  the checked-out SHA.
- The acceptance pipeline defaults `SONAR_PROJECT_KEY_OVERRIDE` to
  `crud-rest-apis-acceptance`, validates its syntax, and rejects any value other
  than that fixed key. Provision that isolated project and scope the Jenkins
  Sonar credential to it only. The parameter is never interpolated into a shell
  command. The normal application pipeline has no project-key override.
- The preflight artifact records the versions from the configured
  `temurin-27` and `temurin-21` Jenkins tools. This proves tool availability,
  not which JVM the scanner engine actually used. Confirm the scanner JVM from
  the SonarScanner startup line in that build's console output and retain the
  build URL/SHA with the acceptance record.
- The pipeline snapshots scanner-related values through explicit `env.PROPERTY`
  access before the Shared Library call, including
  `SONAR_SCANNER_SKIP_JRE_PROVISIONING` and `SONAR_SCANNER_JAVA_EXE_PATH`, then
  compares them through explicit property access afterward. It reports only
  variable names, never values. If analysis fails and a value leaked, the
  pipeline logs the affected names and rethrows the original scanner failure;
  a restoration issue after successful analysis fails the stage.

Build #4 of the isolated Managed-Scanner-JDK-Acceptance job is partial
operational acceptance: it verified the requested revisions, agent/JDK
preflight, all 15 validator fixtures, 42 JUnit reports with 292 executed tests
and no skips, and JaCoCo structure (21 packages, 2,588 counters). It then
stopped before SonarQube execution because the Groovy Sandbox rejected dynamic
`env[name]` access in the restoration check. The check now uses explicit
environment properties; rerun the isolated acceptance job to verify sandbox
execution, scanner runtime, analysis, and Quality Gate. Build #4 is not evidence
of SonarQube analysis or a Quality Gate result.

## Reports, artifacts, and warnings

After Gradle succeeds, the dependency-free JDK XML validator recursively checks
`build/test-results/test` for `TEST-*.xml` files, matching Gradle's configured
test-result root. It validates each report's declared test and skipped counts
against testcase elements and requires at least one executed (non-skipped) test.
It also requires a valid, nonempty JaCoCo XML report with package and counter
data. Fifteen fixture cases cover recursive/multiple reports, missing and empty
reports, malformed/count-inconsistent XML, all-skipped tests, external DTD/entity
rejection, and valid/invalid JaCoCo reports. JUnit rejects all `DOCTYPE`
declarations. JaCoCo accepts only its exact standard public DTD signature,
strips that declaration before parsing, and rejects other document types; no
external DTD is fetched. External entity access and XInclude are disabled.
If Gradle fails, stage post-actions still publish available test/coverage
reports without replacing the original Gradle failure with a missing-report
error.

The earlier local validation result of one report/five tests came from the
focused `KafkaReceiptConsumerConfigurationTests` run (its XML names that suite
and reports `tests="5"`); it was not full-suite evidence. The full pipeline runs
the unrestricted Gradle `test` task, and the validator then checks every report
in the test-result root.

The artifact allowlist retains JUnit XML, JaCoCo output, checked-out SHA, JDK
preflight, validation summaries, and compiled accessor signatures. Raw
`sonar-project.properties`, Gradle classpath properties, scanner debug logs,
warning-count files whose format has not been reviewed, and environment dumps
are not archived because generated properties may contain paths or sensitive
configuration. Review any future artifact addition for credential, token,
authorization-header, and environment leakage.

The existing Java 27 analyzer compatibility policy is deliberately unchanged:

- `scannerFinalFieldCompatibility: true` retains the established compatibility
  behavior; do not treat it as evidence that Java 27 is fully supported.
- `failOnUnresolvedTypes: false` allows analyzer unresolved-type diagnostics to
  remain warnings rather than build failures.
- `failOnScannerWarnings: false` likewise does not make scanner warnings fail
  the build.

Keep these settings until a compatible analyzer is established and the
Java 27 semantic-analysis warnings have been reassessed. A passing Quality Gate
does not prove complete semantic analysis while these policies remain relaxed.

## Isolated Jenkins acceptance procedure

1. Configure a separate authorized Jenkins pipeline job to load
   `Jenkinsfile.acceptance` from the reviewed feature branch; do not change the
   normal application job's script path or Shared Library release policy.
2. Provision SonarQube project `crud-rest-apis-acceptance` and scope the job's
   Sonar credential to that project; do not use the production key or data.
3. Trigger the acceptance job with `EXPECTED_SHA` set to the exact reviewed
   commit. Leave `SONAR_PROJECT_KEY_OVERRIDE` at its fixed acceptance value.
4. Confirm the checkout log and archived `application-sha.txt` match the
   requested SHA. Confirm Linux, Git, Docker daemon/Linux-container, and both
   managed JDK tool preflights pass.
5. Confirm the Gradle command uses Java 27 and `--warning-mode all`, all 15
   validator fixtures pass, the executed JUnit count is nonzero, and JaCoCo
   validation succeeds.
   Confirm the same JaCoCo XML is imported by the Sonar analysis.
6. In this build's console, inspect the scanner startup line to confirm the
   engine actually ran on the managed Java 21 runtime; do not use the JDK
   preflight artifact as a substitute.
7. Confirm the scanner environment restoration message, completed server-side
   analysis, and the Shared Library's Quality Gate result for the isolated key.
   Record the build URL/number, exact SHA, scanner JVM line, test totals,
   coverage import, analyzer diagnostics, and gate status.
8. Review archived artifacts and verify that no credentials, authorization
   headers, raw property files, or unrestricted environment data were retained.

The repository currently has no local Groovy/Jenkins declarative linter or
authorized Jenkins linter endpoint configured. Validate the selected script
path with the Jenkins Declarative Linter in the authorized Jenkins instance
before running the acceptance pipeline.

## Rollback

If the pipeline fails validation or the pinned Shared Library is unavailable,
stop acceptance runs and review the Jenkins console error. Roll back the
reviewed changes to `Jenkinsfile`, `Jenkinsfile.acceptance`, the report-validator
helper, and this document through normal source control; do not force-push, edit
global Jenkins settings, weaken the Quality Gate, or modify the Shared Library.
Preserve the failing build's SHA and sanitized reports before rollback so the
failure remains diagnosable.