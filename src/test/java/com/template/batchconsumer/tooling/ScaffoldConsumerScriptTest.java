package com.template.batchconsumer.tooling;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("Consumer scaffolding script")
class ScaffoldConsumerScriptTest {

    private static final Path SCAFFOLD_SCRIPT = Path.of("scripts", "scaffold-consumer.sh");
    private static final Path SOURCE_ROOT = Path.of("src");
    private static final String ROOT_FLAG = "--root";
    private static final String FEATURE_NAME = "order-created";
    private static final String PACKAGE_SEGMENT = "ordercreated";
    private static final String PASCAL_NAME = "OrderCreated";
    private static final String CAMEL_NAME = "orderCreated";
    private static final String CONSUMER_ID = FEATURE_NAME + "-consumer";
    private static final String SOURCE_NAME = FEATURE_NAME + "-events";
    private static final String DLQ_SOURCE_NAME = FEATURE_NAME + "-events-dlt";
    private static final String PROPERTY_PREFIX = "consumer." + FEATURE_NAME;
    private static final String CONTAINER_FACTORY = CAMEL_NAME + "KafkaListenerContainerFactory";
    private static final String PAYLOAD_FACTORY_METHOD = CAMEL_NAME + "Payload";
    private static final String MAIN_BASE = "src/main/java/com/template/batchconsumer";
    private static final String TEST_BASE = "src/test/java/com/template/batchconsumer";
    private static final String EXPECTED_PACKAGE = "package com.template.batchconsumer.application." + PACKAGE_SEGMENT + ";";
    private static final List<String> FORBIDDEN_REFERENCES = List.of(
            "SamplePayload",
            "SampleMessageProcessor",
            "SampleKafkaListenerAdapter",
            "SampleFixture",
            "SampleConsumerProperties",
            "application.sample",
            "consumer.sample",
            "sampleKafkaListenerContainerFactory",
            "samplePayload",
            "sample-consumer",
            "sample-events",
            "scripts/scaffold-consumer.sh");
    private static final Pattern SAMPLE_WORD_PATTERN = Pattern.compile("\\bSample");
    private static final long PROCESS_TIMEOUT_SECONDS = 5L;

    @TempDir
    Path tempDir;

    private record ScriptResult(int exitCode, String stdout, String stderr) {
    }

    private Path copySourcesToTempWorkspace() throws IOException {
        return copySourcesToTempWorkspace("workspace");
    }

    private Path copySourcesToTempWorkspace(String directoryName) throws IOException {
        Path workspace = tempDir.resolve(directoryName);
        Path targetSrc = workspace.resolve(SOURCE_ROOT);
        try (Stream<Path> paths = Files.walk(SOURCE_ROOT)) {
            for (Path source : paths.toList()) {
                Path destination = targetSrc.resolve(SOURCE_ROOT.relativize(source));
                if (Files.isDirectory(source)) {
                    Files.createDirectories(destination);
                } else {
                    Files.copy(source, destination);
                }
            }
        }
        return workspace;
    }

    private void assertNoGeneratedFilesOrNewDirectories(Path workspace) {
        assertThat(generatedPayloadPath(workspace).getParent()).doesNotExist();
        assertThat(generatedListenerPath(workspace)).doesNotExist();
        assertThat(generatedProcessorTestPath(workspace).getParent()).doesNotExist();
        assertThat(generatedListenerTestPath(workspace)).doesNotExist();
        assertThat(generatedFixturePath(workspace)).doesNotExist();
    }

    private ScriptResult runScript(String... args) throws IOException, InterruptedException {
        Path logsDir = Files.createDirectories(tempDir.resolve("logs"));
        Path stdoutFile = Files.createTempFile(logsDir, "scaffold-stdout-", ".log");
        Path stderrFile = Files.createTempFile(logsDir, "scaffold-stderr-", ".log");
        List<String> command = Stream.concat(
                Stream.of(SCAFFOLD_SCRIPT.toAbsolutePath().toString()),
                Stream.of(args)).toList();

        Process process = new ProcessBuilder(command)
                .redirectOutput(stdoutFile.toFile())
                .redirectError(stderrFile.toFile())
                .start();
        process.getOutputStream().close();

        boolean completed = process.waitFor(PROCESS_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        if (!completed) {
            process.destroyForcibly();
            process.waitFor(PROCESS_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            throw new AssertionError("Scaffold script timed out after " + PROCESS_TIMEOUT_SECONDS + " seconds");
        }
        return new ScriptResult(
                process.exitValue(),
                Files.readString(stdoutFile, StandardCharsets.UTF_8),
                Files.readString(stderrFile, StandardCharsets.UTF_8));
    }

    private Path generatedPayloadPath(Path workspace) {
        return workspace.resolve(MAIN_BASE + "/application/" + PACKAGE_SEGMENT + "/" + PASCAL_NAME + "Payload.java");
    }

    private Path generatedProcessorPath(Path workspace) {
        return workspace.resolve(MAIN_BASE + "/application/" + PACKAGE_SEGMENT + "/" + PASCAL_NAME + "MessageProcessor.java");
    }

    private Path generatedListenerPath(Path workspace) {
        return workspace.resolve(MAIN_BASE + "/adapter/in/kafka/" + PASCAL_NAME + "KafkaListenerAdapter.java");
    }

    private Path generatedProcessorTestPath(Path workspace) {
        return workspace.resolve(TEST_BASE + "/application/" + PACKAGE_SEGMENT + "/" + PASCAL_NAME + "MessageProcessorTest.java");
    }

    private Path generatedListenerTestPath(Path workspace) {
        return workspace.resolve(TEST_BASE + "/adapter/in/kafka/" + PASCAL_NAME + "KafkaListenerAdapterTest.java");
    }

    private Path generatedFixturePath(Path workspace) {
        return workspace.resolve(TEST_BASE + "/fixture/" + PASCAL_NAME + "Fixture.java");
    }

    private List<Path> allGeneratedPaths(Path workspace) {
        return List.of(
                generatedPayloadPath(workspace),
                generatedProcessorPath(workspace),
                generatedListenerPath(workspace),
                generatedProcessorTestPath(workspace),
                generatedListenerTestPath(workspace),
                generatedFixturePath(workspace));
    }

    @Nested
    @DisplayName("script contract")
    class ScriptContract {

        @Test
        @DisplayName("scaffold script exists as an executable file")
        void scaffoldScriptExistsAndIsExecutable() {
            // Arrange
            Path script = SCAFFOLD_SCRIPT;

            // Act
            boolean isRegularFile = Files.isRegularFile(script);
            boolean isExecutable = Files.isExecutable(script);

            // Assert
            assertThat(isRegularFile).isTrue();
            assertThat(isExecutable).isTrue();
        }

        @Test
        @DisplayName("missing sample source files fail cleanly without creating output")
        void missingSampleSourcesFailCleanly() throws IOException, InterruptedException {
            // Arrange
            Path emptyWorkspace = Files.createDirectories(tempDir.resolve("empty-workspace"));
            Path missingSampleSource = emptyWorkspace.resolve(MAIN_BASE + "/application/sample/SamplePayload.java");

            // Act
            ScriptResult result = runScript(FEATURE_NAME, ROOT_FLAG, emptyWorkspace.toString());

            // Assert
            assertThat(result.exitCode()).isNotZero();
            assertThat(result.stdout()).isEmpty();
            assertThat(result.stderr()).contains(emptyWorkspace.relativize(missingSampleSource).toString());
            assertThat(generatedPayloadPath(emptyWorkspace)).doesNotExist();
        }
    }

    @Nested
    @DisplayName("scaffolding a valid feature")
    class ValidScaffold {

        @Test
        @DisplayName("generates all consumer files with renamed symbols and zero leftover sample references")
        void generatesCleanConsumerSliceFromLivingSample() throws IOException, InterruptedException {
            // Arrange
            Path workspace = copySourcesToTempWorkspace();

            // Act
            ScriptResult result = runScript(FEATURE_NAME, ROOT_FLAG, workspace.toString());

            // Assert
            assertThat(result.exitCode()).isZero();
            assertThat(result.stderr()).isEmpty();

            List<Path> generatedFiles = allGeneratedPaths(workspace);
            for (Path generatedFile : generatedFiles) {
                assertThat(generatedFile).isRegularFile();
                String content = Files.readString(generatedFile, StandardCharsets.UTF_8);
                for (String forbidden : FORBIDDEN_REFERENCES) {
                    assertThat(content)
                            .as("%s should not contain %s", generatedFile, forbidden)
                            .doesNotContain(forbidden);
                }
                assertThat(SAMPLE_WORD_PATTERN.matcher(content).find())
                        .as("%s should not contain leftover Sample symbol", generatedFile)
                        .isFalse();
            }

            assertThat(Files.readString(generatedPayloadPath(workspace), StandardCharsets.UTF_8))
                    .contains(EXPECTED_PACKAGE)
                    .contains("public record " + PASCAL_NAME + "Payload");
            assertThat(Files.readString(generatedProcessorPath(workspace), StandardCharsets.UTF_8))
                    .contains(EXPECTED_PACKAGE)
                    .contains("public class " + PASCAL_NAME + "MessageProcessor implements MessageProcessor<" + PASCAL_NAME + "Payload>");
            assertThat(Files.readString(generatedListenerPath(workspace), StandardCharsets.UTF_8))
                    .contains("public class " + PASCAL_NAME + "KafkaListenerAdapter")
                    .contains(PROPERTY_PREFIX + ".id")
                    .contains(PROPERTY_PREFIX + ".source")
                    .contains(PROPERTY_PREFIX + ".concurrency")
                    .contains(CONTAINER_FACTORY);
            assertThat(Files.readString(generatedProcessorTestPath(workspace), StandardCharsets.UTF_8))
                    .contains(EXPECTED_PACKAGE)
                    .contains("class " + PASCAL_NAME + "MessageProcessorTest")
                    .contains(PASCAL_NAME + "Fixture." + PAYLOAD_FACTORY_METHOD);
            assertThat(Files.readString(generatedListenerTestPath(workspace), StandardCharsets.UTF_8))
                    .contains("class " + PASCAL_NAME + "KafkaListenerAdapterTest")
                    .contains(PASCAL_NAME + "Fixture." + PAYLOAD_FACTORY_METHOD);
            assertThat(Files.readString(generatedFixturePath(workspace), StandardCharsets.UTF_8))
                    .contains("public final class " + PASCAL_NAME + "Fixture")
                    .contains(CONSUMER_ID)
                    .contains(SOURCE_NAME)
                    .contains(DLQ_SOURCE_NAME)
                    .contains(PAYLOAD_FACTORY_METHOD)
                    .doesNotContain("consumerProperties()");

            assertThat(result.stdout())
                    .contains("ApplicationConfig")
                    .contains("KafkaConsumerConfig")
                    .contains(PASCAL_NAME + "ConsumerProperties")
                    .contains("application.yml")
                    .contains("./mvnw test");
        }

        @Test
        @DisplayName("succeeds when the --root path contains spaces")
        void supportsRootDirectoryWithSpaces() throws IOException, InterruptedException {
            // Arrange
            Path workspace = copySourcesToTempWorkspace("workspace with spaces");

            // Act
            ScriptResult result = runScript(FEATURE_NAME, ROOT_FLAG, workspace.toString());

            // Assert
            assertThat(result.exitCode()).isZero();
            assertThat(result.stderr()).isEmpty();
            for (Path generatedFile : allGeneratedPaths(workspace)) {
                assertThat(generatedFile).isRegularFile();
            }
        }
    }

    @Nested
    @DisplayName("invalid arguments")
    class InvalidArguments {

        @ParameterizedTest
        @ValueSource(strings = {
                "OrderCreated",
                "123-bad",
                "order_created",
                "order--created",
                "order-created-",
                "-order",
                "bad/path",
                ""
        })
        @DisplayName("rejects invalid feature names with non-zero exit and stderr error")
        void rejectsInvalidFeatureNames(String invalidFeature) throws IOException, InterruptedException {
            // Arrange
            Path workspace = tempDir.resolve("unused-workspace");

            // Act
            ScriptResult result = runScript(invalidFeature, ROOT_FLAG, workspace.toString());

            // Assert
            assertThat(result.exitCode()).isNotZero();
            assertThat(result.stdout()).isEmpty();
            assertThat(result.stderr()).isNotBlank();
        }

        @Test
        @DisplayName("rejects missing feature argument")
        void rejectsMissingFeatureArgument() throws IOException, InterruptedException {
            // Arrange
            String[] noArgs = new String[0];

            // Act
            ScriptResult result = runScript(noArgs);

            // Assert
            assertThat(result.exitCode()).isNotZero();
            assertThat(result.stdout()).isEmpty();
            assertThat(result.stderr()).isNotBlank();
        }

        @Test
        @DisplayName("rejects unknown option flags")
        void rejectsUnknownFlag() throws IOException, InterruptedException {
            // Arrange
            String unknownFlag = "--unknown";

            // Act
            ScriptResult result = runScript(FEATURE_NAME, unknownFlag);

            // Assert
            assertThat(result.exitCode()).isNotZero();
            assertThat(result.stdout()).isEmpty();
            assertThat(result.stderr()).contains(unknownFlag);
        }

        @Test
        @DisplayName("rejects --root when its directory argument is missing")
        void rejectsMissingRootValue() throws IOException, InterruptedException {
            // Arrange
            String flag = ROOT_FLAG;

            // Act
            ScriptResult result = runScript(FEATURE_NAME, flag);

            // Assert
            assertThat(result.exitCode()).isNotZero();
            assertThat(result.stdout()).isEmpty();
            assertThat(result.stderr()).contains(flag);
        }
    }

    @Nested
    @DisplayName("overwrite protection")
    class OverwriteProtection {

        @Test
        @DisplayName("fails on a second run without modifying existing generated files")
        void refusesToOverwriteExistingFiles() throws IOException, InterruptedException {
            // Arrange
            Path workspace = copySourcesToTempWorkspace();
            ScriptResult firstRun = runScript(FEATURE_NAME, ROOT_FLAG, workspace.toString());
            assertThat(firstRun.exitCode()).isZero();
            Path payloadPath = generatedPayloadPath(workspace);
            String sentinelContent = "// keep existing file intact\n";
            Files.writeString(payloadPath, sentinelContent, StandardCharsets.UTF_8);

            // Act
            ScriptResult secondRun = runScript(FEATURE_NAME, ROOT_FLAG, workspace.toString());

            // Assert
            assertThat(secondRun.exitCode()).isNotZero();
            assertThat(secondRun.stdout()).isEmpty();
            assertThat(secondRun.stderr()).contains(workspace.relativize(payloadPath).toString());
            assertThat(Files.readString(payloadPath, StandardCharsets.UTF_8)).isEqualTo(sentinelContent);
        }

        @Test
        @DisplayName("leaves no partial files or directories when only one destination already exists")
        void abortsBeforeCreatingAnyFilesOnPartialCollision() throws IOException, InterruptedException {
            // Arrange
            Path workspace = copySourcesToTempWorkspace();
            Path collidingFixture = generatedFixturePath(workspace);
            String sentinelContent = "// pre-existing fixture\n";
            Files.writeString(collidingFixture, sentinelContent, StandardCharsets.UTF_8);

            // Act
            ScriptResult result = runScript(FEATURE_NAME, ROOT_FLAG, workspace.toString());

            // Assert
            assertThat(result.exitCode()).isNotZero();
            assertThat(result.stdout()).isEmpty();
            assertThat(result.stderr()).contains(workspace.relativize(collidingFixture).toString());
            assertThat(Files.readString(collidingFixture, StandardCharsets.UTF_8)).isEqualTo(sentinelContent);
            assertThat(generatedPayloadPath(workspace).getParent()).doesNotExist();
            assertThat(generatedListenerPath(workspace)).doesNotExist();
            assertThat(generatedProcessorTestPath(workspace).getParent()).doesNotExist();
            assertThat(generatedListenerTestPath(workspace)).doesNotExist();
        }

        @Test
        @DisplayName("leaves no partial files or directories when a destination parent path is a regular file")
        void abortsCleanlyWhenDestinationParentIsAFile() throws IOException, InterruptedException {
            // Arrange
            Path workspace = copySourcesToTempWorkspace();
            Path blockingParent = generatedProcessorTestPath(workspace).getParent();
            String sentinelContent = "not a directory\n";
            Files.writeString(blockingParent, sentinelContent, StandardCharsets.UTF_8);

            // Act
            ScriptResult result = runScript(FEATURE_NAME, ROOT_FLAG, workspace.toString());

            // Assert
            assertThat(result.exitCode()).isNotZero();
            assertThat(result.stdout()).isEmpty();
            assertThat(result.stderr()).contains(workspace.relativize(blockingParent).toString());
            assertThat(Files.readString(blockingParent, StandardCharsets.UTF_8)).isEqualTo(sentinelContent);
            assertThat(generatedPayloadPath(workspace).getParent()).doesNotExist();
            assertThat(generatedListenerPath(workspace)).doesNotExist();
            assertThat(generatedListenerTestPath(workspace)).doesNotExist();
            assertThat(generatedFixturePath(workspace)).doesNotExist();
        }

        @Test
        @DisplayName("refuses to overwrite a dangling symlink at a destination path")
        void refusesToOverwriteDanglingSymlink() throws IOException, InterruptedException {
            // Arrange
            Path workspace = copySourcesToTempWorkspace();
            Path payloadPath = generatedPayloadPath(workspace);
            Files.createDirectories(payloadPath.getParent());
            Path missingTarget = tempDir.resolve("missing-target.java");
            Files.createSymbolicLink(payloadPath, missingTarget);

            // Act
            ScriptResult result = runScript(FEATURE_NAME, ROOT_FLAG, workspace.toString());

            // Assert
            assertThat(result.exitCode()).isNotZero();
            assertThat(result.stdout()).isEmpty();
            assertThat(result.stderr()).contains(workspace.relativize(payloadPath).toString());
            assertThat(Files.isSymbolicLink(payloadPath)).isTrue();
            assertThat(generatedProcessorPath(workspace)).doesNotExist();
            assertThat(generatedListenerPath(workspace)).doesNotExist();
            assertThat(generatedProcessorTestPath(workspace).getParent()).doesNotExist();
            assertThat(generatedListenerTestPath(workspace)).doesNotExist();
            assertThat(generatedFixturePath(workspace)).doesNotExist();
        }
    }

    @Nested
    @DisplayName("fixture stripping")
    class FixtureStripping {

        private static final String SAMPLE_FIXTURE_REL = TEST_BASE + "/fixture/SampleFixture.java";
        private static final String PUBLIC_METHOD_SIGNATURE =
                "public static SampleConsumerProperties consumerProperties() {";

        private void mutateSampleFixture(Path workspace, String target, String replacement) throws IOException {
            Path fixturePath = workspace.resolve(SAMPLE_FIXTURE_REL);
            String original = Files.readString(fixturePath, StandardCharsets.UTF_8);
            assertThat(original).contains(target);
            Files.writeString(fixturePath, original.replace(target, replacement), StandardCharsets.UTF_8);
        }

        @Test
        @DisplayName("strips a package-private consumerProperties method cleanly")
        void stripsPackagePrivateConsumerPropertiesMethod() throws IOException, InterruptedException {
            // Arrange
            Path workspace = copySourcesToTempWorkspace();
            mutateSampleFixture(
                    workspace,
                    PUBLIC_METHOD_SIGNATURE,
                    "static SampleConsumerProperties consumerProperties() {");

            // Act
            ScriptResult result = runScript(FEATURE_NAME, ROOT_FLAG, workspace.toString());

            // Assert
            assertThat(result.exitCode()).isZero();
            String generatedFixture = Files.readString(generatedFixturePath(workspace), StandardCharsets.UTF_8);
            assertThat(generatedFixture)
                    .doesNotContain("SampleConsumerProperties")
                    .doesNotContain("consumerProperties()");
            assertThat(generatedFixture.stripTrailing()).endsWith("}");
        }

        @Test
        @DisplayName("ignores an unclosed brace inside a trailing line comment on the signature line")
        void ignoresBraceInTrailingLineCommentOnSignatureLine() throws IOException, InterruptedException {
            // Arrange
            Path workspace = copySourcesToTempWorkspace();
            mutateSampleFixture(
                    workspace,
                    PUBLIC_METHOD_SIGNATURE,
                    PUBLIC_METHOD_SIGNATURE + " // unclosed {");

            // Act
            ScriptResult result = runScript(FEATURE_NAME, ROOT_FLAG, workspace.toString());

            // Assert
            assertThat(result.exitCode()).isZero();
            String generatedFixture = Files.readString(generatedFixturePath(workspace), StandardCharsets.UTF_8);
            assertThat(generatedFixture)
                    .doesNotContain("SampleConsumerProperties")
                    .doesNotContain("consumerProperties()");
            assertThat(generatedFixture.stripTrailing()).endsWith("}");
        }

        @Test
        @DisplayName("fails with no partial output when consumerProperties has an unclosed brace")
        void failsWithoutPartialOutputWhenConsumerPropertiesIsUnclosed() throws IOException, InterruptedException {
            // Arrange
            Path workspace = copySourcesToTempWorkspace();
            mutateSampleFixture(
                    workspace,
                    PUBLIC_METHOD_SIGNATURE,
                    "public static SampleConsumerProperties consumerProperties() // unclosed {");

            // Act
            ScriptResult result = runScript(FEATURE_NAME, ROOT_FLAG, workspace.toString());

            // Assert
            assertThat(result.exitCode()).isNotZero();
            assertThat(result.stdout()).isEmpty();
            assertThat(result.stderr()).contains("consumerProperties()");
            assertNoGeneratedFilesOrNewDirectories(workspace);
        }

        @Test
        @DisplayName("fails with no partial output when the import remains after the method is renamed")
        void failsWithoutPartialOutputWhenMethodSignatureChanges() throws IOException, InterruptedException {
            // Arrange
            Path workspace = copySourcesToTempWorkspace();
            mutateSampleFixture(
                    workspace,
                    PUBLIC_METHOD_SIGNATURE,
                    "public static SampleConsumerProperties buildProperties() {");

            // Act
            ScriptResult result = runScript(FEATURE_NAME, ROOT_FLAG, workspace.toString());

            // Assert
            assertThat(result.exitCode()).isNotZero();
            assertThat(result.stdout()).isEmpty();
            assertThat(result.stderr()).contains("SampleConsumerProperties");
            assertNoGeneratedFilesOrNewDirectories(workspace);
        }
    }
}
