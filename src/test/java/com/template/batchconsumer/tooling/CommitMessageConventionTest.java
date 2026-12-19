package com.template.batchconsumer.tooling;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("Conventional commit message validator")
class CommitMessageConventionTest {

    private static final Path VALIDATOR_SCRIPT = Path.of("scripts", "validate-commit-msg.sh");
    private static final String SHELL_EXECUTABLE = "bash";
    private static final String STDIN_FLAG = "-";
    private static final String VALID_HEADER_PREFIX = "feat(domain): ";
    private static final String EXPECTED_FORMAT_MARKER = "<type>(<optional-scope>)<!>: <summary>";
    private static final String ALLOWED_TYPES_MARKER = "feat, fix, refactor, test, docs, chore, perf, ci, build";
    private static final String EMPTY_SUBJECT_MARKER = "<empty>";
    private static final int MIN_SUMMARY_LENGTH = 2;
    private static final int MAX_SUMMARY_LENGTH = 100;
    private static final long PROCESS_TIMEOUT_SECONDS = 5L;

    @TempDir
    Path tempDir;

    private record ValidationResult(int exitCode, String stdout, String stderr) {
    }

    private Path writeCommitMessageFile(String content) throws IOException {
        Path messageFile = Files.createTempFile(tempDir, "commit-msg-", ".txt");
        Files.writeString(messageFile, content, StandardCharsets.UTF_8);
        return messageFile;
    }

    private ValidationResult runWithFile(Path messageFile) throws IOException, InterruptedException {
        return runValidator(List.of(SHELL_EXECUTABLE, VALIDATOR_SCRIPT.toString(), messageFile.toString()), null);
    }

    private ValidationResult runWithStdin(String content) throws IOException, InterruptedException {
        return runValidator(List.of(SHELL_EXECUTABLE, VALIDATOR_SCRIPT.toString()), content);
    }

    private ValidationResult runWithDashStdin(String content) throws IOException, InterruptedException {
        return runValidator(List.of(SHELL_EXECUTABLE, VALIDATOR_SCRIPT.toString(), STDIN_FLAG), content);
    }

    private ValidationResult runValidator(List<String> command, String stdinContent)
            throws IOException, InterruptedException {
        Path stdoutFile = Files.createTempFile(tempDir, "validator-stdout-", ".log");
        Path stderrFile = Files.createTempFile(tempDir, "validator-stderr-", ".log");
        Process process = new ProcessBuilder(command)
                .redirectOutput(stdoutFile.toFile())
                .redirectError(stderrFile.toFile())
                .start();
        if (stdinContent != null) {
            try (OutputStream stdin = process.getOutputStream()) {
                stdin.write(stdinContent.getBytes(StandardCharsets.UTF_8));
            }
        } else {
            process.getOutputStream().close();
        }
        boolean completed = process.waitFor(PROCESS_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        if (!completed) {
            process.destroyForcibly();
            process.waitFor(PROCESS_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            throw new AssertionError("Validator script timed out after " + PROCESS_TIMEOUT_SECONDS + " seconds");
        }
        int exitCode = process.exitValue();
        return new ValidationResult(
                exitCode,
                Files.readString(stdoutFile, StandardCharsets.UTF_8),
                Files.readString(stderrFile, StandardCharsets.UTF_8));
    }

    @Nested
    @DisplayName("script contract")
    class ScriptContract {

        @Test
        @DisplayName("validator script exists as an executable file")
        void validatorScriptExistsAndIsExecutable() {
            // Arrange
            Path script = VALIDATOR_SCRIPT;

            // Act
            boolean isRegularFile = Files.isRegularFile(script);
            boolean isExecutable = Files.isExecutable(script);

            // Assert
            assertThat(isRegularFile).isTrue();
            assertThat(isExecutable).isTrue();
        }

        @Test
        @DisplayName("validator script can be executed directly via its shebang")
        void validatorScriptExecutesDirectlyViaShebang() throws IOException, InterruptedException {
            // Arrange
            Path messageFile = writeCommitMessageFile(VALID_HEADER_PREFIX + "direct execution\n");
            List<String> directCommand = List.of(VALIDATOR_SCRIPT.toAbsolutePath().toString(), messageFile.toString());

            // Act
            ValidationResult result = runValidator(directCommand, null);

            // Assert
            assertThat(result.exitCode()).isZero();
            assertThat(result.stdout()).isEmpty();
            assertThat(result.stderr()).isEmpty();
        }

        @Test
        @DisplayName("missing message file fails cleanly with an error on stderr")
        void missingMessageFileFailsCleanly() throws IOException, InterruptedException {
            // Arrange
            Path missingFile = tempDir.resolve("does-not-exist.txt");

            // Act
            ValidationResult result = runWithFile(missingFile);

            // Assert
            assertThat(result.exitCode()).isNotZero();
            assertThat(result.stdout()).isEmpty();
            assertThat(result.stderr()).contains(missingFile.toString());
        }
    }

    @Nested
    @DisplayName("valid commit messages")
    class ValidMessages {

        @ParameterizedTest
        @ValueSource(strings = {
                "feat(order-created): add order processor",
                "fix: handle null key",
                "feat(domain)!: change envelope contract",
                "feat!: break public contract",
                "refactor(kafka/adapter): simplify header mapping",
                "test(architecture): enforce hexagonal boundaries",
                "docs(readme): document local setup",
                "chore(git): add commit validator",
                "perf(consumer): avoid extra buffer copy",
                "ci(github): run unit tests on pull request",
                "build(maven): configure surefire plugin",
                "Merge pull request #1 from origin/feature/example",
                "Revert \"feat: previous change\"",
                "feat(order-created): add order processor\n\nDetailed explanation in the commit body.",
                "fix: handle CRLF line endings\r\n\r\nBody line\r\n"
        })
        @DisplayName("accepts well-formed conventional commits, merge commits, and revert commits")
        void acceptsValidCommitMessages(String message) throws IOException, InterruptedException {
            // Arrange
            Path messageFile = writeCommitMessageFile(message);

            // Act
            ValidationResult result = runWithFile(messageFile);

            // Assert
            assertThat(result.exitCode()).isZero();
            assertThat(result.stdout()).isEmpty();
            assertThat(result.stderr()).isEmpty();
        }

        @Test
        @DisplayName("accepts minimum and maximum summary lengths")
        void acceptsMinimumAndMaximumSummaryLengths() throws IOException, InterruptedException {
            // Arrange
            Path minLengthFile = writeCommitMessageFile(VALID_HEADER_PREFIX + "a".repeat(MIN_SUMMARY_LENGTH));
            Path maxLengthFile = writeCommitMessageFile(VALID_HEADER_PREFIX + "a".repeat(MAX_SUMMARY_LENGTH));

            // Act
            ValidationResult minResult = runWithFile(minLengthFile);
            ValidationResult maxResult = runWithFile(maxLengthFile);

            // Assert
            assertThat(minResult.exitCode()).isZero();
            assertThat(maxResult.exitCode()).isZero();
        }
    }

    @Nested
    @DisplayName("invalid commit messages")
    class InvalidMessages {

        @ParameterizedTest
        @ValueSource(strings = {
                "update code",
                "FEAT: uppercase type",
                "feat(): empty scope",
                "feat(Kafka): uppercase scope",
                "feat!(scope): misplaced breaking marker",
                "feat(kafka):",
                "feat(kafka):   ",
                "feat(kafka):  leading space",
                "feat(kafka): a",
                "feat(kafka):\ttab after colon",
                "MergeWithoutSpace: invalid prefix"
        })
        @DisplayName("rejects malformed subjects and prints the rejected line with format guidance")
        void rejectsInvalidCommitMessages(String message) throws IOException, InterruptedException {
            // Arrange
            Path messageFile = writeCommitMessageFile(message + "\n");

            // Act
            ValidationResult result = runWithFile(messageFile);

            // Assert
            assertThat(result.exitCode()).isNotZero();
            assertThat(result.stdout()).isEmpty();
            assertThat(result.stderr())
                    .contains(message)
                    .contains(EXPECTED_FORMAT_MARKER)
                    .contains(ALLOWED_TYPES_MARKER);
        }

        @Test
        @DisplayName("rejects an empty commit message file")
        void rejectsEmptyFile() throws IOException, InterruptedException {
            // Arrange
            Path messageFile = writeCommitMessageFile("");

            // Act
            ValidationResult result = runWithFile(messageFile);

            // Assert
            assertThat(result.exitCode()).isNotZero();
            assertThat(result.stdout()).isEmpty();
            assertThat(result.stderr())
                    .contains(EMPTY_SUBJECT_MARKER)
                    .contains(EXPECTED_FORMAT_MARKER);
        }

        @Test
        @DisplayName("rejects a summary longer than 100 characters")
        void rejectsSummaryLongerThanMaximumLength() throws IOException, InterruptedException {
            // Arrange
            String overlongMessage = VALID_HEADER_PREFIX + "a".repeat(MAX_SUMMARY_LENGTH + 1);
            Path messageFile = writeCommitMessageFile(overlongMessage + "\n");

            // Act
            ValidationResult result = runWithFile(messageFile);

            // Assert
            assertThat(result.exitCode()).isNotZero();
            assertThat(result.stdout()).isEmpty();
            assertThat(result.stderr())
                    .contains(overlongMessage)
                    .contains(EXPECTED_FORMAT_MARKER);
        }
    }

    @Nested
    @DisplayName("stdin mode")
    class StdinMode {

        @Test
        @DisplayName("accepts a valid commit message from stdin when no file argument is passed")
        void acceptsValidMessageFromStdin() throws IOException, InterruptedException {
            // Arrange
            String message = VALID_HEADER_PREFIX + "read from standard input\n";

            // Act
            ValidationResult result = runWithStdin(message);

            // Assert
            assertThat(result.exitCode()).isZero();
            assertThat(result.stderr()).isEmpty();
        }

        @Test
        @DisplayName("accepts a valid commit message from stdin when dash argument is passed")
        void acceptsValidMessageFromDashStdin() throws IOException, InterruptedException {
            // Arrange
            String message = VALID_HEADER_PREFIX + "read from dash stdin\n";

            // Act
            ValidationResult result = runWithDashStdin(message);

            // Assert
            assertThat(result.exitCode()).isZero();
            assertThat(result.stderr()).isEmpty();
        }

        @Test
        @DisplayName("rejects an invalid commit message from stdin and prints guidance on stderr")
        void rejectsInvalidMessageFromStdin() throws IOException, InterruptedException {
            // Arrange
            String invalidMessage = "not a conventional commit";

            // Act
            ValidationResult result = runWithStdin(invalidMessage + "\n");

            // Assert
            assertThat(result.exitCode()).isNotZero();
            assertThat(result.stdout()).isEmpty();
            assertThat(result.stderr())
                    .contains(invalidMessage)
                    .contains(EXPECTED_FORMAT_MARKER);
        }
    }
}
