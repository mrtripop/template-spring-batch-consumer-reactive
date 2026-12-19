#!/usr/bin/env bash
set -euo pipefail

# Explicit ASCII classes avoid glibc [a-z] collation quirks and stay bash 3.2 compatible.
readonly FEATURE_PATTERN='^[abcdefghijklmnopqrstuvwxyz][abcdefghijklmnopqrstuvwxyz0123456789]*(-[abcdefghijklmnopqrstuvwxyz0123456789]+)*$'
readonly BASE_MAIN="src/main/java/com/template/batchconsumer"
readonly BASE_TEST="src/test/java/com/template/batchconsumer"

SCRIPT_DIR="$(CDPATH="" cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
DEFAULT_ROOT="$(CDPATH="" cd -- "${SCRIPT_DIR}/.." && pwd)"

staging_dir=""
committed=false
created_files=()
created_dirs=()

cleanup() {
    local exit_status=$?
    if [[ "$committed" == false ]]; then
        local path idx
        if [[ ${#created_files[@]} -gt 0 ]]; then
            for path in "${created_files[@]}"; do
                rm -f -- "$path" || true
            done
        fi
        # Remove newly created directories deepest-first so pre-existing directories stay intact.
        if [[ ${#created_dirs[@]} -gt 0 ]]; then
            for (( idx=${#created_dirs[@]}-1; idx>=0; idx-- )); do
                rmdir -- "${created_dirs[$idx]}" 2>/dev/null || true
            done
        fi
    fi
    if [[ -n "$staging_dir" && -d "$staging_dir" ]]; then
        rm -rf -- "$staging_dir" || true
    fi
    return "$exit_status"
}
trap cleanup EXIT

print_error() {
    printf 'ERROR: %s\n' "$1" >&2
}

print_usage() {
    printf 'Usage: %s <kebab-case-feature> [--root <dir>]\n' "$0" >&2
}

to_pascal_case() {
    local input="$1"
    local result=""
    local part first rest upper_first
    local IFS='-'
    for part in $input; do
        first="${part:0:1}"
        rest="${part:1}"
        upper_first="$(printf '%s' "$first" | LC_ALL=C tr 'abcdefghijklmnopqrstuvwxyz' 'ABCDEFGHIJKLMNOPQRSTUVWXYZ')"
        result="${result}${upper_first}${rest}"
    done
    printf '%s' "$result"
}

to_camel_case() {
    local input="$1"
    local result=""
    local part first rest upper_first
    local is_first=true
    local IFS='-'
    for part in $input; do
        if [[ "$is_first" == true ]]; then
            result="${part}"
            is_first=false
        else
            first="${part:0:1}"
            rest="${part:1}"
            upper_first="$(printf '%s' "$first" | LC_ALL=C tr 'abcdefghijklmnopqrstuvwxyz' 'ABCDEFGHIJKLMNOPQRSTUVWXYZ')"
            result="${result}${upper_first}${rest}"
        fi
    done
    printf '%s' "$result"
}

strip_sample_consumer_properties() {
    awk '
        BEGIN {
            squote = sprintf("%c", 39)
            skip = 0
            depth = 0
            saw_open = 0
            last_opened = 0
            in_block_comment = 0
            removed_import = 0
            removed_method = 0
            saw_method = 0
            pending_blank = 0
        }
        function scan_braces(line,    len, i, ch, next_ch, delta, in_string, in_char, opened) {
            len = length(line)
            delta = 0
            opened = 0
            in_string = 0
            in_char = 0
            for (i = 1; i <= len; i++) {
                ch = substr(line, i, 1)
                next_ch = (i < len) ? substr(line, i + 1, 1) : ""
                if (in_block_comment) {
                    if (ch == "*" && next_ch == "/") {
                        in_block_comment = 0
                        i++
                    }
                } else if (in_string) {
                    if (ch == "\\") {
                        i++
                    } else if (ch == "\"") {
                        in_string = 0
                    }
                } else if (in_char) {
                    if (ch == "\\") {
                        i++
                    } else if (ch == squote) {
                        in_char = 0
                    }
                } else {
                    if (ch == "/" && next_ch == "/") {
                        break
                    } else if (ch == "/" && next_ch == "*") {
                        in_block_comment = 1
                        i++
                    } else if (ch == "\"") {
                        in_string = 1
                    } else if (ch == squote) {
                        in_char = 1
                    } else if (ch == "{") {
                        delta++
                        opened = 1
                    } else if (ch == "}") {
                        delta--
                    }
                }
            }
            last_opened = opened
            return delta
        }
        /^[[:space:]]*import[[:space:]]+com\.template\.batchconsumer\.config\.SampleConsumerProperties;[[:space:]]*$/ {
            if (!in_block_comment) {
                removed_import++
                next
            }
        }
        !skip && !in_block_comment && $0 ~ /consumerProperties[[:space:]]*\(/ {
            saw_method = 1
        }
        !skip && !in_block_comment && /^[[:space:]]*((public|protected|private)[[:space:]]+)?static[[:space:]]+SampleConsumerProperties[[:space:]]+consumerProperties[[:space:]]*\(/ {
            skip = 1
            removed_method++
            depth = scan_braces($0)
            saw_open = last_opened
            pending_blank = 0
            if (saw_open && depth <= 0) {
                skip = 0
            }
            next
        }
        skip {
            depth += scan_braces($0)
            if (last_opened) {
                saw_open = 1
            }
            if (saw_open && depth <= 0) {
                skip = 0
            }
            next
        }
        /^[[:space:]]*$/ {
            pending_blank++
            next
        }
        {
            scan_braces($0)
            while (pending_blank > 0) {
                print ""
                pending_blank--
            }
            print
        }
        END {
            if (skip != 0) {
                print "ERROR: Unclosed consumerProperties() method while stripping SampleFixture.java." > "/dev/stderr"
                exit 1
            }
            if (removed_import != removed_method) {
                print "ERROR: Mismatched SampleConsumerProperties import/method count (" removed_import " vs " removed_method ") in SampleFixture.java." > "/dev/stderr"
                exit 1
            }
            if (saw_method && removed_method != 1) {
                print "ERROR: Expected exactly 1 consumerProperties() method to strip in SampleFixture.java, found " removed_method "." > "/dev/stderr"
                exit 1
            }
        }
    '
}

apply_replacements() {
    # Replace longer literals (sample-events-dlt) before shorter prefixes (sample-events).
    sed \
        -e "s|application\.sample|application.${pkg_name}|g" \
        -e "s|consumer\.sample|consumer.${feature}|g" \
        -e "s|sampleKafkaListenerContainerFactory|${camel_name}KafkaListenerContainerFactory|g" \
        -e "s|SamplePayload|${pascal_name}Payload|g" \
        -e "s|SampleMessageProcessor|${pascal_name}MessageProcessor|g" \
        -e "s|SampleKafkaListenerAdapter|${pascal_name}KafkaListenerAdapter|g" \
        -e "s|SampleFixture|${pascal_name}Fixture|g" \
        -e "s|sample-consumer|${consumer_id}|g" \
        -e "s|sample-events-dlt|${dlq_source_name}|g" \
        -e "s|sample-events|${source_name}|g" \
        -e "s|samplePayload|${camel_name}Payload|g" \
        -e "s|Sample message processor|${pascal_name} message processor|g" \
        -e "s|Sample Kafka listener adapter|${pascal_name} Kafka listener adapter|g" \
        -e "s|Living example implementation of {@link MessageProcessor} and source for|${pascal_name} implementation of {@link MessageProcessor}.|g" \
        -e "/\* {@code scripts\/scaffold-consumer\.sh}\./d" \
        -e "s|Living sample Kafka listener adapter copied by {@code scripts/scaffold-consumer\.sh}; bridges|${pascal_name} Kafka listener adapter; bridges|g"
}

feature=""
has_feature=false
root_dir="$DEFAULT_ROOT"

while [[ $# -gt 0 ]]; do
    case "$1" in
        --root)
            if [[ $# -lt 2 || -z "$2" ]]; then
                print_error "Option --root requires a directory argument."
                print_usage
                exit 1
            fi
            root_dir="$2"
            shift 2
            ;;
        -*)
            print_error "Unknown option: $1"
            print_usage
            exit 1
            ;;
        *)
            if [[ "$has_feature" == true ]]; then
                print_error "Unexpected extra argument: $1"
                print_usage
                exit 1
            fi
            feature="$1"
            has_feature=true
            shift
            ;;
    esac
done

if [[ "$has_feature" == false ]]; then
    print_error "Missing required <kebab-case-feature> argument."
    print_usage
    exit 1
fi

if [[ ! "$feature" =~ $FEATURE_PATTERN ]]; then
    print_error "Invalid feature name '${feature}'. Expected lowercase kebab-case (e.g., order-created)."
    exit 1
fi

if [[ ! -d "$root_dir" ]]; then
    print_error "Root directory does not exist: ${root_dir}"
    exit 1
fi

ensure_parent_dirs() {
    local rel_dir="$1"
    local missing_dirs=()
    local current="$rel_dir"
    local idx
    while [[ "$current" != "." && "$current" != "/" ]]; do
        if [[ ! -d "${root_dir}/${current}" ]]; then
            missing_dirs+=("${root_dir}/${current}")
        else
            break
        fi
        current="$(dirname -- "$current")"
    done
    if [[ ${#missing_dirs[@]} -gt 0 ]]; then
        for (( idx=${#missing_dirs[@]}-1; idx>=0; idx-- )); do
            mkdir -- "${missing_dirs[$idx]}"
            created_dirs+=("${missing_dirs[$idx]}")
        done
    fi
}

root_dir="$(CDPATH="" cd -- "$root_dir" && pwd)"

pkg_name="${feature//-/}"
pascal_name="$(to_pascal_case "$feature")"
camel_name="$(to_camel_case "$feature")"
consumer_id="${feature}-consumer"
source_name="${feature}-events"
dlq_source_name="${feature}-events-dlt"

src_rel_paths=(
    "${BASE_MAIN}/application/sample/SamplePayload.java"
    "${BASE_MAIN}/application/sample/SampleMessageProcessor.java"
    "${BASE_MAIN}/adapter/in/kafka/SampleKafkaListenerAdapter.java"
    "${BASE_TEST}/application/sample/SampleMessageProcessorTest.java"
    "${BASE_TEST}/adapter/in/kafka/SampleKafkaListenerAdapterTest.java"
    "${BASE_TEST}/fixture/SampleFixture.java"
)

dst_rel_paths=(
    "${BASE_MAIN}/application/${pkg_name}/${pascal_name}Payload.java"
    "${BASE_MAIN}/application/${pkg_name}/${pascal_name}MessageProcessor.java"
    "${BASE_MAIN}/adapter/in/kafka/${pascal_name}KafkaListenerAdapter.java"
    "${BASE_TEST}/application/${pkg_name}/${pascal_name}MessageProcessorTest.java"
    "${BASE_TEST}/adapter/in/kafka/${pascal_name}KafkaListenerAdapterTest.java"
    "${BASE_TEST}/fixture/${pascal_name}Fixture.java"
)

# Preflight all sources and destinations before creating directories so errors leave no partial output.
missing_sources=()
for rel_path in "${src_rel_paths[@]}"; do
    if [[ ! -f "${root_dir}/${rel_path}" || ! -r "${root_dir}/${rel_path}" ]]; then
        missing_sources+=("${rel_path}")
    fi
done

if [[ ${#missing_sources[@]} -gt 0 ]]; then
    print_error "Missing required sample source file(s) under ${root_dir}:"
    for rel_path in "${missing_sources[@]}"; do
        printf '  - %s\n' "${rel_path}" >&2
    done
    exit 1
fi

existing_destinations=()
blocked_parents=()
for rel_path in "${dst_rel_paths[@]}"; do
    dst_path="${root_dir}/${rel_path}"
    if [[ -e "$dst_path" || -L "$dst_path" ]]; then
        existing_destinations+=("${rel_path}")
    fi
    ancestor_rel="$(dirname -- "$rel_path")"
    while [[ "$ancestor_rel" != "." && "$ancestor_rel" != "/" ]]; do
        ancestor_path="${root_dir}/${ancestor_rel}"
        if [[ ( -e "$ancestor_path" || -L "$ancestor_path" ) && ! -d "$ancestor_path" ]]; then
            already_recorded=false
            if [[ ${#blocked_parents[@]} -gt 0 ]]; then
                for recorded in "${blocked_parents[@]}"; do
                    if [[ "$recorded" == "$ancestor_rel" ]]; then
                        already_recorded=true
                        break
                    fi
                done
            fi
            if [[ "$already_recorded" == false ]]; then
                blocked_parents+=("${ancestor_rel}")
            fi
        fi
        ancestor_rel="$(dirname -- "$ancestor_rel")"
    done
done

if [[ ${#existing_destinations[@]} -gt 0 ]]; then
    print_error "Refusing to overwrite existing destination file(s):"
    for rel_path in "${existing_destinations[@]}"; do
        printf '  - %s\n' "${rel_path}" >&2
    done
    exit 1
fi

if [[ ${#blocked_parents[@]} -gt 0 ]]; then
    print_error "Destination parent path is not a directory:"
    for rel_path in "${blocked_parents[@]}"; do
        printf '  - %s\n' "${rel_path}" >&2
    done
    exit 1
fi

# Stage and verify all outputs before touching root_dir so transform errors leave no partial state.
tmpdir_base="${TMPDIR:-/tmp}"
staging_dir="$(mktemp -d "${tmpdir_base%/}/scaffold-consumer.XXXXXX")"

readonly FIXTURE_SRC_REL="${BASE_TEST}/fixture/SampleFixture.java"
readonly FIXTURE_DST_REL="${BASE_TEST}/fixture/${pascal_name}Fixture.java"

for i in "${!src_rel_paths[@]}"; do
    src_path="${root_dir}/${src_rel_paths[$i]}"
    staged_path="${staging_dir}/${dst_rel_paths[$i]}"
    mkdir -p -- "$(dirname -- "$staged_path")"
    if [[ "${src_rel_paths[$i]}" == "$FIXTURE_SRC_REL" ]]; then
        strip_sample_consumer_properties < "$src_path" | apply_replacements > "$staged_path"
    else
        apply_replacements < "$src_path" > "$staged_path"
    fi
done

if grep -q 'SampleConsumerProperties' "${staging_dir}/${FIXTURE_DST_REL}"; then
    print_error "Staged fixture still contains SampleConsumerProperties: ${FIXTURE_DST_REL}"
    exit 1
fi

for rel_path in "${dst_rel_paths[@]}"; do
    if grep -q 'scripts/scaffold-consumer\.sh' "${staging_dir}/${rel_path}"; then
        print_error "Staged file still references scripts/scaffold-consumer.sh: ${rel_path}"
        exit 1
    fi
done

for rel_path in "${dst_rel_paths[@]}"; do
    staged_path="${staging_dir}/${rel_path}"
    dst_path="${root_dir}/${rel_path}"
    ensure_parent_dirs "$(dirname -- "$rel_path")"
    created_files+=("$dst_path")
    cp -- "$staged_path" "$dst_path"
done
committed=true

printf 'Scaffolded consumer slice for "%s":\n' "${feature}"
for rel_path in "${dst_rel_paths[@]}"; do
    printf '  - %s\n' "${rel_path}"
done
printf '\nNext wiring steps:\n'
printf '  1. Create %s/config/%sConsumerProperties.java with @ConfigurationProperties(prefix = "consumer.%s") modeled on SampleConsumerProperties.\n' \
    "${BASE_MAIN}" "${pascal_name}" "${feature}"
printf '     (consumerProperties() was omitted from %sFixture.java; add it once %sConsumerProperties exists.)\n' \
    "${pascal_name}" "${pascal_name}"
printf '  2. In %s/config/ApplicationConfig.java, register ConsumerOrchestrationService<%sPayload> (%sConsumerOrchestrationService) using new %sMessageProcessor() and %sConsumerProperties, plus its ConsumeMessageUseCase<%sPayload> bean.\n' \
    "${BASE_MAIN}" "${pascal_name}" "${camel_name}" "${pascal_name}" "${pascal_name}" "${pascal_name}"
printf '  3. In %s/config/KafkaConsumerConfig.java, add %sConsumerProperties to @EnableConfigurationProperties and register %sConsumerFactory, %sKafkaListenerContainerFactory, and a dedicated DefaultErrorHandler tagged with %sConsumerProperties id/broker.\n' \
    "${BASE_MAIN}" "${pascal_name}" "${camel_name}" "${camel_name}" "${pascal_name}"
printf '  4. In src/main/resources/application.yml, add consumer.%s (id: %s, broker: kafka, source: %s, concurrency, block-timeout-ms, auto-offset-reset, retry).\n' \
    "${feature}" "${consumer_id}" "${source_name}"
printf '  5. Run ./mvnw test to verify compilation, unit tests, ArchUnit rules, and observability contract checks.\n'
