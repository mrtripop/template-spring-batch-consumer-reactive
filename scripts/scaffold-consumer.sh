#!/usr/bin/env bash
set -euo pipefail

# Explicit ASCII classes avoid glibc [a-z] collation quirks and stay bash 3.2 compatible.
readonly FEATURE_PATTERN='^[abcdefghijklmnopqrstuvwxyz][abcdefghijklmnopqrstuvwxyz0123456789]*(-[abcdefghijklmnopqrstuvwxyz0123456789]+)*$'
readonly BASE_MAIN="src/main/java/com/template/batchconsumer"
readonly BASE_TEST="src/test/java/com/template/batchconsumer"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DEFAULT_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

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
        function count_char(str, ch,    n, i) {
            n = 0
            for (i = 1; i <= length(str); i++) {
                if (substr(str, i, 1) == ch) {
                    n++
                }
            }
            return n
        }
        /^[[:space:]]*import com\.template\.batchconsumer\.config\.SampleConsumerProperties;/ { next }
        !skip && /^[[:space:]]*public static SampleConsumerProperties consumerProperties\(/ {
            skip = 1
            depth = count_char($0, "{") - count_char($0, "}")
            pending_blank = 0
            if (depth <= 0 && $0 ~ /}/) {
                skip = 0
            }
            next
        }
        skip {
            depth += count_char($0, "{") - count_char($0, "}")
            if (depth <= 0) {
                skip = 0
            }
            next
        }
        /^[[:space:]]*$/ {
            pending_blank++
            next
        }
        {
            while (pending_blank > 0) {
                print ""
                pending_blank--
            }
            print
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

root_dir="$(cd "$root_dir" && pwd)"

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
for rel_path in "${dst_rel_paths[@]}"; do
    if [[ -e "${root_dir}/${rel_path}" ]]; then
        existing_destinations+=("${rel_path}")
    fi
done

if [[ ${#existing_destinations[@]} -gt 0 ]]; then
    print_error "Refusing to overwrite existing destination file(s):"
    for rel_path in "${existing_destinations[@]}"; do
        printf '  - %s\n' "${rel_path}" >&2
    done
    exit 1
fi

for i in "${!src_rel_paths[@]}"; do
    src_path="${root_dir}/${src_rel_paths[$i]}"
    dst_path="${root_dir}/${dst_rel_paths[$i]}"
    mkdir -p "$(dirname "$dst_path")"
    if [[ "${src_rel_paths[$i]}" == "${BASE_TEST}/fixture/SampleFixture.java" ]]; then
        strip_sample_consumer_properties < "$src_path" | apply_replacements > "$dst_path"
    else
        apply_replacements < "$src_path" > "$dst_path"
    fi
done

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
