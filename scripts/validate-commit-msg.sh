#!/usr/bin/env bash
set -euo pipefail

# POSIX [^[:space:]] keeps bash 3.2 compatibility (no \s); explicit ASCII letters avoid glibc [a-z] collation quirks while keeping UTF-8 length counting.
readonly COMMIT_PATTERN='^(feat|fix|refactor|test|docs|chore|perf|ci|build)(\([abcdefghijklmnopqrstuvwxyz0123456789][abcdefghijklmnopqrstuvwxyz0123456789._/-]*\))?!?: [^[:space:]].{1,99}$'

print_usage_error() {
    local message="$1"
    printf 'ERROR: %s\n' "$message" >&2
    exit 1
}

if [[ $# -gt 0 && "$1" != "-" ]]; then
    input_file="$1"
    if [[ ! -r "$input_file" || -d "$input_file" ]]; then
        print_usage_error "Commit message file does not exist or is not readable: $input_file"
    fi
    IFS= read -r first_line < "$input_file" || true
else
    IFS= read -r first_line || true
fi

first_line="${first_line%$'\r'}"

if [[ "$first_line" == "Merge "* || "$first_line" == "Revert "* ]]; then
    exit 0
fi

if [[ "$first_line" =~ $COMMIT_PATTERN ]]; then
    exit 0
fi

{
    printf 'ERROR: Invalid commit message subject:\n'
    printf '  %s\n' "${first_line:-<empty>}"
    printf '\n'
    printf 'Expected format:\n'
    printf '  <type>(<optional-scope>)<!>: <summary>\n'
    printf '  Summary must start with a non-whitespace character and be 2-100 characters long.\n'
    printf '\n'
    printf 'Allowed types:\n'
    printf '  feat, fix, refactor, test, docs, chore, perf, ci, build\n'
    printf '\n'
    printf 'Also allowed:\n'
    printf '  Merge ... / Revert ...\n'
    printf '\n'
    printf 'Example:\n'
    printf '  feat(order-created): add order processor\n'
} >&2
exit 1
