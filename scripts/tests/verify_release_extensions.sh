#!/bin/sh
set -eu

SCRIPT_DIR=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)
PROJECT_ROOT=$(CDPATH='' cd -- "$SCRIPT_DIR/../.." && pwd)
VERIFIER="$PROJECT_ROOT/scripts/verify_release_extensions.sh"
SELF="$PROJECT_ROOT/scripts/tests/verify_release_extensions.sh"

FUNCTIONAL_CASES='release_verification_covers_every_selected_extension
release_verification_reports_each_package_condition
release_verification_redacts_checker_secrets_and_unrelated_paths
local_release_verification_command_uses_archive_layout
release_runner_executes_performance_evidence_before_acceptance
shell_case_selection_executes_only_the_requested_case'
PERFORMANCE_CASE=release_extension_validation_completes_within_sixty_seconds
ALL_CASES="$FUNCTIONAL_CASES
$PERFORMANCE_CASE"

TEST_TMPDIR=$(mktemp -d "${TMPDIR:-/tmp}/tower-release-extension-tests.XXXXXX")
trap 'rm -rf "$TEST_TMPDIR"' EXIT HUP INT TERM

fail() {
    printf 'FAIL %s\n' "$*" >&2
    exit 1
}

assert_eq() (
    actual=$1
    expected=$2
    context=$3
    [ "$actual" = "$expected" ] || fail "$context: expected [$expected], got [$actual]"
)

assert_contains() (
    haystack=$1
    needle=$2
    context=$3
    case "$haystack" in
        *"$needle"*) ;;
        *) fail "$context: missing [$needle] in [$haystack]" ;;
    esac
)

assert_not_contains() (
    haystack=$1
    needle=$2
    context=$3
    case "$haystack" in
        *"$needle"*) fail "$context: leaked or unexpectedly printed [$needle]" ;;
        *) ;;
    esac
)

assert_ordered() (
    remaining=$1
    shift
    for marker in "$@"; do
        case "$remaining" in
            *"$marker"*) remaining=${remaining#*"$marker"} ;;
            *) fail "make dist omits or misorders [$marker]" ;;
        esac
    done
)

new_archive() {
    archive=$1
    mkdir -p "$archive/extensions"
    cat > "$archive/tower" <<'EOF'
#!/bin/sh
set -eu
[ "$#" -eq 3 ] || exit 90
[ "$1" = extension ] || exit 91
[ "$2" = check ] || exit 92
package=$3
printf '%s|%s|%s|%s\n' "$0" "$1" "$2" "$package" >> "${TOWER_RECORD:?}"

manifest=$package/extension.toml
if [ ! -f "$manifest" ]; then
    printf '%s\n' "${CHECKER_STDERR_SENTINEL:-checker manifest detail}" >&2
    exit 31
fi
command_name=$(sed -n 's/^command[[:space:]]*=[[:space:]]*\["\([^"]*\)"\].*/\1/p' "$manifest")
if [ -z "$command_name" ] || [ ! -x "$package/$command_name" ]; then
    printf '%s\n' "${CHECKER_STDERR_SENTINEL:-checker executable detail}" >&2
    exit 32
fi
if grep -q '^protocol_version = "invalid"$' "$manifest"; then
    printf '%s\n' "${CHECKER_STDERR_SENTINEL:-checker invalid protocol detail}" >&2
    exit 33
fi
if grep -q '^protocol_version = 999$' "$manifest"; then
    printf '%s\n' "${CHECKER_STDERR_SENTINEL:-checker unsupported protocol detail}" >&2
    exit 34
fi
if [ -f "$package/check-fails" ]; then
    printf '%s\n' "${CHECKER_STDERR_SENTINEL:-checker private failure detail}" >&2
    exit 35
fi
printf '%s\n' 'tower: extension package is valid'
EOF
    chmod 755 "$archive/tower"
}

add_package() {
    archive=$1
    name=$2
    package="$archive/extensions/$name"
    mkdir -p "$package"
    cat > "$package/extension.toml" <<EOF
name = "$name"
version = "0.1.0"
protocol_version = 1
command = ["${name}_extension"]
activation = "eager"
EOF
    cat > "$package/${name}_extension" <<'EOF'
#!/bin/sh
printf launched > "${SIDECAR_SENTINEL:?}"
EOF
    chmod 755 "$package/${name}_extension"
}

run_verifier() {
    output_base=$1
    shift
    if "$VERIFIER" "$@" > "$output_base.stdout" 2> "$output_base.stderr"; then
        RUN_STATUS=0
    else
        RUN_STATUS=$?
    fi
    RUN_STDOUT=$(cat "$output_base.stdout")
    RUN_STDERR=$(cat "$output_base.stderr")
}

assert_not_launched() {
    sentinel=$1
    sleep 1
    [ ! -e "$sentinel" ] || fail "static validation launched a sidecar"
}

release_verification_covers_every_selected_extension() {
    first="$TEST_TMPDIR/selection-first"
    second="$TEST_TMPDIR/selection-second"
    new_archive "$first"
    new_archive "$second"
    add_package "$first" ast
    add_package "$first" fmt
    add_package "$first" unexpected
    add_package "$second" lint

    : > "$first/record"
    TOWER_RECORD="$first/record" SIDECAR_SENTINEL="$first/launched" \
        run_verifier "$first/result" "$first" ast fmt
    assert_eq "$RUN_STATUS" 0 "complete selected set"
    expected="$first/tower|extension|check|$first/extensions/ast
$first/tower|extension|check|$first/extensions/fmt"
    assert_eq "$(cat "$first/record")" "$expected" "selected package invocations"
    assert_not_contains "$(cat "$first/record")" unexpected "unexpected package tolerance"
    assert_not_launched "$first/launched"

    : > "$second/record"
    TOWER_RECORD="$second/record" SIDECAR_SENTINEL="$second/launched" \
        run_verifier "$second/result" "$second" lint
    assert_eq "$RUN_STATUS" 0 "isolated archive root"
    assert_eq "$(cat "$second/record")" \
        "$second/tower|extension|check|$second/extensions/lint" \
        "isolated archive invocation"
    assert_not_contains "$(cat "$second/record")" "$first" "archive root isolation"
    assert_not_launched "$second/launched"

    : > "$second/missing-record"
    TOWER_RECORD="$second/missing-record" SIDECAR_SENTINEL="$second/missing-launched" \
        run_verifier "$second/missing-result" "$second" semantic_context
    [ "$RUN_STATUS" -ne 0 ] || fail "missing selected package unexpectedly passed"
    assert_eq "$RUN_STDOUT" "" "missing package stdout"
    assert_eq "$RUN_STDERR" \
        "release extension semantic_context: package directory is missing" \
        "missing package diagnostic"
    assert_not_launched "$second/missing-launched"
}

release_verification_reports_each_package_condition() {
    for condition in missing_manifest missing_executable invalid_protocol unsupported_protocol check_failure; do
        archive="$TEST_TMPDIR/condition-$condition"
        new_archive "$archive"
        add_package "$archive" lint
        case "$condition" in
            missing_manifest)
                rm "$archive/extensions/lint/extension.toml"
                expected='release extension lint: extension.toml is missing'
                ;;
            missing_executable)
                rm "$archive/extensions/lint/lint_extension"
                expected='release extension lint: declared executable is missing'
                ;;
            invalid_protocol)
                sed 's/^protocol_version = 1$/protocol_version = "invalid"/' \
                    "$archive/extensions/lint/extension.toml" > "$archive/manifest.tmp"
                mv "$archive/manifest.tmp" "$archive/extensions/lint/extension.toml"
                expected='release extension lint: static validation failed'
                ;;
            unsupported_protocol)
                sed 's/^protocol_version = 1$/protocol_version = 999/' \
                    "$archive/extensions/lint/extension.toml" > "$archive/manifest.tmp"
                mv "$archive/manifest.tmp" "$archive/extensions/lint/extension.toml"
                expected='release extension lint: static validation failed'
                ;;
            check_failure)
                : > "$archive/extensions/lint/check-fails"
                expected='release extension lint: static validation failed'
                ;;
        esac

        : > "$archive/record"
        TOWER_RECORD="$archive/record" SIDECAR_SENTINEL="$archive/launched" \
            run_verifier "$archive/result" "$archive" lint
        [ "$RUN_STATUS" -ne 0 ] || fail "$condition unexpectedly passed"
        assert_eq "$RUN_STDOUT" "" "$condition stdout"
        assert_eq "$RUN_STDERR" "$expected" "$condition diagnostic"
        assert_not_launched "$archive/launched"
    done
}

release_verification_redacts_checker_secrets_and_unrelated_paths() {
    archive="$TEST_TMPDIR/redaction"
    secret=PRIVATE_RELEASE_SECRET_92D4
    workspace_path="$PROJECT_ROOT/private-workspace-sentinel-6B27"
    checker_stderr=PRIVATE_CHECKER_STDERR_143A
    new_archive "$archive"
    add_package "$archive" agent_memory
    printf '\nprivate_value = "%s"\nunrelated_path = "%s"\n' \
        "$secret" "$workspace_path" >> "$archive/extensions/agent_memory/extension.toml"
    : > "$archive/extensions/agent_memory/check-fails"
    : > "$archive/record"

    TOWER_RECORD="$archive/record" SIDECAR_SENTINEL="$archive/launched" \
        CHECKER_STDERR_SENTINEL="$checker_stderr $secret $workspace_path" \
        run_verifier "$archive/result" "$archive" agent_memory
    [ "$RUN_STATUS" -ne 0 ] || fail "sentinel-bearing checker failure unexpectedly passed"
    captured="$RUN_STDOUT
$RUN_STDERR"
    assert_eq "$RUN_STDOUT" "" "redacted failure stdout"
    assert_eq "$RUN_STDERR" \
        "release extension agent_memory: static validation failed" \
        "redacted failure diagnostic"
    assert_not_contains "$captured" "$secret" "release secret redaction"
    assert_not_contains "$captured" "$workspace_path" "workspace path redaction"
    assert_not_contains "$captured" "$checker_stderr" "checker stderr redaction"
    assert_not_launched "$archive/launched"
}

local_release_verification_command_uses_archive_layout() {
    dist_plan=$(VERSION=dev-test make --no-print-directory -n -C "$PROJECT_ROOT" dist EXTENSIONS='ast fmt')
    assert_contains "$dist_plan" 'archive="tower-dev-test-' "prepared version reaches make dist"
    # The package layout check is useful only when it validates the tarball that
    # will be published, not the pre-tar staging tree.  `make -n` exposes the
    # expanded recipe, including its selected extension arguments, without
    # creating a release artifact during the functional shell suite.
    assert_ordered "$dist_plan" \
        'tar -czf "dist/$archive" -C "$staging" .' \
        'tar -xzf "dist/$archive" -C "$extracted"' \
        'scripts/verify_release_extensions.sh "$extracted" ast fmt' \
        '(sha256sum "$archive" 2>/dev/null || shasum -a 256 "$archive")'
    assert_contains "$dist_plan" 'check_root=\"\$(mktemp -d)\"' \
        "printed command allocates a fresh extraction root"
    assert_contains "$dist_plan" 'tar -xzf \"dist/$archive\" -C \"\$check_root\"' \
        "printed command re-extracts the durable archive"
    assert_contains "$dist_plan" \
        'scripts/verify_release_extensions.sh \"\$check_root\" ast fmt' \
        "printed command verifies the reconstructed archive layout"

    archive="$TEST_TMPDIR/local-command"
    new_archive "$archive"
    add_package "$archive" ast
    : > "$archive/record"

    TOWER_RECORD="$archive/record" SIDECAR_SENTINEL="$archive/launched" \
        run_verifier "$archive/result" "$archive" ast
    assert_eq "$RUN_STATUS" 0 "archive-local verification command"
    assert_eq "$(cat "$archive/record")" \
        "$archive/tower|extension|check|$archive/extensions/ast" \
        "archive-local Tower and package layout"
    [ -f "$archive/extensions/ast/extension.toml" ] || fail "archive manifest missing"
    [ -x "$archive/extensions/ast/ast_extension" ] || fail "archive executable missing"
    assert_not_launched "$archive/launched"

    run_verifier "$archive/usage-result"
    assert_eq "$RUN_STATUS" 64 "local verifier usage status"
    expected_usage='usage: scripts/verify_release_extensions.sh <extracted-root> <extension>...'
    assert_eq "$RUN_STDERR" "$expected_usage" "local verifier usage"

}

release_runner_executes_performance_evidence_before_acceptance() {
    release_workflow=$(cat "$PROJECT_ROOT/.github/workflows/release.yml")
    assert_ordered "$release_workflow" \
        '- name: Package release tarball' \
        'VERSION: ${{ needs.prepare.outputs.version }}' \
        'run: make release-extension-validation-performance' \
        '- name: Verify packaged binary'
}

shell_case_selection_executes_only_the_requested_case() {
    if [ "${SHELL_SELECTOR_PROBE:-}" = 1 ]; then
        return
    fi

    list_output=$(sh "$SELF" --list)
    assert_eq "$list_output" "$ALL_CASES" "listed shell cases"

    exact_output=$(sh "$SELF" --exact local_release_verification_command_uses_archive_layout)
    assert_contains "$exact_output" \
        'PASS local_release_verification_command_uses_archive_layout' \
        "exact case pass marker"
    assert_contains "$exact_output" 'executed_cases=1' "exact case count"
    assert_not_contains "$exact_output" \
        'RUN release_verification_covers_every_selected_extension' \
        "exact case isolation"

    if sh "$SELF" --exact unknown_release_case > "$TEST_TMPDIR/unknown.stdout" \
        2> "$TEST_TMPDIR/unknown.stderr"; then
        fail "unknown exact case unexpectedly passed"
    fi

    default_output=$(SHELL_SELECTOR_PROBE=1 sh "$SELF")
    assert_contains "$default_output" 'executed_cases=6' "default functional case count"
    assert_not_contains "$default_output" \
        'RUN release_extension_validation_completes_within_sixty_seconds' \
        "default performance exclusion"

    performance_plan=$(make --no-print-directory -s -n -C "$PROJECT_ROOT" \
        release-extension-validation-performance)
    assert_eq "$performance_plan" \
        'sh scripts/tests/verify_release_extensions.sh --exact release_extension_validation_completes_within_sixty_seconds' \
        "performance target exact recipe"
    for target in test build dist; do
        target_plan=$(make --no-print-directory -n -C "$PROJECT_ROOT" "$target")
        assert_not_contains "$target_plan" \
            '--exact release_extension_validation_completes_within_sixty_seconds' \
            "$target excludes release performance case"
    done
}

release_extension_validation_completes_within_sixty_seconds() {
    build_output="$TEST_TMPDIR/dist-build.out"
    validation_timing="$TEST_TMPDIR/release-validation-timing"
    monotonic_clock="$TEST_TMPDIR/monotonic-millis"
    cat > "$monotonic_clock" <<'EOF'
#!/bin/sh
if [ -r /proc/uptime ]; then
    awk '{ printf "%.0f\n", $1 * 1000 }' /proc/uptime
else
    python3 -c 'import time; print(time.monotonic_ns() // 1000000)'
fi
EOF
    chmod +x "$monotonic_clock"
    (
        cd "$PROJECT_ROOT"
        RELEASE_EXTENSION_VALIDATION_TIMING_FILE="$validation_timing" \
            RELEASE_EXTENSION_VALIDATION_CLOCK="$monotonic_clock" \
            make dist
    ) > "$build_output"
    archive_relative=$(sed -n 's|^dist/.*\.tar\.gz$|&|p' "$build_output" | tail -n 1)
    [ -n "$archive_relative" ] || fail "make dist did not report its archive"
    if [ -n "${VERSION:-}" ]; then
        assert_eq "$archive_relative" "dist/tower-$VERSION-$(rustc -vV | sed -n 's/^host: //p').tar.gz" "prepared archive version"
    fi
    archive="$PROJECT_ROOT/$archive_relative"
    [ -f "$archive" ] || fail "reported release archive does not exist: $archive"

    extracted="$TEST_TMPDIR/performance-archive"
    mkdir -p "$extracted"
    tar -xzf "$archive" -C "$extracted"
    extensions=$(awk '$1 == "EXTENSIONS" { sub(/^[^=]*=[[:space:]]*/, ""); print; exit }' \
        "$PROJECT_ROOT/Makefile")
    selected_count=$(printf '%s\n' "$extensions" | awk '{ print NF }')
    assert_eq "$selected_count" 7 "release extension selection count"

    if command -v sha256sum >/dev/null 2>&1; then
        archive_hash=$(sha256sum "$archive" | awk '{ print $1 }')
    else
        archive_hash=$(shasum -a 256 "$archive" | awk '{ print $1 }')
    fi
    runner_os=$(uname -s)
    runner_arch=$(uname -m)
    tower_version=$("$extracted/tower" --version)
    [ -f "$validation_timing" ] || fail "make dist did not report validation timing"
    start_ms=$(sed -n 's/^monotonic_start_ms=//p' "$validation_timing")
    end_ms=$(sed -n 's/^monotonic_end_ms=//p' "$validation_timing")
    [ -n "$start_ms" ] || fail "make dist omitted validation start time"
    [ -n "$end_ms" ] || fail "make dist omitted validation end time"
    duration_ms=$((end_ms - start_ms))

    printf '%s\n' \
        "runner_os=$runner_os" \
        "runner_arch=$runner_arch" \
        "tower_version=$tower_version" \
        "selected_count=$selected_count" \
        "archive_path=$archive" \
        "archive_sha256=$archive_hash" \
        "monotonic_start_ms=$start_ms" \
        "monotonic_end_ms=$end_ms" \
        "duration_ms=$duration_ms" \
        'duration_limit_ms=60000'
    [ "$duration_ms" -lt 60000 ] || fail "release validation took ${duration_ms}ms"
}

case_exists() {
    requested=$1
    printf '%s\n' "$ALL_CASES" | while IFS= read -r candidate; do
        [ "$candidate" = "$requested" ] && exit 0
    done
}

case "${1:-}" in
    --list)
        [ "$#" -eq 1 ] || fail "--list accepts no case name"
        printf '%s\n' "$ALL_CASES"
        exit 0
        ;;
    --exact)
        [ "$#" -eq 2 ] || fail "--exact requires one case name"
        case_exists "$2" || fail "unknown case: $2"
        SELECTED_CASES=$2
        ;;
    '')
        [ "$#" -eq 0 ] || fail "unexpected arguments"
        SELECTED_CASES=$FUNCTIONAL_CASES
        ;;
    *)
        fail 'usage: scripts/tests/verify_release_extensions.sh [--list|--exact <case>]'
        ;;
esac

executed_cases=0
printf '%s\n' "$SELECTED_CASES" | while IFS= read -r test_case; do
    [ -n "$test_case" ] || continue
    printf 'RUN %s\n' "$test_case"
    "$test_case"
    printf 'PASS %s\n' "$test_case"
    executed_cases=$((executed_cases + 1))
    printf '%s\n' "$executed_cases" > "$TEST_TMPDIR/executed-count"
done

[ -f "$TEST_TMPDIR/executed-count" ] || fail "no shell cases executed"
executed_cases=$(cat "$TEST_TMPDIR/executed-count")
[ "$executed_cases" -gt 0 ] || fail "no shell cases executed"
printf 'executed_cases=%s\n' "$executed_cases"
