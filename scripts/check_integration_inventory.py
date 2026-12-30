"""Verify that the compiled integration suites contain their required tests."""

import json
import subprocess
import sys


EXPECTED_TESTS = {
    "integration": {
        "concurrent::test_concurrent_do_put_same_topic",
        "concurrent::test_concurrent_notification_create",
        "concurrent::test_concurrent_read_during_write",
        "concurrent::test_concurrent_sequence_create",
        "concurrent::test_concurrent_sequence_create_and_delete",
        "concurrent::test_concurrent_session_finalize",
        "concurrent::test_concurrent_topic_create_during_finalize",
        "concurrent::test_stress_many_sequences_in_parallel",
        "health::test_health_without_api_key",
        "health::test_shutdown_ends_watch_streams",
        "tls::test_tls_with_valid_cert",
        "tls::test_tls_server_with_invalid_cert",
        "tls::test_tls_server_with_no_cert",
        "tls::test_tls_client_builder_with_missing_ca_file",
        "tls::test_tls_client_with_untrusted_cert",
    },
    "postgres_integration": {
        "facade_topic::topic_creation_and_session_finalize_serialize",
        "health::test_readiness_follows_database",
    },
}


def list_tests(executable):
    listing = subprocess.run(
        [executable, "--list"], check=True, stdout=subprocess.PIPE, text=True,
    )
    return {
        line.removesuffix(": test")
        for line in listing.stdout.splitlines()
        if line.endswith(": test")
    }


def check_inventory(messages):
    """Check Cargo's JSON artifact stream, exiting if a suite or test is misplaced."""
    executables = {}
    for line in messages:
        message = json.loads(line)
        if message["reason"] != "compiler-artifact" or not message["executable"]:
            continue
        target = message["target"]
        name = target["name"]
        is_integration = name in EXPECTED_TESTS and "test" in target["kind"]
        is_facade_test = (
            name == "mosaicod_facade" and "lib" in target["kind"]
            and message["profile"]["test"]
        )
        if is_integration or is_facade_test:
            if name in executables and executables[name] != message["executable"]:
                raise SystemExit(f"Multiple executables found for {name}")
            executables[name] = message["executable"]

    required = set().union(*EXPECTED_TESTS.values())
    for name, expected in EXPECTED_TESTS.items():
        if name not in executables:
            raise SystemExit(f"No test executable found for {name}")
        tests = list_tests(executables[name])
        missing = expected - tests
        if missing:
            raise SystemExit(f"{name} is missing tests: {', '.join(sorted(missing))}")
        misplaced = (required - expected) & tests
        if misplaced:
            raise SystemExit(f"{name} contains misplaced tests: {', '.join(sorted(misplaced))}")

    if "mosaicod_facade" in executables:
        old_test = "topic::tests::postgres::topic_creation_and_session_finalize_serialize"
        if old_test in list_tests(executables["mosaicod_facade"]):
            raise SystemExit(f"mosaicod_facade contains misplaced tests: {old_test}")


if __name__ == "__main__":
    check_inventory(sys.stdin)
