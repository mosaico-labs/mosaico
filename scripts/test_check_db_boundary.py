"""Exercise boundary checks, test suite layout, and consumer compile diagnostics."""

import contextlib
import io
import json
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import call, patch

from check_db_boundary import (
    MISSING_BACKEND,
    TEST_SUPPORT,
    WORKSPACE,
    cargo,
    forbidden_dependencies,
    graph_errors,
    main,
)
from check_integration_inventory import EXPECTED_TESTS, check_inventory


INTEGRATION_SUITES = {
    "tests": ("contract", "integration"),
    "tests-postgres": ("postgres", "postgres_integration"),
}


def cargo_metadata():
    metadata = cargo(
        "metadata", "--locked", "--format-version", "1", "--no-deps", capture=True,
    )
    return json.loads(metadata.stdout)


class IntegrationInventoryTests(unittest.TestCase):
    def setUp(self):
        self.messages = [
            json.dumps({
                "reason": "compiler-artifact",
                "target": {"name": name, "kind": ["test"]},
                "executable": f"/work/{name}",
            })
            for name in EXPECTED_TESTS
        ]
        self.messages.extend([
            json.dumps({"reason": "build-finished", "success": True}),
            json.dumps({
                "reason": "compiler-artifact",
                "target": {"name": "integration", "kind": ["test"]},
                "executable": None,
            }),
            json.dumps({
                "reason": "compiler-artifact",
                "target": {"name": "integration", "kind": ["lib"]},
                "executable": "/work/other",
            }),
        ])
        self.listings = {
            f"/work/{name}": set(tests) | {"another_test"}
            for name, tests in EXPECTED_TESTS.items()
        }

    def check(self):
        def list_tests(command, **kwargs):
            executable, argument = command
            self.assertEqual(argument, "--list")
            return subprocess.CompletedProcess(
                command,
                0,
                stdout="\n".join(f"{test}: test" for test in sorted(self.listings[executable])),
            )

        with patch("check_integration_inventory.subprocess.run", side_effect=list_tests):
            check_inventory(self.messages)

    def test_accepts_required_tests_in_their_suites(self):
        self.check()

    def test_inventory_targets_match_suite_declarations(self):
        self.assertEqual(
            {target for _, target in INTEGRATION_SUITES.values()}, set(EXPECTED_TESTS)
        )

    def test_rejects_missing_concurrent_test(self):
        self.listings["/work/integration"].remove(
            "concurrent::test_stress_many_sequences_in_parallel"
        )
        with self.assertRaises(SystemExit) as failure:
            self.check()
        self.assertEqual(
            str(failure.exception),
            "integration is missing tests: concurrent::test_stress_many_sequences_in_parallel",
        )

    def test_rejects_missing_postgres_test(self):
        self.listings["/work/postgres_integration"].remove(
            "facade_topic::topic_creation_and_session_finalize_serialize"
        )
        with self.assertRaises(SystemExit) as failure:
            self.check()
        self.assertEqual(
            str(failure.exception),
            "postgres_integration is missing tests: "
            "facade_topic::topic_creation_and_session_finalize_serialize",
        )

    def test_rejects_postgres_test_in_contract_suite(self):
        self.listings["/work/integration"].add("health::test_readiness_follows_database")
        with self.assertRaises(SystemExit) as failure:
            self.check()
        self.assertEqual(
            str(failure.exception),
            "integration contains misplaced tests: health::test_readiness_follows_database",
        )

    def test_rejects_missing_test_executable(self):
        self.messages = [
            message for message in self.messages
            if json.loads(message).get("target", {}).get("name") != "postgres_integration"
        ]
        with self.assertRaises(SystemExit) as failure:
            self.check()
        self.assertEqual(
            str(failure.exception), "No test executable found for postgres_integration"
        )

    def test_rejects_duplicate_suite_executables(self):
        self.messages.append(json.dumps({
            "reason": "compiler-artifact",
            "target": {"name": "integration", "kind": ["test"]},
            "executable": "/work/duplicate",
        }))
        with self.assertRaises(SystemExit) as failure:
            self.check()
        self.assertEqual(
            str(failure.exception), "Multiple executables found for integration"
        )

    def test_rejects_relocated_postgres_test_in_facade(self):
        old_test = "topic::tests::postgres::topic_creation_and_session_finalize_serialize"
        self.messages.append(json.dumps({
            "reason": "compiler-artifact",
            "target": {"name": "mosaicod_facade", "kind": ["lib"]},
            "profile": {"test": True},
            "executable": "/work/mosaicod_facade",
        }))
        self.listings["/work/mosaicod_facade"] = {old_test}
        with self.assertRaises(SystemExit) as failure:
            self.check()
        self.assertEqual(
            str(failure.exception), f"mosaicod_facade contains misplaced tests: {old_test}"
        )


class DependencyBoundaryTests(unittest.TestCase):
    def test_adapter_can_use_sqlx_family(self):
        metadata = {
            "packages": [
                {
                    "name": "mosaicod-db-postgres",
                    "dependencies": [{"name": "sqlx"}, {"name": "sqlx-core"}],
                },
                {
                    "name": "mosaicod-db",
                    "dependencies": [{"name": "mosaicod-db-postgres"}],
                },
                {
                    "name": "mosaicod-facade",
                    "dependencies": [{"name": "mosaicod-db"}, {"name": "sqlxish"}],
                },
            ],
        }
        self.assertEqual(forbidden_dependencies(metadata), [])

    def test_rejects_all_dependency_kinds_and_renamed_sqlx_family(self):
        metadata = {
            "packages": [
                {
                    "name": "mosaicod-facade",
                    "dependencies": [
                        {"name": "sqlx", "kind": None},
                        {"name": "sqlx-core", "kind": "dev"},
                        {
                            "name": "sqlx-sqlite",
                            "rename": "storage",
                            "kind": "build",
                            "optional": True,
                            "target": "cfg(windows)",
                        },
                    ],
                },
            ],
        }
        self.assertEqual(
            forbidden_dependencies(metadata),
            [
                "mosaicod-facade depends on sqlx",
                "mosaicod-facade depends on sqlx-core",
                "mosaicod-facade depends on sqlx-sqlite",
            ],
        )

    def test_rejects_direct_adapter_dependencies_in_consumers(self):
        metadata = {
            "packages": [
                {
                    "name": "mosaicod-facade",
                    "dependencies": [{"name": "mosaicod-db-postgres"}],
                },
            ],
        }
        self.assertEqual(
            forbidden_dependencies(metadata),
            ["mosaicod-facade depends on mosaicod-db-postgres"],
        )

    def test_support_is_only_a_development_dependency(self):
        for kind in (None, "build", "dev"):
            with self.subTest(kind=kind):
                metadata = {
                    "packages": [
                        {
                            "name": "consumer",
                            "dependencies": [{"name": TEST_SUPPORT, "kind": kind}],
                        },
                    ],
                }
                expected = [] if kind == "dev" else [
                    f"consumer depends on {TEST_SUPPORT} outside dev-dependencies"
                ]
                self.assertEqual(forbidden_dependencies(metadata), expected)

    def test_support_production_dependencies_are_optional(self):
        cases = (
            (None, True),
            (None, False),
            ("build", True),
            ("build", False),
            ("dev", False),
        )
        for kind, optional in cases:
            with self.subTest(kind=kind, optional=optional):
                metadata = {
                    "packages": [
                        {
                            "name": TEST_SUPPORT,
                            "dependencies": [
                                {"name": "mosaicod-db", "kind": kind, "optional": optional},
                            ],
                        },
                    ],
                }
                expected = [] if optional or kind == "dev" else [
                    f"{TEST_SUPPORT} has non-optional dependency mosaicod-db"
                ]
                self.assertEqual(forbidden_dependencies(metadata), expected)


class ProductionGraphTests(unittest.TestCase):
    graph = """mosaicod v0.10.0 (/work/mosaicod)|default,postgres,usage-reporting
mosaicod-db v0.10.0 (/work/mosaicod-db)|postgres
mosaicod-db-model v0.10.0 (/work/mosaicod-db-model)|
mosaicod-db-postgres v0.10.0 (/work/mosaicod-db-postgres)|
"""

    def test_accepts_one_adapter(self):
        self.assertEqual(graph_errors(self.graph + "\n"), [])

    def test_rejects_missing_or_multiple_adapters(self):
        cases = (
            (
                self.graph.replace(
                    "mosaicod-db-postgres v0.10.0 (/work/mosaicod-db-postgres)|\n", ""
                ),
                "expected only mosaicod-db-postgres, found []",
            ),
            (
                self.graph + "mosaicod-db-sqlite v0.10.0|\n",
                "expected only mosaicod-db-postgres, found "
                "['mosaicod-db-postgres', 'mosaicod-db-sqlite']",
            ),
        )
        for tree, expected in cases:
            with self.subTest(tree=tree):
                self.assertEqual(graph_errors(tree), [expected])

    def test_workspace_allows_inactive_adapter_and_test_roots(self):
        tree = self.graph + (
            "mosaicod-db-sqlite v0.10.0|\n"
            "mosaicod-db-test-macros v0.10.0|\n"
            f"{TEST_SUPPORT} v0.10.0|\n"
        )
        self.assertEqual(graph_errors(tree, workspace=True), [])

    def test_binary_rejects_test_dependencies(self):
        for package in ("mosaicod-db-test-macros", TEST_SUPPORT):
            with self.subTest(package=package):
                tree = self.graph + f"{package} v0.10.0|\n"
                self.assertEqual(
                    graph_errors(tree), [f"{package} is in the production graph"]
                )

    def test_workspace_rejects_enabled_test_support(self):
        tree = self.graph + f"{TEST_SUPPORT} v0.10.0|testing (*)\n"
        self.assertEqual(
            graph_errors(tree, workspace=True),
            [f"{TEST_SUPPORT} enables testing in the production graph"],
        )

    def test_rejects_test_features_in_production(self):
        for name, features in (
            ("mosaicod-db", "postgres,testing"),
            ("mosaicod-db-postgres", "testing"),
        ):
            for workspace in (False, True):
                with self.subTest(name=name, workspace=workspace):
                    tree = self.graph + f"{name} v0.10.0|{features} (*)\n"
                    self.assertEqual(
                        graph_errors(tree, workspace=workspace),
                        [f"{name} enables testing in the production graph"],
                    )

    def test_allows_testing_features_outside_database_crates(self):
        tree = self.graph + "mosaicod-store v0.10.0 (/work/mosaicod-store)|testing\n"
        for workspace in (False, True):
            with self.subTest(workspace=workspace):
                self.assertEqual(graph_errors(tree, workspace=workspace), [])


class WorkspaceIntegrationTests(unittest.TestCase):
    """Verify feature forwarding and suite layout using the locked Cargo graph."""

    @classmethod
    def setUpClass(cls):
        cls.packages = {
            package["name"]: package for package in cargo_metadata()["packages"]
        }

    def test_consumers_leave_backend_selection_to_the_daemon(self):
        for package in self.packages.values():
            for dependency in package["dependencies"]:
                if dependency["name"] != "mosaicod-db":
                    continue
                with self.subTest(package=package["name"], kind=dependency["kind"]):
                    self.assertNotIn("postgres", dependency["features"])
                    name = dependency["rename"] or dependency["name"]
                    for feature, enables in package["features"].items():
                        if package["name"] == "mosaicod-commands" and feature == "postgres":
                            continue
                        self.assertNotIn(f"{name}/postgres", enables)
                        self.assertNotIn(f"{name}?/postgres", enables)

    def test_suites_have_one_registered_integration_target(self):
        for name, (folder, target) in INTEGRATION_SUITES.items():
            with self.subTest(suite=name):
                package = self.packages[name]
                directory = WORKSPACE / "tests" / folder
                self.assertEqual(Path(package["manifest_path"]).parent, directory)
                targets = [
                    entry
                    for entry in package["targets"]
                    if "test" in entry["kind"]
                ]
                self.assertEqual([entry["name"] for entry in targets], [target])
                entry_point = Path(targets[0]["src_path"])
                self.assertEqual(entry_point, directory / "tests/main.rs")
                declarations = set(entry_point.read_text(encoding="utf-8").splitlines())
                for source in sorted(entry_point.parent.glob("*.rs")):
                    if source != entry_point:
                        self.assertIn(
                            f"mod {source.stem};", declarations,
                            f"{source.name} must be declared in {entry_point}",
                        )

    def test_suites_share_support_only_through_dev_dependencies(self):
        for name in INTEGRATION_SUITES:
            with self.subTest(suite=name):
                package = self.packages[name]
                self.assertEqual(
                    [dep["name"] for dep in package["dependencies"] if dep["kind"] != "dev"],
                    [],
                )
                support_deps = [
                    dep
                    for dep in package["dependencies"]
                    if dep["name"] == TEST_SUPPORT
                ]
                self.assertEqual(len(support_deps), 1)
                self.assertIn("testing", support_deps[0]["features"])
        consumers = {
            package["name"]
            for package in self.packages.values()
            if any(dep["name"] == TEST_SUPPORT for dep in package["dependencies"])
        }
        self.assertEqual(consumers, set(INTEGRATION_SUITES))

    def test_support_fixtures_are_optional_and_disabled_by_default(self):
        support = self.packages[TEST_SUPPORT]
        self.assertEqual(
            Path(support["manifest_path"]).parent, WORKSPACE / "tests/support"
        )
        self.assertEqual(support["features"].get("default", []), [])
        fixture_dependencies = [
            dep for dep in support["dependencies"] if dep["kind"] != "dev"
        ]
        self.assertEqual(
            [dep["name"] for dep in fixture_dependencies if not dep["optional"]], []
        )
        enabled_dependencies = {
            f"dep:{dep['rename'] or dep['name']}" for dep in fixture_dependencies
        }
        self.assertLessEqual(enabled_dependencies, set(support["features"]["testing"]))

    def test_integration_suites_resolve_postgres_independently(self):
        for name in INTEGRATION_SUITES:
            with self.subTest(package=name):
                tree = cargo(
                    "tree", "--locked", "-p", name, "--edges", "normal,dev",
                    "--features", "mosaicod-db/postgres", "--prefix", "none",
                    "--format", "{p}|{f}", capture=True,
                )
                entries = {}
                for line in tree.stdout.splitlines():
                    if not line.strip():
                        continue
                    package_name, _, features = line.partition("|")
                    entries.setdefault(package_name.split()[0], set()).update(
                        features.removesuffix(" (*)").split(",")
                    )
                self.assertLessEqual({"postgres", "testing"}, entries["mosaicod-db"])
                self.assertIn("mosaicod-db-postgres", entries)
                self.assertIn("testing", entries[TEST_SUPPORT])
                self.assertEqual(INTEGRATION_SUITES.keys() & entries.keys(), {name})

    def test_testing_feature_alone_does_not_select_an_adapter(self):
        tree = cargo(
            "tree", "--locked", "-p", "mosaicod-db", "--edges", "normal,build",
            "--no-default-features", "--features", "testing",
            "--prefix", "none", "--format", "{p}", capture=True,
        )
        packages = {
            line.split()[0] for line in tree.stdout.splitlines() if line.strip()
        }
        self.assertIn("mosaicod-db-test-macros", packages)
        self.assertNotIn("mosaicod-db-postgres", packages)


class MacroConsumerIntegrationTests(unittest.TestCase):
    def test_database_test_attribute_diagnostics(self):
        target = cargo_metadata()["target_directory"]
        cases = (
            ("", "async ", None),
            ("(fixtures)", "async ", "database tests take no attribute arguments"),
            ("", "", "database tests must be async"),
        )
        with tempfile.TemporaryDirectory() as output:
            fixture = Path(output)
            manifest = fixture / "Cargo.toml"
            selector = json.dumps(str(WORKSPACE / "crates/mosaicod-db"))
            manifest.write_text(
                '[package]\nname = "db-test-consumer"\nversion = "0.0.0"\nedition = "2024"\n'
                '[dependencies.mosaicod-db]\n'
                f'path = {selector}\ndefault-features = false\n'
                'features = ["postgres", "testing"]\n',
                encoding="utf-8",
            )
            # Seed the consumer's lockfile with the workspace's pinned versions.
            shutil.copyfile(WORKSPACE / "Cargo.lock", fixture / "Cargo.lock")
            source = fixture / "src/lib.rs"
            source.parent.mkdir()
            for arguments, async_keyword, diagnostic in cases:
                with self.subTest(arguments=arguments, async_keyword=async_keyword):
                    source.write_text(
                        f"#[mosaicod_db::testing::test{arguments}]\n"
                        f"{async_keyword}fn migrated(_pool: mosaicod_db::testing::Pool) {{}}\n",
                        encoding="utf-8",
                    )
                    lock = () if diagnostic is None else ("--locked",)
                    result = cargo(
                        "check", "--tests", "--manifest-path", str(manifest),
                        "--target-dir", target, *lock, capture=True, check=False,
                    )
                    if diagnostic is None:
                        self.assertEqual(result.returncode, 0, result.stderr)
                    else:
                        self.assertNotEqual(result.returncode, 0, result.stderr)
                        self.assertIn(f"error: {diagnostic}", result.stderr)


class CargoDiagnosticTests(unittest.TestCase):
    @patch("check_db_boundary.subprocess.run")
    def test_captured_diagnostics_disable_ansi_colors(self, run):
        run.return_value = subprocess.CompletedProcess([], 0, stdout="", stderr="")
        cargo("check", capture=True)
        self.assertEqual(run.call_args.args[0], ["cargo", "check", "--color", "never"])
        self.assertEqual(run.call_args.kwargs["cwd"], WORKSPACE)
        self.assertTrue(run.call_args.kwargs["text"])

    @patch("check_db_boundary.subprocess.run")
    def test_failed_cargo_command_preserves_exit_code_and_diagnostic(self, run):
        run.return_value = subprocess.CompletedProcess(
            [], 101, stdout="", stderr="error: build failed"
        )
        stderr = io.StringIO()
        with (
            contextlib.redirect_stderr(stderr),
            self.assertRaises(SystemExit) as result,
        ):
            cargo("build", capture=True)
        self.assertEqual(result.exception.code, 101)
        self.assertIn("error: build failed", stderr.getvalue())

    @patch("check_db_boundary.subprocess.run")
    def test_unchecked_failure_returns_the_result(self, run):
        run.return_value = subprocess.CompletedProcess([], 101, stderr="error")
        self.assertIs(cargo("check", capture=True, check=False), run.return_value)

    @patch("check_db_boundary.subprocess.run")
    def test_uncaptured_failure_exits_with_cargo_code_without_extra_output(self, run):
        run.return_value = subprocess.CompletedProcess([], 101)
        stderr = io.StringIO()
        with (
            contextlib.redirect_stderr(stderr),
            self.assertRaises(SystemExit) as result,
        ):
            cargo("check", capture=False)
        self.assertEqual(result.exception.code, 101)
        self.assertEqual(stderr.getvalue(), "")
        self.assertEqual(run.call_args.args[0], ["cargo", "check"])
        self.assertFalse(run.call_args.kwargs["capture_output"])


class MainTests(unittest.TestCase):
    def setUp(self):
        self.metadata = {
            "packages": [
                {
                    "name": "mosaicod-db",
                    "dependencies": [{"name": "mosaicod-db-postgres"}],
                },
                {"name": "mosaicod-db-postgres", "dependencies": [{"name": "sqlx"}]},
            ]
        }
        self.trees = {
            "workspace": (
                ProductionGraphTests.graph + "mosaicod-db-test-macros v0.10.0|\n"
            ),
            "default": ProductionGraphTests.graph,
            "postgres": ProductionGraphTests.graph.replace(
                "default,postgres,usage-reporting", "postgres"
            ),
        }
        self.results = {
            package: subprocess.CompletedProcess(
                [], 101, stdout="", stderr=f"error: {MISSING_BACKEND}"
            )
            for package in ("mosaicod", "mosaicod-db")
        }
        patcher = patch("check_db_boundary.cargo", side_effect=self.cargo_result)
        self.cargo = patcher.start()
        self.addCleanup(patcher.stop)

    def cargo_result(self, *args, **kwargs):
        if args[0] == "metadata":
            return subprocess.CompletedProcess([], 0, stdout=json.dumps(self.metadata))
        if args[0] == "tree":
            if "--workspace" in args:
                configuration = "workspace"
            elif "--no-default-features" in args:
                configuration = "postgres"
            else:
                configuration = "default"
            return subprocess.CompletedProcess([], 0, stdout=self.trees[configuration])
        if args[0] == "check" and "--no-default-features" in args:
            return self.results[args[args.index("-p") + 1]]
        return subprocess.CompletedProcess([], 0, stdout="", stderr="")

    def test_checks_all_backend_configurations(self):
        main()
        tree_args = (
            "tree", "--locked", "--edges", "normal,build",
            "--prefix", "none", "--format", "{p}|{f}",
        )
        self.assertCountEqual(
            self.cargo.call_args_list,
            [
                call(
                    "metadata", "--locked", "--format-version", "1",
                    "--no-deps", capture=True,
                ),
                call("check", "--locked", "--bin", "mosaicod"),
                call(*tree_args, "--workspace", capture=True),
                call("build", "--locked", "-p", "mosaicod", "--bin", "mosaicod"),
                call(*tree_args, "-p", "mosaicod", capture=True),
                call(
                    "build", "--locked", "-p", "mosaicod", "--bin", "mosaicod",
                    "--no-default-features", "--features", "postgres",
                ),
                call(
                    *tree_args, "-p", "mosaicod", "--no-default-features",
                    "--features", "postgres", capture=True,
                ),
                call(
                    "check", "--locked", "-p", "mosaicod", "--no-default-features",
                    capture=True, check=False,
                ),
                call(
                    "check", "--locked", "-p", "mosaicod-db", "--no-default-features",
                    "--features", "testing", capture=True, check=False,
                ),
            ]
        )

    def test_rejects_forbidden_declared_dependencies(self):
        self.metadata["packages"].append(
            {"name": "mosaicod-facade", "dependencies": [{"name": "sqlx"}]}
        )
        with self.assertRaises(SystemExit) as failure:
            main()
        self.assertEqual(str(failure.exception), "mosaicod-facade depends on sqlx")

    def test_rejects_testing_in_the_workspace_graph(self):
        self.trees["workspace"] += "mosaicod-db v0.10.0|postgres,testing\n"
        with self.assertRaises(SystemExit) as failure:
            main()
        self.assertEqual(
            str(failure.exception),
            "mosaicod-db enables testing in the production graph",
        )

    def test_rejects_violations_in_both_binary_graphs(self):
        for configuration in ("default", "postgres"):
            for package, expected in (
                (
                    "mosaicod-db-test-macros",
                    "mosaicod-db-test-macros is in the production graph",
                ),
                (
                    "mosaicod-db-sqlite",
                    "expected only mosaicod-db-postgres, found "
                    "['mosaicod-db-postgres', 'mosaicod-db-sqlite']",
                ),
            ):
                tree = self.trees[configuration] + f"{package} v0.10.0|\n"
                with (
                    self.subTest(configuration=configuration, package=package),
                    patch.dict(self.trees, {configuration: tree}),
                ):
                    with self.assertRaises(SystemExit) as failure:
                        main()
                    self.assertEqual(str(failure.exception), expected)

    def test_rejects_unrelated_errors_and_success_for_both_configurations(self):
        for package in self.results:
            for result in (
                subprocess.CompletedProcess([], 101, stderr="error: unrelated failure"),
                subprocess.CompletedProcess([], 0, stderr=f"error: {MISSING_BACKEND}"),
            ):
                with (
                    self.subTest(package=package, returncode=result.returncode),
                    patch.dict(self.results, {package: result}),
                ):
                    with self.assertRaises(SystemExit) as failure:
                        main()
                    self.assertEqual(
                        str(failure.exception),
                        f"{package} did not reject the missing database backend\n"
                        f"{result.stderr}",
                    )


if __name__ == "__main__":
    unittest.main()
